import { type SearchDebugRequest, SEARCH_STOPWORDS, SHORT_SEARCH_DOMAIN_TOKENS, SHORT_SEARCH_FILLER_TOKENS } from "@beedle/shared";

// Pure text primitives extracted from search.ts (SEARCH-02c module split, step 2).
//
// These are the foundational, dependency-free string helpers the rest of the search service is built on:
// Unicode/whitespace normalization, tokenization, stopword filtering, FTS quoting, regex escaping, and
// whole-word matching. They depend only on each other (never on the rest of search.ts), which is why they
// are a safe leaf extraction. Relocating them here is behavior-neutral — the golden ranking net stays
// byte-identical.

// Most calls are for text or terms that were normalized before. Printable ASCII without capitals,
// and the Latin-1 and general punctuation that no step below changes, with single inner spaces,
// is already in normal form, so one scan answers those calls.
const NOT_ALREADY_NORMAL = /[^ -@[-~\u00a1-\u00bf\u2010-\u2027\u2030-\u205e]|  |^ | $/;

export function normalize(input: string): string {
  if (!NOT_ALREADY_NORMAL.test(input)) return input;
  return input
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "")
    .toLowerCase()
    .replace(/\s{2,}|[^\S ]/g, " ")
    .trim();
}

export function normalizeWhitespace(value: string): string {
  return String(value || "").replace(/\s+/g, " ").trim();
}

export function escapeRegex(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

export function uniq<T>(values: T[]): T[] {
  return Array.from(new Set(values));
}

export function tokenize(input: string): string[] {
  return normalize(input)
    .split(/[^a-z0-9_:-]+/)
    .map((item) => item.trim())
    .filter((item) => item.length > 1);
}

// Ordinary punctuation is not an instruction to require the entire sentence
// verbatim. Normalize before both discovery and scoring, keeping identifiers,
// standalone compounds, protected legal phrases and quoted spans intact.
export function openKeywordText(query: string): string {
  if (!/[-'’]/.test(query) || !/\S\s+\S/.test(query)
    || /["“”„‟]|\b\d+\.\d|\b[a-z]{1,4}[ -]?\d{3,}|\d-|-[0-9]/i.test(query)) return query;
  const words = query
    .replace(/\bwon['’]t\b/gi, "will not")
    .replace(/\bcan['’]t\b/gi, "can not")
    .replace(/\bshan['’]t\b/gi, "shall not")
    .replace(/\b(could|would|should|do|does|did|has|have|had|is|are|was|were|must)n['’]t\b/gi, "$1 not")
    .replace(/\b([a-z]+)['’]s\b/gi, (original, noun: string) =>
      /^(?:homeowner|director|it|he|she|that|there|what|who)$/i.test(noun) ? original : noun)
    .replace(/\b([a-z]+)-([a-z]+)\b/gi, (original, left: string, right: string) =>
      /^bed-bugs?$/i.test(original) || /^(?:non|un|anti|pre|post|co|self|ex|no)$/i.test(left) || /^(?:free|less)$/i.test(right)
        ? original : left + " " + right);
  return words.length <= 2000 ? words : query;
}

// Quoted-phrase intent (NS-03): legal users quote a phrase to mean exact match, but tokenize/normalize
// strip quotes before any stage sees them. When the ENTIRE query is one balanced double-quoted span
// (straight or curly quotes) containing at least two tokens, return the inner phrase so the caller can
// route it down the exact_phrase path. Anything else — mixed quoted/unquoted text, unbalanced or
// nested quotes, single-token spans — returns "" and keeps today's keyword behavior.
export function wholeQueryQuotedPhrase(input: string): string {
  const trimmed = String(input || "")
    .replace(/[“”„‟]/g, '"')
    .trim();
  if (trimmed.length < 4 || !trimmed.startsWith('"') || !trimmed.endsWith('"')) return "";
  const inner = trimmed.slice(1, -1).trim();
  if (!inner || inner.includes('"')) return "";
  if (tokenize(inner).length < 2) return "";
  return inner;
}

// Quoted-span grammar (Westlaw/Lexis convention, extending NS-03 to multiple spans): a query that is
// NOTHING BUT double-quoted spans — optionally connected by a bare "and" — is explicit literal-match
// intent for every span, AND-ed together ("denied" "rats" = both words in the same passage;
// "the evidence will be construed in the light most favorable" = that exact word chain). Returns the
// raw span texts, quotes stripped, adjacency and stopwords preserved. Returns [] for anything else —
// mixed quoted/unquoted text, unbalanced quotes, empty spans — which keeps today's keyword behavior.
// A single span still defers to wholeQueryQuotedPhrase's two-token minimum at the call site, so a
// lone quoted word ("mold") stays an ordinary keyword query.
export function wholeQueryQuotedSpans(input: string): string[] {
  const trimmed = String(input || "")
    .replace(/[“”„‟]/g, '"')
    .trim();
  if (!trimmed.startsWith('"') || !trimmed.endsWith('"')) return [];
  if ((trimmed.match(/"/g) || []).length % 2 !== 0) return [];
  const spans: string[] = [];
  const remainder = trimmed.replace(/"([^"]*)"/g, (_match, inner: string) => {
    spans.push(inner.trim());
    return " ";
  });
  if (remainder.replace(/\band\b/gi, " ").trim() !== "") return [];
  if (spans.length === 0 || spans.some((span) => !span || tokenize(span).length === 0)) return [];
  return spans;
}

// A labeled section, a subsection or a standalone dotted number is a reference.
// A decimal in ordinary prose is ambiguous. Leave amounts, percentages and
// dates there to keyword search. Never interpret text inside an explicit quote.
const sectionReference = /(?<![\p{L}\p{N}_.$])(?:(sections?|secs?\.?|rules?|ordinance|§{1,2})\s*)?(\d{1,4}\.\d{1,3}[a-z]?(?:\s*\([a-z0-9]{1,3}\))*)(?![\p{L}\p{N}_]|\.\d|\s*[(%])/giu;

// Ranked search and Browse require the same word chains in one body passage.
// Keep the typed query for display and cursors. Only the search plan treats
// the numeric reference as a phrase, regardless of the source's "§" label.
export function requiredSearchPhrases(input: string, includeSections = true) {
  const text = input.replace(/[“”„‟]/g, '"');
  if (!text.includes('"') && (!includeSections || !text.includes("."))) return;
  const pieces = text.split('"');
  if (pieces.length % 2 === 0) return;
  const spans: string[] = [];
  const remainder = pieces.map((piece, index) => {
    if (index % 2) {
      spans.push(piece.trim());
      return " ";
    }
    if (!includeSections) return piece;
    let previousEnd: number | undefined;
    return piece.replace(sectionReference, (match, label: string | undefined, reference: string, offset: number) => {
      // A shared label can cover a list, e.g. "sections 37.2 and 37.9".
      const followsSection = previousEnd !== undefined && /^\s*(?:,\s*(?:and\b)?|and\b|&)\s*$/i.test(piece.slice(previousEnd, offset));
      if (!label && !followsSection && !/[a-z(]/i.test(reference) && text.trim() !== reference) return match;
      previousEnd = offset + match.length;
      spans.push(reference);
      return " ";
    });
  }).join("");
  return buildPhrasePlan(spans, remainder);
}

// Discovery and ranking must agree before either stage caps its candidates.
// Admin exact phrase mode supplies the intent even without quote marks.
// Explicit quotes keep their existing mixed and multiple-span semantics.
export function rankedSearchPhrases(input: string, queryType: SearchDebugRequest["queryType"] = "keyword") {
  if (queryType === "keyword") return requiredSearchPhrases(input);
  if (queryType !== "exact_phrase") return;
  if (/["“”„‟]/.test(input)) return requiredSearchPhrases(input, false);
  return buildPhrasePlan([input.trim()], "");
}

function buildPhrasePlan(spans: string[], remainder: string) {
  if (!spans.length) return;
  const whole = !remainder.replace(/\band\b/gi, " ").trim();
  const unquoted = whole ? "" : normalizeWhitespace(remainder);
  const words = spans.map(span => normalize(span).match(/[\p{L}\p{N}]+/gu) ?? []);
  if (words.some(group => !group.length)) return;
  const patterns = words.map(group => new RegExp(
    "(?<![\\p{L}\\p{N}])" + group.join("[^\\p{L}\\p{N}]+") + "(?![\\p{L}\\p{N}])", "u"
  ));
  const identifier = spans[0] ?? "";
  const citation = spans.length === 1 && !remainder.trim() && identifier.length >= 3
    && /[0-9]/.test(identifier) && /[a-z]/i.test(identifier) && /^[a-z0-9]+(?:-[a-z0-9]+)*$/i.test(identifier)
    ? identifier.toLowerCase() : undefined;
  return {
    whole, spans, unquoted, patterns, citation,
    query: [unquoted, ...spans].filter(Boolean).join(" "),
    fts: words.map(group => 'chunk_text : "' + group.join(" ") + '"').join(" AND ")
  };
}

export const STOPWORD_TOKENS = new Set(SEARCH_STOPWORDS);

// Shared 3-letter domain allowlist and generic 3-letter filler denylist (see @beedle/shared)
// so filler words ("you", "get", "new", "any", "all", "due") never enter lexical scoring even
// when searched alone, while domain terms ("rat", "dbi", "omi", etc.) are always retained.
export const SHORT_DOMAIN_TOKENS = new Set<string>(SHORT_SEARCH_DOMAIN_TOKENS);
export const SHORT_FILLER_TOKENS = new Set<string>(SHORT_SEARCH_FILLER_TOKENS);

export function meaningfulLexicalTokens(query: string): string[] {
  const tokens = uniq(tokenize(query)).filter(
    (token) => token.length >= 2 && !STOPWORD_TOKENS.has(token) && !SHORT_FILLER_TOKENS.has(token)
  );
  const hasLongToken = tokens.some((token) => (token.length >= 4 || SHORT_DOMAIN_TOKENS.has(token)) && !/^\d+$/.test(token));
  return tokens
    .filter((token) => token.length >= 4 || SHORT_DOMAIN_TOKENS.has(token) || !hasLongToken || /\d/.test(token))
    .slice(0, 8);
}

// NS-01: high-confidence corrections for the domain terms users actually misspell. Consulted ONLY
// after a query returned zero results (the fallback re-runs the full pipeline with the corrected
// query), so a valid query containing one of these strings as a real name is never rewritten — it
// will have results and never reach the map.
const SEARCH_SPELL_CORRECTIONS = new Map<string, string>([
  ["habitibility", "habitability"],
  ["habitablity", "habitability"],
  ["habitabilty", "habitability"],
  ["habitality", "habitability"],
  ["harrassment", "harassment"],
  ["harasment", "harassment"],
  ["harrasment", "harassment"],
  ["evicton", "eviction"],
  ["evition", "eviction"],
  ["evciton", "eviction"],
  ["landord", "landlord"],
  ["lanlord", "landlord"],
  ["landlrod", "landlord"],
  ["tenent", "tenant"],
  ["tennant", "tenant"],
  ["maintenence", "maintenance"],
  ["maintainance", "maintenance"],
  ["maintanence", "maintenance"],
  ["negligance", "negligence"],
  ["negligense", "negligence"],
  ["apartement", "apartment"],
  ["aparment", "apartment"],
  ["subleese", "sublease"],
  ["sublese", "sublease"],
  ["nusance", "nuisance"],
  ["nuisence", "nuisance"],
  ["retalliation", "retaliation"],
  ["retaliaton", "retaliation"],
  ["relocaton", "relocation"],
  ["ordinence", "ordinance"],
  ["infestion", "infestation"],
  ["infestaton", "infestation"]
]);

export function spellCorrectQuery(query: string): string {
  const raw = String(query || "");
  if (!raw.trim()) return raw;
  let changed = false;
  const corrected = raw.replace(/[A-Za-z]+/g, (word) => {
    const replacement = SEARCH_SPELL_CORRECTIONS.get(word.toLowerCase());
    if (!replacement) return word;
    changed = true;
    return replacement;
  });
  return changed ? corrected : raw;
}

export function ftsQuote(value: string): string {
  const normalized = normalizeWhitespace(normalize(value || "").replace(/[^a-z0-9\s]/g, " "));
  return normalized ? `"${normalized.replace(/"/g, "\"\"")}"` : "";
}

// Word-boundary regexes are built from a small vocabulary of query-derived terms but were previously
// compiled fresh on EVERY call — and containsWholeWord runs per row × per term in the scoring hot loop
// (34 call sites). The patterns are pure functions of the term, so they are memoized per isolate. The
// cap guards against unbounded growth across many distinct queries; clearing resets cheaply.
const WHOLE_WORD_REGEX_CACHE_MAX = 5000;

const wholeWordRegexCache = new Map<string, RegExp>();
export function wholeWordRegex(term: string): RegExp {
  let regex = wholeWordRegexCache.get(term);
  if (!regex) {
    if (wholeWordRegexCache.size >= WHOLE_WORD_REGEX_CACHE_MAX) wholeWordRegexCache.clear();
    regex = new RegExp(`(^|[^a-z0-9])${escapeRegex(term)}([^a-z0-9]|$)`, "i");
    wholeWordRegexCache.set(term, regex);
  }
  return regex;
}

// Global-flag sibling for occurrence counting. A shared /g/ regex is only safe with
// String.prototype.match (which resets lastIndex itself) — never call .test/.exec on these.
const wholeWordCountRegexCache = new Map<string, RegExp>();
export function wholeWordCountRegex(term: string): RegExp {
  let regex = wholeWordCountRegexCache.get(term);
  if (!regex) {
    if (wholeWordCountRegexCache.size >= WHOLE_WORD_REGEX_CACHE_MAX) wholeWordCountRegexCache.clear();
    regex = new RegExp(`(^|[^a-z0-9])${escapeRegex(term)}([^a-z0-9]|$)`, "gi");
    wholeWordCountRegexCache.set(term, regex);
  }
  return regex;
}

// Most expansions are absent. Rule out those literals before running the
// case-insensitive boundary expressions. Keep the regex for other alphabets
// and for callers that pass mixed-case text as a precomputed value.
export function possibleWordMatch(text: string) {
  const hasCapitals = /[A-Z]/.test(text);
  return (term: string) => hasCapitals || /[^a-z0-9 ]/.test(term) || text.includes(term);
}

export function containsWholeWord(text: string, term: string, precomputed?: { normalizedText?: string }): boolean {
  const normalizedText = precomputed?.normalizedText ?? normalize(text);
  const normalizedTerm = normalize(term);
  if (!normalizedText || !normalizedTerm) return false;
  return wholeWordRegex(normalizedTerm).test(normalizedText);
}

// Scoring, decision ordering and passage selection ask the same question of the same normalized
// text several times in one request. This memo answers the repeats. Its owners are arrays built
// for one request's derived query context, so everything it holds is released with that request.
// Long texts, and texts beyond the total below, are computed as before.
const TEXT_MEMO_MAX_TEXT_LENGTH = 4096;
const TEXT_MEMO_MAX_TOTAL_LENGTH = 2_000_000;
type TextMemo = { totalLength: number; nextSlot: number; values: Map<string, unknown[]> };
const textMemoOwners = new WeakMap<object, { memo: TextMemo; slots: Map<string, Map<string, number>> }>();

/** Gives the arrays of one request's derived query context a shared memo for results computed against them. */
export function shareTextMemo(owners: object[]): void {
  const memo: TextMemo = { totalLength: 0, nextSlot: 0, values: new Map() };
  for (const owner of owners) textMemoOwners.set(owner, { memo, slots: new Map() });
}

/**
 * `compute()` for this owner, kind, variant and text, computed once per request.
 * The result must depend on those four alone, must not be undefined, and must not be changed by callers.
 */
export function memoizedForText<V>(owner: object | undefined, kind: string, variant: string, text: string, compute: () => V): V {
  const entry = owner && text.length <= TEXT_MEMO_MAX_TEXT_LENGTH ? textMemoOwners.get(owner) : undefined;
  if (!entry) return compute();
  let variants = entry.slots.get(kind);
  if (!variants) entry.slots.set(kind, (variants = new Map()));
  let slot = variants.get(variant);
  if (slot === undefined) variants.set(variant, (slot = entry.memo.nextSlot++));
  const known = entry.memo.values.get(text)?.[slot];
  if (known !== undefined) return known as V;
  const value = compute();
  // `compute` may have memoized another result for this text, so the text is looked up again.
  let values = entry.memo.values.get(text);
  if (!values) {
    if (entry.memo.totalLength + text.length > TEXT_MEMO_MAX_TOTAL_LENGTH) return value;
    entry.memo.totalLength += text.length;
    entry.memo.values.set(text, (values = []));
  }
  values[slot] = value;
  return value;
}
