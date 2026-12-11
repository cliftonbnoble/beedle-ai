const CANONICAL_JUDGE_NAMES = [
  "René Juárez",
  "Andrew Yick",
  "Connie Brandon",
  "Deborah K. Lim",
  "Dorothy Chou Proudfoot",
  "Erin E. Katayama",
  "Harrison Nam",
  "Jeffrey Eckber",
  "Jill Figg Dayal",
  "Joseph Koomas",
  "Michael J. Berg",
  "Peter Kearns"
] as const;

const HONORIFIC_PREFIX = /^(judge|hon\.?|honorable|administrative law judge|alj|hearing officer|dated|date)\s+/i;
const SIGNATURE_PREFIX = /^\/?s\/?\s*/i;

function normalizeWhitespace(value: string): string {
  return String(value || "")
    .replace(/\s+/g, " ")
    .trim();
}

function stripDiacritics(value: string): string {
  return String(value || "")
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "");
}

export function normalizeJudgeLookupKey(value: string): string {
  return stripDiacritics(value)
    .toLowerCase()
    .replace(HONORIFIC_PREFIX, "")
    .replace(SIGNATURE_PREFIX, "")
    .replace(/[^a-z0-9]+/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

function judgeAliases(judge: string): string[] {
  const key = normalizeJudgeLookupKey(judge);
  const parts = key.split(" ").filter(Boolean);
  if (!parts.length) return [];
  const surname = parts.slice(-1).join(" ");
  const firstLast = parts.length >= 2 ? `${parts[0]} ${surname}` : key;
  return Array.from(new Set([key, surname, firstLast].filter(Boolean)));
}

// Canonical aliases depend only on the fixed judge list. Keep its precedence on partial matches.
const canonicalJudgeAliases = CANONICAL_JUDGE_NAMES.map(judge => ({ judge, aliases: judgeAliases(judge) }));
// The same aliases between the spaces that mark a whole-name match in a space-padded lookup key.
const paddedJudgeAliases = canonicalJudgeAliases.map(({ judge, aliases }) => ({ judge, aliases: aliases.filter(Boolean).map(alias => ` ${alias} `) }));
// An alias can only match where its last word stands as a word of its own, so one test rules out most text.
const judgeAliasLastWords = Array.from(new Set(paddedJudgeAliases.flatMap(({ aliases }) => aliases.map(alias => alias.trim()).map(alias => alias.slice(alias.lastIndexOf(" ") + 1)))));
const JUDGE_ALIAS_LAST_WORD_IN_KEY = new RegExp(` (?:${judgeAliasLastWords.join("|")}) `);
// The same test on text as written. It holds only where the lookup key is the text itself, lowercased
// and split at everything but letters and digits: text with no character that stripDiacritics or
// lowercasing could turn into a letter, digit or space, and no leading prefix for the key to drop.
const JUDGE_ALIAS_LAST_WORD_IN_TEXT = new RegExp(`(?<![a-z0-9])(?:${judgeAliasLastWords.join("|")})(?![a-z0-9])`, "i");
const MAY_CHANGE_WORDS_IN_KEY = /[\u0080-\u00a0\u00c0-\u200f\u2028-\u202f\u205f-\uffff]/;

function containsWholeJudgeAlias(haystack: string, alias: string): boolean {
  if (!haystack || !alias) return false;
  return ` ${haystack} `.includes(` ${alias} `);
}

function toDisplayJudgeCase(value: string): string {
  return normalizeWhitespace(value)
    .split(/\s+/)
    .map((part) => {
      if (!part) return part;
      if (/^[A-Z]\.$/.test(part)) return part;
      if (/^[A-Z]{1,3}$/.test(part)) return part;
      const pieces = part.split(/([.'’-])/);
      return pieces
        .map((piece) => {
          if (!piece) return piece;
          if (/^[.'’-]$/.test(piece)) return piece;
          const lower = piece.toLowerCase();
          return lower.charAt(0).toUpperCase() + lower.slice(1);
        })
        .join("");
    })
    .join(" ");
}

// Author names come from a small vocabulary and are canonicalized for every row a search scores.
const CANONICAL_JUDGE_NAME_MEMO_MAX = 1024;
const canonicalJudgeNameMemo = new Map<string, string | null>();

export function canonicalizeJudgeName(value: string | null | undefined): string | null {
  if (!value || value.length > 200) return findCanonicalJudgeName(value);
  let canonical = canonicalJudgeNameMemo.get(value);
  if (canonical === undefined) {
    canonical = findCanonicalJudgeName(value);
    if (canonicalJudgeNameMemo.size >= CANONICAL_JUDGE_NAME_MEMO_MAX) canonicalJudgeNameMemo.clear();
    canonicalJudgeNameMemo.set(value, canonical);
  }
  return canonical;
}

function findCanonicalJudgeName(value: string | null | undefined): string | null {
  const raw = normalizeWhitespace(value || "");
  if (!raw) return null;
  const normalized = normalizeJudgeLookupKey(raw);
  if (!normalized) return null;

  for (const { judge, aliases } of canonicalJudgeAliases) {
    for (const alias of aliases) {
      if (normalized === alias) return judge;
    }
  }
  for (const { judge, aliases } of canonicalJudgeAliases) {
    for (const alias of aliases) {
      if (containsWholeJudgeAlias(normalized, alias)) return judge;
    }
  }

  return raw;
}

function isClearlyInvalidNonblankJudge(value: string): boolean {
  const raw = normalizeWhitespace(value);
  if (!raw) return false;
  if (CANONICAL_JUDGE_NAMES.includes(raw as (typeof CANONICAL_JUDGE_NAMES)[number])) return false;
  if (/^unknown$|^judge unknown$|^<unknown>$/i.test(raw)) return true;
  if (/san francisco|francisco|california/i.test(raw)) return true;
  if (/[.,]{2,}/.test(raw)) return true;
  if (/\b(llc|trust|properties|management)\b/i.test(raw)) return true;
  if (/\b(storage|space|denied|seismic|scaffolding|security|gate|retrofit|subtenant|smoke|sidewalk|roof|camera|petition|minute order|decision)\b/i.test(raw)) {
    return true;
  }
  if (/[0-9]/.test(raw)) return true;
  if (raw.length < 4) return true;
  const displayCase = toDisplayJudgeCase(raw);
  const looksLikeName = /^[A-Z][A-Za-z'’. -]+(?:\s+[A-Z][A-Za-z'’. -]+){1,4}$/.test(displayCase);
  return !looksLikeName;
}

export function sanitizeDisplayJudgeName(value: string | null | undefined): string | null {
  const canonical = canonicalizeJudgeName(value);
  if (!canonical) return null;
  if (isClearlyInvalidNonblankJudge(canonical)) return null;
  if (CANONICAL_JUDGE_NAMES.includes(canonical as (typeof CANONICAL_JUDGE_NAMES)[number])) return canonical;
  return toDisplayJudgeCase(canonical);
}

export function extractCanonicalJudgeNamesFromText(text: string): string[] {
  const raw = text || "";
  if (!MAY_CHANGE_WORDS_IN_KEY.test(raw) && !HONORIFIC_PREFIX.test(raw) && !SIGNATURE_PREFIX.test(raw) && !JUDGE_ALIAS_LAST_WORD_IN_TEXT.test(raw)) return [];
  const lookup = normalizeJudgeLookupKey(raw);
  if (!lookup) return [];
  const padded = ` ${lookup} `;
  if (!JUDGE_ALIAS_LAST_WORD_IN_KEY.test(padded)) return [];
  const matched: string[] = [];
  for (const { judge, aliases } of paddedJudgeAliases) {
    if (aliases.some(alias => padded.includes(alias))) matched.push(judge);
  }
  return Array.from(new Set(matched));
}

export function inferJudgeFromTextFragments(fragments: Array<string | null | undefined>): string | null {
  const signatureMatches = new Set<string>();
  const canonicalMatches = new Set<string>();

  for (const fragment of fragments) {
    const raw = String(fragment || "");
    if (!raw.trim()) continue;

    const signatureMatch = raw.match(/\n\/?s\/?\s*([A-Z][A-Za-z .,'-]{3,90})\b/i);
    if (signatureMatch?.[1]) {
      const canonical = canonicalizeJudgeName(normalizeWhitespace(signatureMatch[1]));
      if (canonical && CANONICAL_JUDGE_NAMES.includes(canonical as (typeof CANONICAL_JUDGE_NAMES)[number])) {
        signatureMatches.add(canonical);
      }
    }

    for (const judge of extractCanonicalJudgeNamesFromText(raw)) {
      canonicalMatches.add(judge);
    }
  }

  if (signatureMatches.size === 1) return Array.from(signatureMatches)[0] || null;
  if (signatureMatches.size > 1) return null;
  if (canonicalMatches.size === 1) return Array.from(canonicalMatches)[0] || null;
  return null;
}

export function judgeSearchTerms(authorName: string | null | undefined): string[] {
  const canonical = canonicalizeJudgeName(authorName);
  if (!canonical) return [];
  const key = normalizeJudgeLookupKey(canonical);
  return Array.from(
    new Set(
      [
        canonical,
        key,
        ...judgeAliases(canonical)
      ].filter(Boolean)
    )
  );
}

export function judgeSqlMatchValues(
  authorName: string | null | undefined,
  options: { includeHonorifics?: boolean } = {}
): string[] {
  const canonical = canonicalizeJudgeName(authorName);
  if (!canonical) return [];
  const baseValues = new Set<string>([canonical]);
  const unaccented = stripDiacritics(canonical);
  if (unaccented) baseValues.add(unaccented);

  // Drop middle initial(s) like "Deborah K. Lim" -> "Deborah Lim" so older documents
  // without middle initials match the canonical judge filter.
  const withoutMiddleInitial = normalizeWhitespace(canonical.replace(/\b[A-Z]\.?\s+/g, " "));
  if (withoutMiddleInitial && withoutMiddleInitial.split(" ").length >= 2) {
    baseValues.add(withoutMiddleInitial);
    const unaccentedNoMiddle = stripDiacritics(withoutMiddleInitial);
    if (unaccentedNoMiddle) baseValues.add(unaccentedNoMiddle);
  }

  const isCanonical = CANONICAL_JUDGE_NAMES.includes(canonical as (typeof CANONICAL_JUDGE_NAMES)[number]);
  if (options.includeHonorifics && isCanonical) {
    for (const value of Array.from(baseValues)) {
      baseValues.add(`Judge ${value}`);
    }
  }
  return Array.from(baseValues).filter(Boolean);
}

export function queryReferencesJudge(query: string): string[] {
  return extractCanonicalJudgeNamesFromText(query || "");
}
