import { conceptVariantsForToken, regularSearchForms, irregularVariantsForToken } from "@beedle/shared";
import { cachedNormalizedChunkText } from "./search-query-analysis";
import { escapeRegex, SHORT_FILLER_TOKENS, STOPWORD_TOKENS, tokenize, uniq } from "./search-text";
import type { ChunkRow, SearchContext } from "./search-types";

export const SENTENCE_FIT_BOOST = 2;
// A directly supported passage wins a close race against a partial topic match.
export const ALL_TERMS_BOOST = 0.25;
export type Vocabulary = { passages: number; counts: Map<string, number> };
type Seed = { word: string; forms: string[]; qualifier?: "in" | "out" | "during" };

export function sentenceSeeds(query: string, mixed = false): Seed[] {
  if (/["“”„‟]|\b[TL][\s-]?\d{4,}\b|\b\d{1,4}\.\d+/i.test(query)) return [];
  const tokens = tokenize(query);
  // Keep time and quantity words in a sentence, but never promote generic
  // short tokens like "you", "get" and "any" to scarce content terms.
  const words = uniq(tokens).filter(word => word.length >= 3 && !STOPWORD_TOKENS.has(word)
    && (!SHORT_FILLER_TOKENS.has(word) || /^(?:day|one|two)$/.test(word)));
  if (words.length < (mixed ? 1 : 2)) return [];
  return words.slice(0, 32).map(word => {
    // “Moved out” and “moved in” describe opposite events. A particle
    // can qualify a verb without becoming an independent search term.
    const at = tokens.indexOf(word);
    const next = tokens[at + 1];
    const seed: Seed = { word, forms: regularSearchForms(word) };
    if (/^(?:mov(?:e[sd]?|ing)|lock(?:ed|s|ing)?)$/.test(word) && next && ["in", "into", "out"].includes(next)) {
      seed.qualifier = next === "out" ? "out" : "in";
    } else if (tokens[at - 1] === "during" || (tokens[at - 1] === "the" && tokens[at - 2] === "during")) {
      // “During the day” expresses timing, whereas “three days” gives a duration.
      seed.qualifier = "during";
    }
    return seed;
  });
}

function pattern(forms: string[]) {
  return new RegExp("(?<![a-z0-9])(?:" + forms.map(escapeRegex).join("|") + ")(?![a-z0-9])", "g");
}

// Use the same term weights in every partition. Summed row counts approximate the
// union of a word's forms (a passage can contain both singular and plural).
export function buildSentencePlan(seeds: Seed[], vocabulary?: Vocabulary) {
  const terms = seeds.map(({ word, forms, qualifier }, index) => {
    const exact = forms.filter(form => form === word || !vocabulary || vocabulary.counts.has(form));
    // The irregular dictionary includes related concepts such as "mold" → "mildew".
    // Reserve full credit for surface forms, even when the dictionary mixes the two.
    const loose = uniq([...irregularVariantsForToken(word), ...conceptVariantsForToken(word)])
      .filter(form => !exact.includes(form));
    const df = exact.reduce((n, form) => n + (vocabulary?.counts.get(form) ?? 0), 0);
    const weight = vocabulary ? Math.log((vocabulary.passages + 1) / (Math.min(vocabulary.passages, df) + 0.5)) : 1;
    const qualified = qualifier && pattern(exact.flatMap(form => {
      if (qualifier === "during") return ["during the " + form, "during " + form];
      return qualifier === "out" ? [form + " out"] : [form + " in", form + " into"];
    }));
    return { word, index, weight, exact, loose, qualified, direct: pattern(exact), related: loose.length ? pattern(loose) : null };
  }).sort((a, b) => b.weight - a.weight || a.index - b.index).slice(0, 8);
  const selected = (count: number) => terms.slice(0, count).sort((a, b) => a.index - b.index);
  return {
    terms: selected(8),
    discovery: selected(4),
    groups: selected(6).map(term => [...term.exact, ...term.loose]),
    weight: terms.reduce((sum, term) => sum + term.weight, 0)
  };
}
export type SentencePlan = ReturnType<typeof buildSentencePlan>;

type Hit = { start: number; end: number; term: number };
export type PassageFit = { score: number; hits: Hit[]; exact: number; related: number; complete: boolean };

// Shortest interval containing one occurrence of every present term. Prefer
// direct evidence to a nearer synonym, and earlier text on a tie.
function tightestHits(events: Hit[], needed: number): Hit[] {
  if (needed < 2) return events.slice(0, 1);
  events.sort((a, b) => a.start - b.start);
  const counts = new Uint32Array(8);
  let left = 0, have = 0, width = Infinity, start = 0, end = 0;
  for (const [right, hit] of events.entries()) {
    if (!counts[hit.term]) have++;
    counts[hit.term] = counts[hit.term]! + 1;
    while (have === needed) {
      const first = events[left++]!;
      const span = hit.start - first.start;
      if (span < width) {
        width = span;
        start = left - 1;
        end = right;
      }
      counts[first.term] = counts[first.term]! - 1;
      if (!counts[first.term]) have--;
    }
  }
  const seen = new Set<number>();
  return events.slice(start, end + 1).filter(hit => {
    if (seen.has(hit.term)) return false;
    seen.add(hit.term);
    return true;
  });
}

export function passageFit(plan: SentencePlan, text: string): PassageFit {
  const events: Hit[] = [];
  let weight = 0, present = 0, exact = 0, related = 0;
  let complete = true;
  for (const [term, entry] of plan.terms.entries()) {
    const collect = (regex: RegExp) => {
      regex.lastIndex = 0;
      const before = events.length;
      let match: RegExpExecArray | null;
      while ((match = regex.exec(text))) events.push({ term, start: match.index, end: regex.lastIndex });
      return events.length > before;
    };
    const qualified = entry.qualified && collect(entry.qualified);
    if (entry.qualified && !qualified) complete = false;
    if (qualified || collect(entry.direct)) {
      exact |= 1 << term;
      weight += entry.weight;
    } else if (entry.related && collect(entry.related)) {
      related |= 1 << term;
      weight += entry.weight / 2;
    } else continue;
    present++;
  }
  const hits = tightestHits(events, present);
  const width = present < 2 ? Infinity : hits.at(-1)!.start - hits[0]!.start;
  const closeness = width <= 160 ? 1 : width <= 400 ? 0.6 : width <= 900 ? 0.3 : 0;
  return { score: weight / plan.weight * (0.75 + 0.25 * closeness), hits, exact, related, complete: complete && exact === (1 << plan.terms.length) - 1 };
}

export function sentenceFit(context: SearchContext, row: ChunkRow): PassageFit | undefined {
  if (!context.sentence) return;
  const cache = context.sentenceFits ??= new WeakMap<ChunkRow, PassageFit>();
  let fit = cache.get(row);
  if (!fit) {
    context.workBudget?.consume("scoringOperations");
    fit = passageFit(context.sentence, cachedNormalizedChunkText(row, context));
    cache.set(row, fit);
  }
  return fit;
}
