import { conceptVariantsForToken, regularSearchForms, irregularVariantsForToken } from "@beedle/shared";
import { cachedNormalizedChunkText } from "./search-query-analysis";
import { escapeRegex, normalize, SHORT_FILLER_TOKENS, STOPWORD_TOKENS, tokenize, uniq } from "./search-text";
import type { ChunkRow, SearchContext } from "./search-types";
import { rentChange } from "./search-rent-change";
import { actorRequest, rulingRequest } from "./search-sentence-intent";
import { evidenceWindow, type EvidenceHints, type Hit, type EvidenceWindow } from "./search-sentence-evidence";

export const SENTENCE_FIT_BOOST = 2;
// A directly supported passage wins a close race against a partial topic match.
export const ALL_TERMS_BOOST = 0.25;
export type Vocabulary = { passages: number; counts: Map<string, number> };
type Seed = EvidenceHints & { query?: string; guardCoverage?: boolean; afterAnd?: boolean; derived?: string[]; compound?: string[]; word: string; forms: string[]; qualifier?: "in" | "out" | "during" };
const bedBug = /(?<![a-z0-9_-])bed[ -]?bugs?(?![a-z0-9_-])/gi;
const joinedBedBugForms = ["bedbug", "bedbugs"];
const bedBugForms = [...joinedBedBugForms, "bed bug", "bed bugs", "bed-bug", "bed-bugs"];

export function expandBedBugSpelling(query: string) {
  return query.replace(bedBug, "bed bugs");
}

const amounts = ["zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten", "eleven", "twelve"];

// Candidate roots are looked up alongside the typed forms. Never strip a
// negative prefix or let these guesses qualify for exact-word credit.
function derivedForms(word: string) {
  if (!/^[a-z]{6,64}$/.test(word)) return [];
  if (/(?:tion|sion|ment)al$/.test(word)) return [word.slice(0, -2)];
  if (/tural$/.test(word)) return [word.slice(0, -2) + "e"];
  if (/ments?$/.test(word)) {
    const stem = word.replace(/ments?$/, "");
    if (stem.length >= 4) return [stem.endsWith("e") ? stem + "d" : stem + "ed"];
  }
  if (/ations?$/.test(word)) {
    const stem = word.replace(/ations?$/, "");
    if (stem.length >= 4) return [stem + "ate", stem + "ated"];
  }
  return [];
}

export function sentenceSeeds(query: string, mixed = false): Seed[] {
  const change = !mixed && rentChange(normalize(query));
  if (change) query = normalize(query).replace(change.raw, "from " + change.key);
  if (/["“”„‟]|\b[TL][\s-]?\d{4,}\b|\b\d{1,4}\.\d+/i.test(query)) return [];
  const normalized = normalize(query);
  // Only join known compounds. Keep the typed tokens for match labels and
  // cursor snapshots, while counting the whole concept once in a sentence.
  const compound = !mixed && normalized.match(bedBug)?.[0];
  const tokens = tokenize(compound ? expandBedBugSpelling(normalized) : normalized);
  const negated = new Set(Array.from(normalized.matchAll(/n['’]t ([a-z]+)/g), match => match[1]));
  // Keep time and quantity words in a sentence, but never promote generic
  // short tokens like "you", "get" and "any" to scarce content terms.
  const particle = /^(?:up|off|down|away|back|out)$/;
  const conjunction = tokens.indexOf("and");
  const words = uniq(tokens.filter((word, i) => word.length >= 3 && !STOPWORD_TOKENS.has(word)
    && (!SHORT_FILLER_TOKENS.has(word) || /^(?:day|one|two)$/.test(word)
      || (tokens[i - 1] === "not" && particle.test(tokens[i + 1] ?? "")))));
  if (words.length < (mixed ? 1 : 2)) return [];
  // Tokenization drops isolated digits. Keep a quantity with its unit for
  // scoring only, without adding numbers to the discovery query or session.
  const durations = [];
  for (const match of normalized.matchAll(/(?<![\w.])([a-z]+|\d{1,4}) (hours?|days?|weeks?|months?|years?)\b/g)) {
    const amount = match[1]!;
    const value = /^\d+$/.test(amount) ? Number(amount) : amounts.indexOf(amount);
    if (value < 0) continue;
    const forms = [String(value), amounts[value]].filter(Boolean);
    durations.push({ unit: match[2], word: amount, prefix: new RegExp("(?<![\\w.])(?:" + forms.join("|") + ")[ -]$") });
  }
  // Keep broad matches when several different durations are requested.
  const duration = durations.length === 1 ? durations[0] : undefined;
  // Two coordinated actions may share a subject. Also protect durations
  // that cannot be reduced to a single number for the usual window check.
  const firstPast = tokens.findIndex(word => /[a-z]{3}ed$/.test(word));
  const guardCoverage = (firstPast >= 0 && tokens.some((token, i) => i > firstPast
    && /^(?:and|or)$/.test(token) && /[a-z]{3}ed$/.test(tokens[i + 1] ?? "")))
    || /\b(?:few|several|many|multiple) (?:hours|days|weeks|months|years)\b/.test(normalized);
  return words.slice(0, 32).map((word, index) => {
    // “Moved out” and “moved in” describe opposite events. A particle
    // can qualify a verb without becoming an independent search term.
    const at = tokens.indexOf(word);
    const next = tokens[at + 1];
    // Plural nouns ending in -ues are ambiguous with verbs ending in -ue.
    // An occurrence of "issued" is not a match for "issues".
    const forms = !mixed && /^flood(?:s|ed|ing)?$/.test(word)
      ? uniq([word, "flood", "floods", "flooded", "flooding"])
      : /ues$/.test(word) ? [word, word.slice(0, -1)] : regularSearchForms(word);
    const seed: Seed = { word, forms, derived: mixed ? [] : derivedForms(word) };
    // Retain query context once, before the rarity cut. Quoted searches
    // use only the literal filters and their original unquoted terms.
    if (!mixed && index === 0) seed.query = normalized;
    if (guardCoverage) seed.guardCoverage = true;
    if (conjunction > 0 && at > conjunction) seed.afterAnd = true;
    if (compound && (word === "bed" || word === "bugs")) seed.compound = tokenize(compound);
    const previous = tokens[at - 1] ?? "";
    if (/^(?:no|not|never|without)$/.test(previous) || negated.has(word)) seed.negative = true;
    if (previous === "stopped" && word.endsWith("ing")) seed.negative = "stopped";
    if (/^(?:was|were|been|is|are)$/.test(previous) && word.endsWith("ed")) seed.passive = true;
    if (word.endsWith("ed") && words.includes(previous) && /^(?:to|the|an?)$/.test(next ?? "")) seed.subject = previous;
    // Only infer an object for a simple repair request ending in a noun.
    // Leave compound requests and prepositional phrases on the broad path.
    if (seed.subject && /^(?:refused|declined|failed)$/.test(word) && next === "to" && /^(?:fix|repair)$/.test(tokens[at + 2] ?? "")) {
      const tail = tokens.slice(at + 3);
      if (/^(?:the|an)$/.test(tail[0] ?? "")) tail.shift();
      const target = tail.at(-1);
      const simple = tail.length === 1 || (tail.length === 2 && /^(?:[a-z]+(?:ing|ed)|broken)$/.test(tail[0]!));
      if (simple && target && words.includes(target)) seed.repairTarget = target;
    }
    if (seed.negative && next && particle.test(next)) seed.particle = next;
    if (next === "into" && word.endsWith("ing")) seed.into = true;
    if (/^(?:in|on|around|at)$/.test(previous === "the" ? tokens[at - 2] ?? "" : previous)) seed.location = true;
    if (duration?.unit === word) seed.amount = duration;
    if (/^(?:mov(?:e[sd]?|ing)|lock(?:ed|s|ing)?)$/.test(word) && next && ["in", "into", "out"].includes(next)) {
      seed.qualifier = next === "out" ? "out" : "in";
      // Discovery uses a unique set of words. A repeated verb with opposite
      // directions still describes two different events in the question.
      const reverse = seed.qualifier === "out" ? ["in", "into"] : ["out"];
      if (tokens.some((token, i) => token === word && reverse.includes(tokens[i + 1] ?? ""))) {
        seed.counterpart = pattern(seed.forms.flatMap(form => reverse.map(part => form + " " + part)), "");
        if (words.includes(previous)) seed.subject = previous;
      }
    } else if (tokens[at - 1] === "during" || (tokens[at - 1] === "the" && tokens[at - 2] === "during")) {
      // “During the day” expresses timing, whereas “three days” gives a duration.
      seed.qualifier = "during";
    }
    return seed;
  });
}

function withAlternative(original: RegExp | null, alternative: RegExp) {
  return new RegExp(original ? original.source + "|" + alternative.source : alternative.source, "g");
}

function pattern(forms: string[], flags = "g") {
  return new RegExp("(?<![a-z0-9])(?:" + forms.map(escapeRegex).join("|") + ")(?![a-z0-9])", flags);
}

// Use the same term weights in every partition. Summed row counts approximate the
// union of a word's forms (a passage can contain both singular and plural).
export function buildSentencePlan(seeds: Seed[], vocabulary?: Vocabulary) {
  const change = seeds[0]?.query && rentChange(seeds[0].query);
  const terms = seeds.map(({ word, forms, derived, qualifier, query: _query, ...hints }, index) => {
    const exact = forms.filter(form => form === word || !vocabulary || vocabulary.counts.has(form));
    // FTS tokenizes "$1,250" differently from "1250". Keep both forms
    // in the same term group and compare whole amounts in the passage.
    const money = change && change.values.includes(word);
    if (money && word.length > 3) exact.push(word.replace(/\B(?=(\d{3})+$)/g, ","));
    // The irregular dictionary includes related concepts such as "mold" → "mildew".
    // Reserve full credit for surface forms, even when the dictionary mixes the two.
    const roots = derived?.filter(form => (vocabulary?.counts.get(form) ?? 0) > (vocabulary?.counts.get(word) ?? 0)
      && !seeds.some(seed => seed.forms.includes(form))) ?? [];
    const loose = uniq([...roots, ...irregularVariantsForToken(word), ...conceptVariantsForToken(word)])
      .filter(form => !exact.includes(form));
    const df = exact.reduce((n, form) => n + (vocabulary?.counts.get(form) ?? 0), 0);
    const weight = vocabulary ? Math.log((vocabulary.passages + 1) / (Math.min(vocabulary.passages, df) + 0.5)) : 1;
    const qualified = qualifier && pattern(exact.flatMap(form => {
      if (qualifier === "during") return ["during the " + form, "during " + form];
      return qualifier === "out" ? [form + " out"] : [form + " in", form + " into"];
    }));
    const direct = money
      ? new RegExp("(?<![a-z0-9]|\\d[.,])(?:" + exact.map(escapeRegex).join("|") + ")(?:\\.00)?(?![a-z0-9]|[.,]\\d|%)", "g")
      : pattern(exact);
    return { word, index, weight, exact, loose, roots, qualified, qualifier, ...hints, direct, related: loose.length ? pattern(loose) : null };
  }).sort((a, b) => b.weight - a.weight || a.index - b.index).slice(0, 8);
  const selected = (count: number) => terms.slice(0, count).sort((a, b) => a.index - b.index);
  // Keep the original word groups for candidate discovery. Combining them
  // there would drop decisions before we can inspect their passages.
  const discoveryTerm = (term: typeof terms[number]) => term.compound
    ? { ...term, exact: [...term.exact, ...joinedBedBugForms] } : term;
  const lexical = selected(8);
  // In a weak match, specific words in the body are more informative than
  // the decision date. Exclude very common words from this fallback scan.
  const anchors = selected(6).filter(term => term.weight >= Math.log(100) && !term.negative)
    .flatMap(term => [...term.exact, ...term.roots].filter(form =>
      vocabulary && (vocabulary.counts.get(form) ?? Infinity) <= vocabulary.passages / 100));
  const spoilage = lexical.some(t => t.word === "food") && lexical.some(t => t.word === "spoiled");
  const inward = lexical.some(term => term.into);
  const ordered = lexical.flatMap((term, i) => {
    if (term.compound && lexical.findIndex(t => t.compound) !== i) return [];
    if (term.compound) {
      return [{ ...term, word: "bedbug", exact: bedBugForms, direct: pattern(bedBugForms), loose: [], related: null }];
    }
    // These are contextual alternatives in a passage, not additional
    // discovery terms. Keep loose matches distinct from the typed words.
    if (term.word === "basement") {
      // Don't give "based on the evidence" credit for a location. Keep
      // candidate discovery independent from this stricter passage test.
      const forms = term.loose.filter(form => form !== "based");
      return [{ ...term, related: forms.length ? pattern(forms) : null }];
    }
    if (inward && term.word === "neighbor") {
      return [{ ...term, related: withAlternative(term.related, /(?<=\bfrom (?:the |an? )?)neighbou?ring(?= (?:unit|apartment|room)\b)/) }];
    }
    // "Broke a window" and "rotted wood" are not appliance failures
    // or food spoilage. Bind each alternate predicate to its own subject.
    if (spoilage && term.word === "broken") {
      return [{ ...term,
        direct: withAlternative(term.direct, /(?<=\b(?:refrigerator|fridge|freezer) )broke\b/),
        related: withAlternative(term.related, /(?<=\b(?:refrigerator|fridge|freezer) )(?:did not function properly|malfunctioned)\b/)
      }];
    }
    if (spoilage && term.word === "spoiled") {
      return [{ ...term, related: withAlternative(term.related, /(?<=\bfood )(?:rotted|went bad)\b/) }];
    }
    return [term];
  });
  const repairTarget = ordered.find(term => term.repairTarget)?.repairTarget;
  const unit = ordered.findIndex(term => term.amount);
  const amount = ordered[unit]?.amount;
  const count = amount ? ordered.findIndex(term => term.word === amount.word) : -1;
  const subjects = ordered.map((_, i) => i).filter(i => i !== unit && i !== count);
  // "Not working" alone could refer to any service. Require another
  // content word when available, but allow a lone subject like "no heat".
  const timed = subjects.filter(i => !ordered[i]!.negative);
  const query = seeds[0]?.query;
  // A long question can lose an entire common phrase at the rarity cut.
  // Keep adjacent omitted words for corroboration only, never discovery.
  const omitted = seeds.filter(seed => !terms.some(term => term.word === seed.word)).map(seed => seed.word);
  const tokens = query && omitted.length >= 2 ? tokenize(query) : [];
  const pairs = tokens.flatMap((word, i) => omitted.includes(word) && omitted.includes(tokens[i + 1] ?? "")
    ? [word + " " + tokens[i + 1]] : []);
  const right = ordered.filter(term => term.afterAnd).length;
  return {
    terms: ordered,
    ruling: query ? rulingRequest(query, ordered) : undefined,
    actor: query ? actorRequest(query, ordered) : undefined,
    contextPhrase: pairs.length ? pattern(uniq(pairs)) : undefined,
    anchors,
    guardCoverage: seeds.some(seed => seed.guardCoverage),
    paired: query && right >= 2 && ordered.length - right >= 2 ? [ordered.length - right, right] : undefined,
    // Only a loss of use or access warrants looking for nearby restrictions.
    // Unrelated adjectives (e.g. "unreasonable") and double negatives do not.
    restricted: /\b(?:not|never) be (?:used|accessed)\b/.test(query ?? "") || ordered.some(t => t.negative ? /^(?:use|used|access|accessible|available)$/.test(t.word)
      : /^(?:unusable|inaccessible|unreachable|unavailable)$/.test(t.word)),
    definitionQuery: seeds.some(seed => /^(?:defin(?:e|ition|ed|es)|means|ordinance|section|statutory|code|rule)$/.test(seed.word)),
    compound: ordered.find(term => term.compound),
    repairObject: repairTarget ? ordered.findIndex(term => term.word === repairTarget) : -1,
    passiveDirections: ordered.some(term => term.passive)
      ? ordered.flatMap((term, i) => term.qualifier === "in" || term.qualifier === "out" ? [i] : []) : [],
    inward,
    spoilage,
    missedCollection: ordered.some(term => term.negative && term.particle === "up" && /^pick(?:ed)?$/.test(term.word))
      && ordered.some(term => /^(?:garbage|trash|rubbish)$/.test(term.word))
      && ordered.some((term, i) => term.word === "common" && /^areas?$/.test(ordered[i + 1]?.word ?? "")),
    location: ordered.some(term => term.location),
    actions: ordered.flatMap((term, i) => term.subject || term.counterpart ? [i] : []),
    negated: ordered.some(term => term.negative),
    duration: amount && subjects.length
      ? { unit, count, prefix: amount.prefix, subjects: timed.length ? timed : subjects } : undefined,
    // A joined FTS token supplies both halves during discovery.
    discovery: selected(4).map(discoveryTerm),
    lexicalTokens: lexical.map(term => term.word),
    // A standalone compound has no other concept to find the passage.
    // Keep joined forms out of relaxed multi-concept groups, where a
    // single word could otherwise satisfy a two-concept fallback.
    groups: selected(6).map(term => {
      const forms = ordered.length === 1 ? discoveryTerm(term).exact : term.exact;
      return [...forms, ...term.loose];
    }),
    weight: ordered.reduce((sum, term) => sum + term.weight, 0)
  };
}
export type SentencePlan = ReturnType<typeof buildSentencePlan> & { recollection?: boolean };

export type PassageFit = { score: number; hits: Hit[]; exact: number; related: number; complete: boolean; evidence?: EvidenceWindow };

// For long recollections, give independent corroborating clues more
// weight than repeats of a single rare term. A distinctive adjacent pair
// also counts as evidence when the two words survive in the same order.
export function recollectionBoost(plan: SentencePlan, fit: PassageFit) {
  const matched = new Set<string>();
  let previous: Hit | undefined;
  let phrase = false;
  for (const hit of fit.hits) {
    if (!(fit.exact & (1 << hit.term))) continue;
    const term = plan.terms[hit.term]!;
    if (term.exact.some(t => matched.has(t))) continue;
    if (previous && previous.end + 1 === hit.start) {
      const prior = plan.terms[previous.term]!;
      if (term.index === prior.index + 1 && Math.min(term.weight, prior.weight) >= Math.log(100)) phrase = true;
    }
    matched.add(term.word);
    previous = hit;
  }
  return Math.max(0, matched.size - 2) + Number(phrase);
}

export function passageBoost(fit: PassageFit) {
  return SENTENCE_FIT_BOOST * fit.score + (fit.complete ? ALL_TERMS_BOOST : 0);
}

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

export function passageFit(plan: SentencePlan, text: string, useEvidence = true): PassageFit {
  const events: Hit[] = [];
  let weight = 0, present = 0, exact = 0, related = 0;
  let complete = true;
  for (const [term, entry] of plan.terms.entries()) {
    const collect = (regex: RegExp) => {
      regex.lastIndex = 0;
      const before = events.length;
      let match: RegExpExecArray | null;
      while ((match = regex.exec(text))) events.push({ term, start: match.index, end: regex.lastIndex, qualified: regex === entry.qualified });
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
  const fit: PassageFit = { score: weight / plan.weight * (0.75 + 0.25 * closeness), hits, exact, related, complete: complete && exact === (1 << plan.terms.length) - 1 };
  if (useEvidence && plan.terms.length >= 2) {
    // tightestHits has already put the occurrences into reading order.
    fit.evidence = evidenceWindow(plan, text, events, { exact, related, boost: passageBoost(fit) });
  }
  return fit;
}

export function sentenceFit(context: SearchContext, row: ChunkRow): PassageFit | undefined {
  if (!context.sentence) return;
  const cache = context.sentenceFits ??= new WeakMap<ChunkRow, PassageFit>();
  let fit = cache.get(row);
  if (!fit) {
    context.workBudget?.consume("scoringOperations");
    fit = passageFit(context.sentence, cachedNormalizedChunkText(row, context), !context.requiredPhrases);
    cache.set(row, fit);
  }
  return fit;
}
