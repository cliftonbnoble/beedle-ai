import { actorEvidence, rulingEvidence, type Finding } from "./search-sentence-intent";
import type { SentencePlan } from "./search-sentence";

export type Hit = { start: number; end: number; term: number; qualified?: boolean };
export type EvidenceHints = {
  negative?: true | "stopped";
  passive?: boolean;
  subject?: string;
  repairTarget?: string;
  particle?: string;
  counterpart?: RegExp;
  into?: boolean;
  location?: boolean;
  amount?: { word: string; prefix: RegExp };
};
export type EvidenceWindow = { boost: number; finding?: Finding; supportsRuling?: boolean; contextHit?: Hit; span?: { start: number; end: number }; hits?: Hit[]; equivalent?: number };

// Leave room for context on both sides of a match in the 270 character preview.
const windowLength = 220;
// Do not treat a decimal or a numbered legal reference as a sentence break.
const boundary = /[;!?]|[.](?=\s|$)|(?:^|\s)(?:\(\d+\)|\d+\)|\([a-z]\))|\b(?:but|however|whereas)\b/;
const negative = /\b(?:not|never|no|without|failed to|failure to|stopped|unable to|[a-z]+n['’]t)(?: (?:yet|been|ever|any|a|the|longer|prior|proper|giving|him|her|written|able|to|fully|consistently|properly|always|working|consistent supply of)){0,4} $/;
const withoutGiving = /\bwithout (?:giving|providing) (?:the |an? )?\w+ (?:prior |written )?$/;
// A single negation can cover two verbs, as in "did not fit or close".
// Do not carry it across a new subject, punctuation or a contrast.
const sharedNegative = /^ (?:(?:do|does|did|will|would|can|could) )?(?:not|never|cannot|[a-z]+n['’]t) [a-z]+ (?:or|nor) $/;
const hypothetical = /\b(?:if|would(?! not)|could(?! not)|might|shall|propos(?:e[ds]?|ing)|plans? to|threaten(?:ed|s)? to|either|or by|under (?:certain|some) circumstances)\b/;

type PassageSupport = { directionMatched: boolean; repairObject?: Hit };

// Limit weaker repair evidence to a named actor who did not act or
// an object that remained unrepaired. "No reason not to fix" is neither.
const activeFailure = /^ (?:(?:(?:did|does|do|will|would|could|had|has|have) not|[a-z]+n['’]t|never) (?:yet )?|failed to )$/;
const passiveFailure = /^ (?:[a-z]+ ){0,2}(?:was|were|is|are|has|have|had) (?:not|never) (?:yet )?(?:been )?$/;

function repairSupport(plan: SentencePlan, text: string, hits: Hit[], term: number, named?: Hit) {
  if (!named) return 0;
  const index = named.term;
  const action = hits.find(h => h.term === term);
  if (!action) {
    // A documented failure to fix the named object is weaker evidence
    // than an explicit refusal. A completed repair earns neither bonus.
    const object = hits.find(h => h.term === index);
    const repair = hits.find(h => /^(?:fix|repair)$/.test(plan.terms[h.term]!.word));
    if (!object || !repair) return 0;
    const gap = object.start < repair.start ? text.slice(object.end, repair.start) : text.slice(repair.end, object.start);
    if (/[,;]|\b(?:and|or)\b/.test(gap)) return 0;
    if (object.start < repair.start) return passiveFailure.test(gap) ? 0.45 : 0;
    const actor = hits.find(h => plan.terms[h.term]!.word === plan.terms[term]!.subject && h.end < repair.start);
    return actor && activeFailure.test(text.slice(actor.end, repair.start)) ? 0.45 : 0;
  }
  // "Fix the leak" and "make repairs" can refer back to an already
  // named object. A different action on the object is partial evidence.
  const mentioned = named.end <= action.start;
  const after = text.slice(action.end, action.end + 55);
  if (mentioned && /^ to (?:make (?:[a-z]+ )?repairs?(?! to\b)|(?:fix|repair) (?:it|them))\b/.test(after)) return 1.5;
  for (const hit of hits) {
    if (hit.start < action.end) continue;
    const between = text.slice(action.end, hit.start);
    if (hit.term === index && /^ to (?:[a-z]+ ){1,4}$/.test(between)) {
      return /^ to (?:fix|repair) /.test(between) ? 1.5 : 1;
    }
    if (mentioned && hit.term === index - 1 && /ing$/.test(plan.terms[hit.term]!.word)
      && /^ to (?:fix|repair) (?:the )?$/.test(between)) return 1.5;
  }
  return 0;
}

// A second party can be the one refusing an offer or changing a lock.
// Test the subject before crediting other qualifiers on that action.
function actionSupport(plan: SentencePlan, text: string, hits: Hit[], phrase: string, passage: PassageSupport) {
  let adjustment = 0;
  let actorMatched = true;
  for (const term of plan.actions) {
    const index = hits.findIndex(hit => hit.term === term);
    const { subject, counterpart, repairTarget } = plan.terms[term]!;
    const action = hits[index];
    const prior = hits[index - 1];
    const sameActor = !subject || (action && prior && plan.terms[prior.term]!.word === subject
      && /^ (?:(?:has|had|have|[a-z]+ly) )*$/.test(text.slice(prior.end, action.start)));
    if (!sameActor) actorMatched = false;
    if (counterpart) {
      if (!sameActor || !action?.qualified) return;
      const nearby = text.slice(Math.max(0, action.start - windowLength), action.end + windowLength);
      if (!counterpart.test(nearby)) return;
      adjustment += 1.5;
    } else if (action && !sameActor) {
      adjustment -= 0.75;
    } else if (!plan.negated || /\b(?:without|not|no|never|failed to)\b/.test(phrase)) {
      // Do not reward the actor alone when the question also specifies
      // what the actor failed to do.
      if (repairTarget && plan.repairObject >= 0) adjustment += repairSupport(plan, text, hits, term, passage.repairObject);
      else if (action) adjustment += 1;
    }
  }
  return { actorMatched, adjustment };
}

// Distinguish a sighting from advice to buy a protective cover. Keep both
// hits in the same clause and allow the object to precede the infestation.
function infestationLocation(plan: SentencePlan, text: string, hits: Hit[]) {
  const pest = hits.find(hit => plan.terms[hit.term] === plan.compound);
  const place = hits.find(hit => plan.terms[hit.term]!.location);
  if (!pest || !place) return 0;
  if (/^ (?:and pillow )?(?:cover|protector|encasement)s?\b/.test(text.slice(place.end, place.end + 40))) return -0.75;
  if (pest.start < place.start) {
    const gap = text.slice(pest.end, place.start);
    if (/\b(?:not|never|outside|away|except|without)\b/.test(gap)) return 0;
    const located = /^ (?:infestations? |(?:were |was )?(?:seen |found |observed |discovered )?)?(?:in|inside|on|under|around) (?:[a-z’']+ ){0,4}$/.test(gap);
    const listed = /^ (?:were |was )?(?:seen|observed|found) (?:as being )?(?:[a-z]+,? ){1,4}$/.test(gap);
    return located || listed ? 1.5 : 0;
  }
  const gap = text.slice(place.end, pest.start);
  return /^ (?:to (?:[a-z]+ ){1,4})?(?:(?:that |which )?(?:had|has|contained|contains)|(?:was |were )?infested with) $/.test(gap) ? 1.5 : 0;
}

// Limit negation to the immediate action. A rejected claim is still relevant.
function relationship(plan: SentencePlan, text: string, hits: Hit[], passage: PassageSupport, allPresent: boolean) {
  const first = hits[0]!;
  const last = hits[hits.length - 1]!;
  const phrase = text.slice(first.start, last.end);
  const support = actionSupport(plan, text, hits, phrase, passage);
  if (!support) return -1;
  const prefix = text.slice(Math.max(0, first.start - 55), first.start).split(boundary).pop()!;
  const suffix = text.slice(last.end, last.end + 45);
  const conditional = hypothetical.test(prefix + phrase);
  let adjustment = support.adjustment - (conditional ? 1 : 0);
  // A bare section title following an unrelated paragraph is weak evidence.
  if (!prefix.trim() && !suffix.trim() && first.start > 0) adjustment -= 0.5;
  if (phrase.includes(",")) adjustment -= 0.25;
  if (!conditional && plan.inward && /\bfrom (?:the |an? )?neighbou?ring (?:unit|apartment|room)\b/.test(phrase)
    && /^ (?:#[\w-]+ )?(?:fills?|enters?|entered|entered into) (?:the |her |his |their )?(?:unit|apartment|room)\b/.test(suffix)) {
    adjustment += 0.7;
  }
  if (plan.location && plan.compound) {
    if (!conditional) adjustment += infestationLocation(plan, text, hits);
  } else if (plan.location) {
    const located = /\b(?:in|on|at|around|near|inside|under|above|below|contain(?:ed|s|ing)?)\b/.test(phrase)
      || /\b(?:surround\w*|around|cover\w*) (?:it|them)\b/.test(suffix);
    if (located && !/\band (?:caused|other)\b/.test(phrase)) adjustment += 0.45;
    else if (/\b(?:and|or)\b|,/.test(phrase)) adjustment -= 0.5;
  } else if (/\b(?:caus(?:ed|ing)|result(?:ed|ing) in|due to)\b/.test(prefix + phrase) || /^ as a result\b/.test(suffix)) {
    adjustment += 0.45;
  }
  for (const [index, hit] of hits.entries()) {
    const term = plan.terms[hit.term]!;
    const before = text.slice(Math.max(0, hit.start - 60), hit.start);
    if (term.negative) {
      // A predicate in a previous list item may describe another object.
      const separated = hits.some(other => other.term < hit.term && other.start > hit.end &&
        text.slice(hit.end, other.start).includes(","));
      const prior = hits[index - 1];
      const coordinated = prior && prior.term === hit.term - 1 && /\b[a-z]+ (?:and|or|nor) $/.test(before);
      const shared = coordinated && sharedNegative.test(text.slice(prior.end, hit.start));
      const supported = support.actorMatched && !separated && (negative.test(before) || withoutGiving.test(before) || shared);
      // "Does not open the window, which opens and closes" negates a
      // different action. Do not transfer that evidence to the pair.
      if (!supported && coordinated && /\b(?:not|never|cannot|[a-z]+n['’]t)\b/.test(prefix + phrase)) adjustment -= 0.35;
      if (supported && term.particle) adjustment += hasParticle(text, hit, term.particle) ? 0.35 : -0.35;
      // "The fan stopped working" also matches "the fan did not work".
      // Connect that change of state to the whole subject in this clause.
      if (term.negative === "stopped") {
        const subject = plan.terms.slice(0, hit.term).every((t, i) => t.word === "stopped" || hits.some(h => h.term === i));
        adjustment += supported && subject ? 1.25 : -0.55;
      } else {
        adjustment += supported ? (allPresent && !conditional ? 1.25 : 0.75) : -0.55;
      }
    } else if (/(?:ed|ing)$/.test(term.word) && negative.test(before)) {
      adjustment -= 0.7;
    }
    if (term.qualified) adjustment += hit.qualified ? 0.35 : -0.7;
    if (term.into) {
      const inward = /^ into\b/.test(text.slice(hit.end, hit.end + 8));
      adjustment += inward ? (/\bfrom\b/.test(phrase) ? 1.15 : 0.75) : -0.5;
    }
    // A passive change cannot compensate for a missing or reversed move.
    if (term.passive && !conditional && passage.directionMatched) {
      // "The service was removed" and "removed the service" both describe
      // the service itself. "Removed items from the service" does not.
      const next = hits[index + 1];
      const object = next && /^ (?:the |an? |their |its )?$/.test(text.slice(hit.end, next.start));
      const prior = hits[index - 1];
      const passive = prior && !/\b(?:off|from|in|on|to|of|blocking|covering) (?:the )?$/.test(prefix)
        && /^ (?:(?:was|were|been|is|are|be|had to be) )?$/.test(text.slice(prior.end, hit.start));
      adjustment += object || passive ? 0.55 : -0.5;
    }
  }
  return Math.max(-1, Math.min(1.5, adjustment));
}

function hasParticle(text: string, hit: Hit, particle: string) {
  return text.slice(hit.end, hit.end + 10).match(/^ ([a-z]+)\b/)?.[1] === particle;
}

// "Refuse removal" in a list of services uses the noun. Keep broad
// discovery and give a real refusal in the same passage priority.
function refuseAsNounOnly(plan: SentencePlan, text: string, events: Hit[], exact: number) {
  return plan.actions.some(i => plan.terms[i]!.word === "refused" && (exact & (1 << i))
    && events.every(h => h.term !== i || /^refuse (?:removal|collection|disposal)\b/.test(text.slice(h.start, h.end + 18))));
}

// A reported missed pickup can be restated as uncollected trash. A
// hallway supports shared-location intent only with that local evidence.
// Do not label "common area" as a literal match or cross a sentence break.
function missedCollection(text: string) {
  const location = /\b(?:trash|garbage|rubbish)\b[^.;!?]{0,55}?\b(?:in|from) (?:the |a )?(?:hallways?|corridors?|lobby|stairwells?)\b/g;
  const failure = /^ (?:(?:was|were) (?:collected|picked up) (?:and|but) (?:sometimes |often )?(?:it |they )?)?(?:(?:was |were )?(?:not|never)|wasn['’]t|weren['’]t) (?:collected|picked up)\b/;
  for (const match of text.matchAll(location)) {
    const start = match.index + match[0].length;
    const event = failure.exec(text.slice(start, start + 90));
    if (event && !boundary.test(match[0]) && !hypothetical.test(text.slice(Math.max(0, match.index - 30), start))) {
      return { start: match.index, end: start + event[0].length };
    }
  }
}

function inDefinitionList(text: string, hit: Hit) {
  const left = text.slice(Math.max(0, hit.start - 320), hit.start).split(boundary).pop()!;
  const right = text.slice(hit.end, hit.end + 320).split(boundary)[0]!;
  const clause = left + text.slice(hit.start, hit.end) + right;
  return /\b(?:defined as|means|shall include|including|includes|but not limited to)\b/.test(left)
    && clause.split(",").length >= 5;
}

// A factual restriction in the vicinity of the named subject is useful
// partial evidence. Do not mark the missing adjective as a literal match.
const restriction = /\b(?:block(?:ed|ing|age)|clos(?:ed|ure|ures)|obstruct(?:ed|ion)|denied|prohibited|restricted|not permitted)\b/g;
function restrictionEvidence(plan: SentencePlan, text: string, events: Hit[], evidence: EvidenceWindow) {
  let best = 0;
  for (const hit of events) {
    const term = plan.terms[hit.term]!;
    if (term.negative || /^(?:un|in)[a-z]+(?:able|ible)$/.test(term.word) || term.weight < 3) continue;
    // A limitation is weaker than complete loss of access. Only accept
    // the explicit predicate in a sentence referring back to the work.
    if (plan.paired && term.afterAnd && events.some(h => h.start < hit.start && !plan.terms[h.term]!.afterAnd
      && plan.terms[h.term]!.weight >= Math.log(100))) {
      const tail = text.slice(hit.end, hit.end + windowLength);
      const limited = /\b(?:during (?:that|this) (?:time|period)|as a result),? (?:[a-z]+ )?access (?:to (?:[a-z]+ ){1,5})?(?:was|is) limited\b/.exec(tail);
      if (limited && tail.slice(0, limited.index).split(boundary).length === 2) {
        const end = hit.end + limited.index + limited[0].length;
        evidence.contextHit = { start: end - limited[0].length, end, term: -1 };
        best = Math.max(best, 0.7);
      }
    }
    const start = Math.max(0, hit.start - 90);
    for (const event of text.slice(start, hit.end + 180).matchAll(restriction)) {
      const pos = start + event.index;
      const end = pos + event[0].length;
      const gap = pos < hit.start ? text.slice(end, hit.start) : text.slice(hit.end, pos);
      const prior = text.slice(Math.max(0, pos - 60), pos);
      if (negative.test(prior) || hypothetical.test(prior.split(boundary).pop()!) || hypothetical.test(gap)) continue;
      // Require an explicit reference to access for a restriction in the next sentence.
      if (boundary.test(gap)) {
        if (pos > hit.end && /\baccess\b/.test(gap) && gap.split(boundary).length === 2) best = Math.max(best, 0.7);
      } else if (gap.length <= 60) {
        best = Math.max(best, gap.length <= 24 ? 1.1 : 0.55);
      }
    }
  }
  return best;
}

// Retain broad passage evidence as a fallback. Reward a compact explanation
// within one sentence or list item. At most one occurrence of each of the
// eight plan terms is active, even in a long, repetitive paragraph.
export function evidenceWindow(plan: SentencePlan, text: string, events: Hit[], fit: { exact: number; related: number; boost: number }): EvidenceWindow {
  const active: Hit[] = [];
  const directionMatched = plan.passiveDirections.every(i => events.some(h => h.term === i && h.qualified));
  const repairObject = plan.repairObject >= 0 && (fit.exact & (1 << plan.repairObject))
    ? events.find(h => h.term === plan.repairObject) : undefined;
  const passage = { directionMatched, repairObject };
  // Keep the broad coverage score even across sentences. Only a local match
  // can earn the remaining proximity, relationship and duration bonuses.
  const fallback = Math.max(0, fit.boost * 0.6 - (refuseAsNounOnly(plan, text, events, fit.exact) ? 0.7 : 0));
  const allTerms = (1 << plan.terms.length) - 1;
  let best: EvidenceWindow = { boost: fallback };
  let supportedSides = 0;
  for (const hit of events) {
    const last = active.at(-1);
    if (last && last.end > hit.start) continue;
    if (last && boundary.test(text.slice(last.end, hit.start))) active.length = 0;
    while (active.length && hit.end - active[0]!.start > windowLength) active.shift();
    const old = active.findIndex(other => other.term === hit.term);
    if (old >= 0) active.splice(old, 1);
    active.push(hit);
    if (active.length < 2) continue;
    // Two isolated words around "and" are not two facts. Each side
    // needs a local majority including a specific term and a companion.
    if (plan.paired && supportedSides !== 3) {
      const side = plan.terms[hit.term]!.afterAnd ? 1 : 0;
      const group = active.filter(item => hit.end - item.start <= 110 &&
        Number(Boolean(plan.terms[item.term]!.afterAnd)) === side);
      if (group.length > plan.paired[side]! / 2 && group.some(item => plan.terms[item.term]!.weight >= Math.log(100))) {
        supportedSides |= 1 << side;
      }
    }
    let weight = 0;
    let equivalent = 0;
    let duration = 0;
    if (plan.duration) {
      const { unit, count, prefix, subjects } = plan.duration;
      const when = active.find(item => item.term === unit);
      // Do not award a time span from a different complaint, or from
      // the number and unit alone without the thing being timed.
      if (!when || !prefix.test(text.slice(Math.max(0, when.start - 20), when.start))
        || !active.some(item => subjects.includes(item.term))) continue;
      duration = 1;
      if (count >= 0 && !active.some(item => item.term === count)) {
        equivalent = 1 << count;
        weight += plan.terms[count]!.weight;
      }
    }
    let gap = hit.end - active[0]!.start;
    for (const item of active) {
      weight += plan.terms[item.term]!.weight * (fit.exact & (1 << item.term) ? 1 : 0.5);
      gap -= item.end - item.start;
    }
    // Balance rare word evidence against coverage so a single uncommon
    // term cannot substitute for the other parts of the question.
    const fraction = (active.length + Number(equivalent !== 0)) / plan.terms.length;
    const coverage = (weight / plan.weight + fraction) / 2;
    const proximity = Math.max(0, 1 - gap / (windowLength / 2));
    const allPresent = (fit.exact | fit.related | equivalent) === allTerms;
    // An inferred failure or consequence earns partial credit for completeness.
    const completion = plan.spoilage && fit.related ? 0.2 : 0.45;
    const boost = fallback + coverage * (0.65 + proximity) + (fraction === 1 ? completion : 0)
      + duration + relationship(plan, text, active, passage, allPresent);
    if (boost > best.boost) best = { boost, hits: active.slice(), equivalent };
  }
  if (plan.missedCollection && !best.hits?.some(h => plan.terms[h.term]!.location)) {
    const span = missedCollection(text);
    if (span) {
      best.boost += 1.15;
      best.span = span;
    }
  }
  // If the two events occupy adjacent sentences, the tightest set of
  // lexical hits keeps them together. A later repetition may undo the change.
  if (directionMatched && plan.passiveDirections.some(i => !best.hits?.some(h => h.term === i))) {
    return { boost: best.boost, equivalent: best.equivalent };
  }
  // When repairs refer back to a named object, show that earlier mention
  // instead of an unrelated repetition after the refusal.
  if (repairObject && best.hits && !best.hits.some(h => h.term === repairObject.term)
    && best.hits.some(h => plan.terms[h.term]!.repairTarget && h.start > repairObject.end)) {
    best.hits.push(repairObject);
    best.hits.sort((a, b) => a.start - b.start);
  }
  // A distant match can leave almost no padding around the winning verb.
  // Keep its negation visible without mutating the lexical hits or their score.
  if (best.hits && plan.negated) {
    best.hits = best.hits.map(hit => {
      const { particle } = plan.terms[hit.term]!;
      if (!particle || !hasParticle(text, hit, particle)) return hit;
      const prefix = negative.exec(text.slice(Math.max(0, hit.start - 60), hit.start));
      return prefix ? { ...hit, start: hit.start - prefix[0].length, end: hit.end + 1 + particle.length } : hit;
    });
  }
  // Credit coverage across clauses, particularly when the question joins
  // two phrases and a specific term from each appears in this passage.
  // Raw word counts must not override actor, direction or duration evidence.
  const directional = plan.terms.some(term => term.qualifier === "in" || term.qualifier === "out");
  if (!plan.guardCoverage && !plan.actions.length && !plan.negated && !plan.duration && !directional) {
    let coverage = 0, specific = 0;
    for (const [i, term] of plan.terms.entries()) {
      if (!((fit.exact | fit.related) & (1 << i))) continue;
      if (plan.terms.slice(0, i).some(t => t.exact.includes(term.word))) continue;
      coverage++;
      if (term.weight >= Math.log(100)) {
        specific++;
      }
    }
    if (coverage > 1) best.boost += (coverage - 1) / (plan.terms.length - 1);
    if (specific > 1) best.boost += 0.4 * (specific - 1);
    if (supportedSides === 3) best.boost += 1;
    if (plan.contextPhrase && specific && coverage >= 2) {
      // Keep both the subject and the context that explains the result
      // in view. Repeating a boilerplate phrase earns no extra credit.
      for (const match of text.matchAll(plan.contextPhrase)) {
        const end = match.index + match[0].length;
        const nearby = events.filter(h => h.start >= match.index - 130 && h.end <= end + 130);
        const anchor = nearby.find(h => plan.terms[h.term]!.weight >= Math.log(100));
        const other = anchor && nearby.find(h => h.term !== anchor.term);
        if (!anchor || !other) continue;
        const span = { start: Math.min(anchor.start, other.start, match.index), end: Math.max(anchor.end, other.end, end) };
        if (span.end - span.start > windowLength) continue;
        best.boost += 0.5;
        // Include a predicate following the subject when it also fits.
        const last = nearby.at(-1)!;
        if (last.end - span.start <= 250) span.end = Math.max(span.end, last.end);
        best.span = span;
        break;
      }
    }
  }
  if (plan.ruling || plan.actor) {
    const signal = plan.ruling ? rulingEvidence(plan.ruling, text, events, fit.exact) : actorEvidence(plan.actor!, text, events);
    if (plan.ruling && signal.adjustment > 0) best.supportsRuling = true;
    best.finding = signal.finding;
    // A bag of the right words can describe the reverse action or an
    // allegation. Keep it as a fallback below direct relational evidence.
    if (plan.actor?.access && signal.adjustment <= 0) best.boost *= 0.35;
    best.boost += signal.adjustment;
    if (signal.context) best.contextHit = { ...signal.context, term: -1 };
    if (signal.span) best.span = signal.span;
  }
  if (plan.restricted) best.boost += restrictionEvidence(plan, text, events, best);
  if (!plan.definitionQuery && events.length && events.every(hit => inDefinitionList(text, hit))) {
    best.boost *= 0.2;
  }
  return best;
}
