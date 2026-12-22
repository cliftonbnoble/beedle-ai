import type { SentencePlan } from "./search-sentence";

export type Hit = { start: number; end: number; term: number; qualified?: boolean };
export type EvidenceHints = {
  negative?: true | "stopped";
  passive?: boolean;
  subject?: string;
  counterpart?: RegExp;
  into?: boolean;
  location?: boolean;
  amount?: { word: string; prefix: RegExp };
};
export type EvidenceWindow = { boost: number; hits?: Hit[]; equivalent?: number };

// Leave room for context on both sides of a match in the 270 character preview.
const windowLength = 220;
// Do not treat a decimal or a numbered legal reference as a sentence break.
const boundary = /[;!?]|[.](?=\s|$)|(?:^|\s)(?:\(\d+\)|\d+\)|\([a-z]\))|\b(?:but|however|whereas)\b/;
const negative = /\b(?:not|never|no|without|failed to|failure to|stopped|unable to|[a-z]+n['’]t)(?: (?:yet|been|ever|any|a|the|longer|prior|proper|giving|him|her|written|able|to|fully|consistently|properly|always|working|consistent supply of)){0,4} $/;
const withoutGiving = /\bwithout (?:giving|providing) (?:the |an? )?\w+ (?:prior |written )?$/;
const hypothetical = /\b(?:if|would(?! not)|could(?! not)|might|shall|propos(?:e[ds]?|ing)|plans? to|threaten(?:ed|s)? to|either|or by|under (?:certain|some) circumstances)\b/;

// A second party can be the one refusing an offer or changing a lock.
// Test the subject before crediting other qualifiers on that action.
function actionSupport(plan: SentencePlan, text: string, hits: Hit[], phrase: string) {
  let adjustment = 0;
  let actorMatched = true;
  for (const term of plan.actions) {
    const index = hits.findIndex(hit => hit.term === term);
    const { subject, counterpart } = plan.terms[term]!;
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
    } else if (action) {
      // Do not reward the actor alone when the question also specifies
      // what the actor failed to do.
      if (!sameActor) adjustment -= 0.75;
      else if (!plan.negated || /\b(?:without|not|no|never|failed to)\b/.test(phrase)) adjustment += 1;
    }
  }
  return { actorMatched, adjustment };
}

// Limit negation to the immediate action. A rejected claim is still relevant.
function relationship(plan: SentencePlan, text: string, hits: Hit[], allPresent: boolean) {
  const first = hits[0]!;
  const last = hits[hits.length - 1]!;
  const phrase = text.slice(first.start, last.end);
  const support = actionSupport(plan, text, hits, phrase);
  if (!support) return -1;
  const prefix = text.slice(Math.max(0, first.start - 55), first.start).split(boundary).pop()!;
  const suffix = text.slice(last.end, last.end + 45);
  const conditional = hypothetical.test(prefix + phrase);
  let adjustment = support.adjustment - (conditional ? 1 : 0);
  // A bare section title following an unrelated paragraph is weak evidence.
  if (!prefix.trim() && !suffix.trim() && first.start > 0) adjustment -= 0.5;
  if (phrase.includes(",")) adjustment -= 0.25;
  if (plan.location) {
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
      const supported = support.actorMatched && !separated && (negative.test(before) || withoutGiving.test(before));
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
    if (term.passive && !conditional) {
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

// Retain broad passage evidence as a fallback. Reward a compact explanation
// within one sentence or list item. At most one occurrence of each of the
// eight plan terms is active, even in a long, repetitive paragraph.
export function evidenceWindow(plan: SentencePlan, text: string, events: Hit[], fit: { exact: number; related: number; boost: number }): EvidenceWindow {
  const active: Hit[] = [];
  // Keep the broad coverage score even across sentences. Only a local match
  // can earn the remaining proximity, relationship and duration bonuses.
  const fallback = fit.boost * 0.6;
  const allTerms = (1 << plan.terms.length) - 1;
  let best: EvidenceWindow = { boost: fallback };
  for (const hit of events) {
    const last = active.at(-1);
    if (last && last.end > hit.start) continue;
    if (last && boundary.test(text.slice(last.end, hit.start))) active.length = 0;
    while (active.length && hit.end - active[0]!.start > windowLength) active.shift();
    const old = active.findIndex(other => other.term === hit.term);
    if (old >= 0) active.splice(old, 1);
    active.push(hit);
    if (active.length < 2) continue;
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
    const boost = fallback + coverage * (0.65 + proximity) + (fraction === 1 ? 0.45 : 0)
      + duration + relationship(plan, text, active, allPresent);
    if (boost > best.boost) best = { boost, hits: active.slice(), equivalent };
  }
  return best;
}
