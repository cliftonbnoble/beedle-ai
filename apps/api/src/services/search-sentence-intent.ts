import type { Hit } from "./search-sentence-evidence";

type Term = { word: string; weight: number };
type Signal = { adjustment: number; span?: { start: number; end: number } };

const parties = /\b(landlord|owner|manager|tenant|renter|resident|occupant|subtenant)s?\b/g;
const role = (word: string) => /^(?:owner|landlord)$/.test(word) ? "landlord"
  : /^(?:tenant|renter|resident|occupant)$/.test(word) ? "tenant" : word;
const action = /\b(refus(?:e[ds]?|ing)|den(?:y|ied|ies|ying)|prevent(?:ed|s|ing)?|allow(?:ed|s|ing)?|giv(?:e[sn]?|ing)|gave|provid(?:e[ds]?|ing))\b/g;
const negation = /\b(?:not|never|failed to|[a-z]+n['’]t)\b/;
const conditional = /\b(?:if|would|might|could|should|may(?! \d)|unless|shall|whether|asked to|requested to)\b/;

function verb(word: string) {
  return word === "gave" ? "giv" : word.slice(0, 3);
}

function actorBefore(prefix: string) {
  const subject = [...prefix.matchAll(parties)].at(-1);
  if (!subject) return;
  const gap = prefix.slice(subject.index + subject[0].length);
  if (!/^ (?:(?:did|do|does|has|have|had|not|never|failed to|[a-z]+n['’]t|[a-z]+ly) )*$/.test(gap)) return;
  return { subject: role(subject[1]!), negative: negation.test(gap), start: subject.index };
}

function recipientAfter(suffix: string) {
  const party = suffix.match(parties)?.[0];
  if (!party) return;
  const gap = suffix.slice(0, suffix.indexOf(party));
  if (/^ (?:(?:to (?:let|allow)|to) )?(?:the |an? |his |her |their )?$/.test(gap)
    || /^ (?:[a-z]+ ){1,4}to (?:the )?$/.test(gap)) return role(party.replace(/s$/, ""));
}

// Only infer a directed request when both parties and a single action
// are explicit. The rest of the sentence can still match topically.
export function actorRequest(query: string, terms: Term[]) {
  const verbs = [...query.matchAll(action)];
  if (verbs.length !== 1 || conditional.test(query)) return;
  const v = verbs[0]!;
  const actor = actorBefore(query.slice(0, v.index));
  const recipient = recipientAfter(query.slice(v.index + v[0].length));
  if (!actor || !recipient || actor.subject === recipient) return;
  const objects = terms.flatMap(({ word }, i) => !word.match(parties) && !word.match(action)
    && !/^(?:let|from|did)$/.test(word) ? [i] : []);
  return { subject: actor.subject, recipient, negative: actor.negative, verb: verb(v[0]), objects };
}

export function actorEvidence(request: NonNullable<ReturnType<typeof actorRequest>>, text: string, hits: Hit[]): Signal {
  let adjustment = 0;
  let span;
  for (const v of text.matchAll(action)) {
    if (verb(v[0]) !== request.verb) continue;
    const end = v.index + v[0].length;
    const prefix = text.slice(Math.max(0, v.index - 110), v.index).split(/[;.!?]|\b(?:but|however)\b/).at(-1)!;
    const suffix = text.slice(end, end + 120).split(/[;.!?]|, |\b(?:but|however|whereas|and (?:never|did|has|had|was|the))\b/)[0]!;
    if (conditional.test(prefix)) continue;
    const actor = actorBefore(prefix);
    if (!actor) continue;
    const recipient = recipientAfter(suffix);
    if (recipient === actor.subject || (actor.subject !== request.subject && actor.subject !== request.recipient)
      || (recipient && recipient !== request.subject && recipient !== request.recipient)) continue;
    const objects = hits.filter(h => request.objects.includes(h.term) && h.start >= end && h.end <= end + suffix.length);
    const object = objects.at(-1);
    const complete = request.objects.every(i => objects.some(h => h.term === i));
    if (!object && !recipient && !/^ (?:permission|access)\b/.test(suffix)) continue;
    const agrees = actor.subject === request.subject && actor.negative === request.negative;
    const score = !agrees ? -1.5 : !complete ? 0 : recipient ? 2 : 0.6;
    if (score > adjustment || (!span && score < 0)) {
      adjustment = score;
      span = { start: v.index - prefix.length + actor.start, end: object?.end ?? end };
    }
  }
  return { adjustment, span: adjustment > 0 ? span : undefined };
}

const reduction = /\b(?:(?:base )?rent (?:reduction|decrease)s?|(?:reduction|decrease)s? (?:in|of) (?:base )?rent)\b/;
const denial = /\b(?:denied|denial|denying|rejected|refused)\b/;
const award = /\b(?:grant(?:ed|ing)|award(?:ed|ing)|entitled to|warranted|ordering)\b/;
const negativeAward = /\b(?:not|never) (?:been )?(?:grant(?:ed|ing)|awarded|entitled to|warranted)\b/;
const generic = /^(?:base|rent|reduction|decrease|grant|deny|award|denied|denial|granted|awarded|rejected|refused|warranted|entitled|petition|claim|judge|case|tenant|renter|owner|landlord|decision|housing|service|services|loss|broken|defective|failure|provide|not|did|was|due|monthly|where|through|court|board)$/;

// Only interpret an explicit request for a disposition on a named issue.
// "Denied access", an appeal, and a comparison of both outcomes stay broad.
export function rulingRequest(query: string, terms: Term[]) {
  const remedy = reduction.exec(query);
  if (!remedy || /\b(?:appeals?|not denied|not rejected|reversed|remanded|and|versus|or)\b/.test(query)) return;
  // A refusal of permission or a service describes the underlying
  // dispute. Only infer the requested result if it modifies the remedy.
  const before = query.slice(0, remedy.index);
  const after = query.slice(remedy.index + remedy[0].length);
  const dispositionBefore = /\b(?:denied|denying|rejected|refused|granted|granting|awarded|awarding|entitled to|denial of) (?:the |an? )?(?:monthly )?$/;
  const dispositionAfter = /^ (?:(?:was|is|were|are|not|never|been) )*(?:granted|denied|rejected|refused|awarded|warranted)\b/;
  const noReduction = /\bno (?:monthly )?$/.test(before);
  if (!noReduction && !dispositionBefore.test(before) && !dispositionAfter.test(after)
    && !/\b(?:was|is) (?:not )?(?:granted|denied|awarded|warranted)$/.test(after)) return;
  const negative = negativeAward.test(query) || noReduction;
  const denied = denial.test(query) || negative;
  const granted = award.test(query) && !negative;
  if (denied === granted || /\b(?:denied|refused) (?:the )?(?:tenant|landlord|owner|access|entry|permission)\b/.test(query)) return;
  const topics = terms.flatMap(({ word }, i) => generic.test(word) ? [] : [i]);
  if (!topics.length) return;
  // A common fragment ("door" in "door buzzer") cannot identify
  // the issue. With equal weights, require all the issue words.
  const strongest = Math.max(...topics.map(i => terms[i]!.weight));
  const required = topics.filter(i => terms[i]!.weight >= strongest - 1);
  return { denied, topics, required };
}

// Divide mixed orders before looking for a remedy. Preserve dollar amounts
// and numbered sections. Never carry an outcome past a contrast or item.
const split = /[;!?]|[.](?=\s|$)|\(\d+\)|\b(?:but|however|whereas|except)\b|\band (?=(?:[a-z]+ ){0,10}(?:denied|granted|awarded|rejected)\b)/g;
const disposition = /\b(?:granted|awarded|warranted|denied|rejected)\b/;
const notRuling = /\b(?:argu(?:es?|ed)|contends?|contended|alleges?|alleged|testified|seek(?:s|ing)?|requested that|requests? that|appeals?|reversed|remanded|vacated)\b/;

function finding(clause: string, start: number, end: number) {
  const before = clause.slice(0, start);
  const after = clause.slice(end);
  if (conditional.test(clause) || notRuling.test(clause) || /\b(?:not|never) (?:denied|rejected)\b/.test(clause)) return;
  // A cut-off date limits a prior award. It does not deny the claim.
  if (/\b(?:after|beyond|as of|from (?:that|this) date|thereafter)\b/.test(after.slice(0, 70))
    || /\b(?:no|not) (?:separate|additional|further|ongoing)\b/.test(before)) return;
  const noRelief = /\bno (?:monthly )?$/.test(before) || /\b(?:not entitled to|does not (?:justify|warrant)|did not (?:justify|warrant)) (?:a )?(?:monthly )?$/.test(before);
  const preceding = /\b(?:granted|granting|awarded|awarding|ordering|entitled to|denied|denying|rejected)\b[^,;]{0,84}$/.exec(before);
  const following = disposition.exec(after);
  // A party's denial of notice and an adjudicator denying relief are
  // different events. Prefer a predicate attached to the remedy itself.
  if (noRelief) {
    if (!/\bno (?:monthly )?$/.test(before) || /^ (?:is |was )?(?:warranted|granted|awarded)\b/.test(after)) return true;
    return;
  }
  if (following && following.index < 110 && /(?:^| )(?:is |was |were |are |been |hereby |therefore |accordingly |not |never )+$/.test(after.slice(0, following.index))) {
    return denial.test(following[0]) || negativeAward.test(after.slice(0, following.index + following[0].length));
  }
  if (/\b(?:constitutes?|constituted|was|is) (?:a )?(?:substantial )?decrease in housing services,? warranting (?:a )?$/.test(before)) return false;
  if (preceding && !/\b(?:landlord|manager|owner|tenant)s? (?:(?:has|had|respondent|representative|[a-z]+ly) )*$/.test(before.slice(0, preceding.index))
    && !/\b(?:notice|access|entry|permission|repairs?|appeal|other)\b/.test(preceding[0])) {
    return denial.test(preceding[0]) || negativeAward.test(before);
  }
  if (/\b(?:is|are|was|were) liable\b[^;]{0,135}\bfor $/.test(before) && /\$\d/.test(before)) return false;
}

export function rulingEvidence(request: NonNullable<ReturnType<typeof rulingRequest>>, text: string, hits: Hit[], exact: number): Signal {
  // Related words still contribute to topical relevance, never to proof
  // of an outcome for a particular issue.
  const topics = hits.filter(h => request.topics.includes(h.term) && (exact & (1 << h.term)));
  if (!topics.length || !reduction.test(text)) return { adjustment: 0 };
  let signal: Signal = { adjustment: 0 };
  let start = 0;
  let previous = 0;
  for (const boundary of [...text.matchAll(split), { index: text.length, 0: "" }]) {
    const clause = text.slice(start, boundary.index);
    const remedy = reduction.exec(clause);
    if (remedy) {
      const end = remedy.index + remedy[0].length;
      const denied = finding(clause, remedy.index, end);
      if (denied !== undefined) {
        // Only an explicit conclusion can refer to the previous sentence.
        // Do not carry the subject from a previous claim or numbered item.
        const refers = /^\s*(?:therefore|accordingly|thus|consequently),? /.test(clause)
          && !reduction.test(text.slice(previous, start)) && !/\bfor (?!this claim|this reason|these reasons|the period)/.test(clause.slice(end));
        const from = refers ? previous : start;
        const near = topics.filter(h => h.start >= from && h.end <= boundary.index
          && h.end > start + remedy.index - 200 && h.start < start + end + 180);
        if (request.required.every(i => near.some(h => h.term === i))) {
          const coverage = new Set(near.map(h => h.term)).size / request.topics.length;
          const matches = request.denied === denied;
          const adjustment = matches ? 1 + 3 * coverage : -2 * coverage;
          if (!signal.adjustment || adjustment > signal.adjustment) {
            const first = Math.min(near[0]!.start, start + remedy.index);
            const last = Math.max(near.at(-1)!.end, start + end);
            signal = { adjustment, span: { start: Math.max(from, first - 24), end: Math.min(boundary.index, last + 20) } };
          }
        }
      }
    }
    previous = boundary[0] === "." ? start : boundary.index + boundary[0].length;
    start = boundary.index + boundary[0].length;
  }
  return signal;
}
