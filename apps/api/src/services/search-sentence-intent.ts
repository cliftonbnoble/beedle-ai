import type { Hit } from "./search-sentence-evidence";

type Term = { word: string; weight: number };
type Span = { start: number; end: number };
export type Finding = "supports" | "contradicts";
type Signal = { adjustment: number; span?: Span; context?: Span; finding?: Finding };

const parties = /\b(landlord|owner|manager|tenant|renter|resident|occupant|subtenant)s?\b/g;
const role = (word: string) => /^(?:owner|landlord)$/.test(word) ? "landlord"
  : /^(?:tenant|renter|resident|occupant)$/.test(word) ? "tenant" : word;
const action = /\b(refus(?:e[ds]?|ing)|den(?:y|ied|ies|ying)|prevent(?:ed|s|ing)?|allow(?:ed|s|ing)?|giv(?:e[sn]?|ing)|gave|provid(?:e[ds]?|ing))\b/g;
const negation = /\b(?:not|never|failed to|[a-z]+n['’]t)\b/;
const conditional = /\b(?:if|would|might|could|should|may(?! \d)|unless|shall|whether|asked to|requested to)\b/;

function verb(word: string) {
  return word === "gave" ? "giv" : word.slice(0, 3);
}

// Match the requested event first. When the only finding is adverse,
// display that finding instead of the allegation it resolved.
export function preferFinding(next: Finding | undefined, current: Finding | undefined) {
  return next !== current && (next === "supports" || (!current && next === "contradicts"));
}

function strongerEvidence(signal: Signal, prior: Signal) {
  if (signal.finding === prior.finding) return signal.adjustment > prior.adjustment;
  return preferFinding(signal.finding, prior.finding);
}

// Parse the roles before checking whether the statement is established.
// "Whether A denied B access" still describes the direction A → B.
function participants(prefix: string, suffix: string) {
  const left = [...prefix.matchAll(parties)].at(-1);
  if (!left) return;
  const right = suffix.matchAll(parties).next().value;
  // In "denied access to the tenant's contractor" the contractor is
  // the recipient. The possessor alone cannot establish a direction.
  if (right && /^['’]s?(?:\s|$)/.test(suffix.slice(right.index + right[0].length))) return;
  const first = role(left[1]!);
  const second = right && role(right[1]!);
  const gap = prefix.slice(left.index + left[0].length);
  const beforeRight = right && suffix.slice(0, right.index);
  const start = left.index;
  // A finding may describe an omission as a possessive noun phrase.
  if (/^(?:['’]s|['’]) failure to $/.test(gap)) {
    return { subject: first, recipient: /^ (?:the |an? )?$/.test(beforeRight ?? "") ? second : undefined, negative: true, start };
  }
  const negative = negation.test(gap);
  if (/^ (?:(?:has|have|had) )?(?:was |were |is |are |been |being )(?:(?:not|never) )?$/.test(gap)) {
    const by = beforeRight && /^[^,;]{0,65}\bby (?:the |an? )?$/.test(beforeRight);
    return { subject: by ? second : undefined, recipient: first, negative, start };
  }
  if (/\b(?:which|and) $/.test(gap) && second && /^ (?:the |an? )?$/.test(beforeRight ?? "")) {
    // A relative clause or a second action can identify the affected
    // party without saying who acted. Only use it to detect a mismatch.
    return { subject: undefined, recipient: second, negative: false, start };
  }
  if (!/^ (?:(?:did|do|does|has|have|had|not|never|failed to|at any time|[a-z]+n['’]t|[a-z]+ly) )*$/.test(gap)) return;
  const recipient = beforeRight && (/^ (?:(?:to (?:let|allow)|to) )?(?:the |an? |his |her |their )?$/.test(beforeRight)
    || /^ (?:[a-z]+ ){1,4}to (?:the )?$/.test(beforeRight)) ? second : undefined;
  return { subject: first, recipient, negative, start };
}

export function actorRequest(query: string, terms: Term[]) {
  const verbs = [...query.matchAll(action)];
  if (verbs.length !== 1 || conditional.test(query)) return;
  const v = verbs[0]!;
  const suffix = query.slice(v.index + v[0].length);
  const actor = participants(query.slice(0, v.index), suffix);
  if (!actor?.subject || !actor.recipient || actor.subject === actor.recipient) return;
  const access = /^(?:den|ref)$/.test(verb(v[0])) && /\b(?:access|entry)\b/.test(query);
  // Open search may have removed a possessive ending. Require the party
  // to be the whole recipient, not the first word of "tenant contractor".
  if (access) {
    const right = suffix.matchAll(parties).next().value!;
    const rest = suffix.slice(right.index + right[0].length);
    if (/^ [a-z]/.test(rest) && !/^ (?:access|entry|to|for|by|from|at|on|in|until|during|when|because)\b/.test(rest)) return;
  }
  const purpose = access && /\b(?:access|entry)\b.{0,50}\b(?:to (?:make|do|carry out|perform|repair|inspect|fix)|for (?:the purpose of |making )?(?:repairs?|inspection))\b/.test(query);
  // Light verbs add no further evidence about the work itself.
  const objects = terms.flatMap(({ word }, i) => !word.match(parties) && !word.match(action)
    && !/^(?:let|from|did|was|were)$/.test(word) && !(access && /^(?:access|entry|make|making)$/.test(word)) ? [i] : []);
  return { subject: actor.subject, recipient: actor.recipient, negative: actor.negative, verb: verb(v[0]), objects, access, purpose };
}

const disputed = /\b(?:fail(?:ed|s)? to (?:establish|show|prove|demonstrate|meet)|did not (?:argue|show|establish|prove|find)|(?:no|insufficient) evidence|not (?:shown|established|proven)|lacks? merit|unsubstantiated|is rejected|was rejected)\b/;
const reported = /\b(?:request(?:ed|s)? that|testif\w*|argu(?:ed|es|ment)|alleg\w*|claim(?:ed|s)?|assert\w*|contend\w*|maintains?|stated|reports?|position|complain\w*)\b/;
const determined = /\b(?:finds? that|found that|concludes? that|determined that|evidence (?:shows|establishes|demonstrates)|based on (?:all )?the evidence)\b/;
const actionBreak = /[;!?]|[.](?=\s|$)|\b(?:but|however|whereas)\b/;

// An award can identify the actor before the sum and the recipient on
// either side of it. Never infer the recipient from the amount alone.
const accessOrder = /\b(landlord|owner|tenant|resident)s? (?:respondents? |petitioners? )?(?:is|are|was|were) (?:therefore )?liable (?:to (?:the )?(landlord|owner|tenant|resident)s? (?:petitioners? |respondents? )?)?for (?:the sum of )?\$[\d,.]+ for $/;
function orderedAccess(prefix: string, suffix: string) {
  const order = accessOrder.exec(prefix);
  if (!order) return;
  const target = /^ (?:the )?(landlord|owner|tenant|resident)s? (?:access|entry)\b/.exec(suffix);
  const recipient = target?.[1] ?? (/^ (?:access|entry)\b/.test(suffix) ? order[2] : undefined);
  if (!recipient || (order[2] && role(order[2]) !== role(recipient))) return;
  return { subject: role(order[1]!), recipient: role(recipient), start: order.index, negative: false };
}

type ActorRequest = NonNullable<ReturnType<typeof actorRequest>>;

// Reported physical obstruction is useful secondary evidence. Keep the
// attribution in the excerpt and never classify it as a judicial finding.
function reportedObstruction(request: ActorRequest, text: string, hits: Hit[]): Signal | undefined {
  if (!request.access || request.purpose || request.negative || !request.objects.length) return;
  for (const event of text.matchAll(/\bprevent(?:ing|ed|s)? (?:the )?(?:landlords?|owners?|tenants?|him|her|them)\b/g)) {
    const prefix = text.slice(Math.max(0, event.index - 220), event.index).split(/[;!?]|[.](?=\s)/).at(-1)!;
    const suffix = text.slice(event.index, event.index + 130).split(actionBreak)[0]!;
    const clause = prefix + suffix;
    if (!/\b(?:testified|stated|reported)\b/.test(prefix) || disputed.test(clause) ||
        conditional.test(clause) || negation.test(clause) || !/\b(?:lock|latch|block|obstruct|barred)\w*\b/.test(prefix)) continue;
    const start = event.index - prefix.length;
    if (!request.objects.every(i => hits.some(h => h.term === i && h.start >= start && h.end <= start + clause.length))) continue;
    const named = [...prefix.matchAll(parties)];
    const speaker = named[0];
    const blocker = named.at(-1);
    if (!speaker || !blocker || speaker === blocker || role(speaker[1]!) !== request.recipient) continue;
    const subject = role(blocker[1]!);
    if (subject !== request.subject && !(request.subject === "tenant" && subject === "subtenant")) continue;
    const target = event[0].match(parties)?.[0];
    if (target && role(target.replace(/s$/, "")) !== request.recipient) continue;
    if (!/\bfrom (?:gaining access|accessing|using|entering)\b/.test(suffix)) continue;
    const attributed = /\b(?:testified|stated|reported)\b/.exec(prefix)!;
    const actionStart = prefix.search(/\b(?:lock|latch|block|obstruct|barred)\w*\b/);
    return { adjustment: /\bcredibly testified\b/.test(prefix) ? 2 : 1,
      context: { start, end: start + attributed.index + attributed[0].length },
      span: { start: start + Math.min(actionStart, blocker.index), end: start + clause.length } };
  }
}

export function actorEvidence(request: NonNullable<ReturnType<typeof actorRequest>>, text: string, hits: Hit[]): Signal {
  let best = reportedObstruction(request, text, hits);
  for (const v of text.matchAll(action)) {
    const end = v.index + v[0].length;
    const prefix = text.slice(Math.max(0, v.index - 190), v.index).split(actionBreak).at(-1)!;
    // A date or a relative clause can intervene before the purpose.
    const suffix = text.slice(end, end + 180).split(actionBreak)[0]!.split(/\band (?:never|did|has|had|was|the)\b/)[0]!;
    const order = request.access && /^(?:denying|refusing)$/.test(v[0]) ? orderedAccess(prefix, suffix) : undefined;
    const actor = order ?? participants(prefix, suffix);
    if (!actor || (actor.subject && actor.subject === actor.recipient)) continue;
    const sameVerb = verb(v[0]) === request.verb;
    const entry = request.access && /^(?:den|ref|pre)$/.test(verb(v[0])) &&
      /^ (?:[a-z]+ ){0,5}(?:access|entry|entering|enter)\b/.test(suffix);
    if (request.access ? !entry || /^ (?:any )?(?:unauthorized|unlawful|illegal|forced) entry\b/.test(suffix) : !sameVerb) continue;
    if ((actor.subject && actor.subject !== request.subject && actor.subject !== request.recipient)
      || (actor.recipient && actor.recipient !== request.subject && actor.recipient !== request.recipient)) continue;
    const reversed = actor.subject === request.recipient || actor.recipient === request.subject;
    const objectHits = hits.filter(h => request.objects.includes(h.term) && h.start >= end && h.end <= end + suffix.length);
    const complete = request.objects.every(i => objectHits.some(h => h.term === i));
    // Retain a weak mismatch for reversed actions, even when the
    // requested place is missing. They cannot establish a finding.
    if (request.access && (!request.purpose || order) && !complete && !reversed) continue;
    if (request.access && !request.purpose && objectHits.length) {
      // An access denial concerning a unit does not establish exclusion
      // from another place mentioned later in the same sentence.
      const toObject = text.slice(end, objectHits[0]!.start);
      if (!/\b(?:access|entry|enter|entering) (?:(?:to|into|of) )?(?:(?:the|a|an) )?(?:(?:[a-z]+ ){1,2}(?:or|and) (?:the )?)?(?:(?:back|rear|front|shared|common|side|flat) )?$/.test(toObject)) continue;
    }
    const directed = actor.subject === request.subject && actor.recipient === request.recipient;
    const clause = prefix + v[0] + suffix;
    const allegation = reported.test(prefix);
    const finding = (order || determined.test(prefix)) && !allegation;
    const uncertain = conditional.test(prefix) || disputed.test(clause);
    const contradicts = reversed || actor.negative !== request.negative;
    const start = v.index - prefix.length + (allegation ? 0 : finding ? Math.max(0, actor.start - 26) : actor.start);
    const stop = Math.max(objectHits.at(-1)?.end ?? end, end + Math.min(suffix.length, 40));
    const span = { start: Math.max(start, stop - 240), end: stop };
    let signal: Signal;
    if (contradicts || uncertain) {
      if (!entry && !actor.recipient && !objectHits.length) continue;
      signal = { adjustment: contradicts ? -1.5 : -0.75 };
      if (contradicts && finding && !uncertain && complete && actor.subject && actor.recipient) {
        signal.finding = "contradicts";
        signal.span = span;
      }
    } else {
      if (!directed || (!complete && !request.purpose)) continue;
      // Access alone is a partial match if its purpose was not established.
      // Reported actions remain topical. Give findings priority and
      // never count a report as corroboration against a contrary finding.
      const adjustment = allegation ? 0 : !complete ? 2 : finding ? 5 : 3;
      signal = { adjustment, span };
      if (complete && finding) signal.finding = "supports";
    }
    if (!best || strongerEvidence(signal, best)) best = signal;
  }
  return best ?? { adjustment: 0 };
}

const reduction = /\b(?:(?:base )?rent (?:reduction|decrease)s?|(?:reduction|decrease)s? (?:in|of) (?:base )?rent)\b/;
const denial = /\b(?:denied|denial|denying|rejected|refused)\b/;
const award = /\b(?:grant(?:ed|ing)|award(?:ed|ing)|entitled to|warranted|ordering)\b/;
const negativeAward = /\b(?:not|never) (?:been )?(?:grant(?:ed|ing)|awarded|entitled to|warranted)\b/;
// Frequency modifies the issue. It can corroborate a ruling but cannot
// identify the service, even when it is the rarest word in the request.
const frequency = /^(?:persist\w*|recurr\w*|repeat\w*|chronic\w*|ongoing|continu\w*|intermittent\w*|frequent\w*|constant\w*|prolonged|unresolved)$/;
export const recurrence = /\b(?:persist\w*|recurr\w*|repeat\w*|chronic\w*|ongoing|intermittent\w*|frequent\w*|constant\w*|twice|(?:[2-9]|\d{2,}|two|three|four|five|several|multiple) (?:times|occasions|instances|incidents|episodes))\b/;
const generic = /^(?:base|rent|reduction|decrease|grant|deny|award|denied|denial|granted|awarded|rejected|refused|warranted|entitled|petition|claim|judge|case|tenant|renter|owner|landlord|decision|housing|service|services|loss|broken|defective|failure|provide|not|did|was|due|monthly|where|through|court|board)$/;

export const servicePlace = /\b(?:basement|cellar|garage|yard|backyard|garden|patio|balcony|kitchen|bathroom|bedroom|hallway|attic|unit)s?\b/i;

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
  const repeated = terms.some(term => frequency.test(term.word));
  const topics = terms.flatMap(({ word }, i) => generic.test(word) || frequency.test(word) ? [] : [i]);
  if (!topics.length) return;
  // A common fragment ("door" in "door buzzer") cannot identify
  // the issue. With equal weights, require all the issue words.
  const strongest = Math.max(...topics.map(i => terms[i]!.weight));
  const places = topics.filter(i => servicePlace.test(terms[i]!.word));
  const required = (places.length || repeated) && topics.length <= 2 ? topics : topics.filter(i => terms[i]!.weight >= strongest - 1);
  return { denied, topics, required, repeated, places };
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

type Ruling = NonNullable<ReturnType<typeof rulingRequest>>;

// A quantified award can state the parties, sum and service failure
// without using the words "rent reduction". Exclude requests and costs
// where the money is not tied to loss of a housing service.
const liability = /\b(?:landlord|owner)s? (?:respondents? )?(?:is|are|was|were) (?:therefore )?liable to (?:the )?tenants? (?:petitioners? )?for (?:the sum of )?\$[\d,.]+(?=.{0,115}?\bfor (?:the )?(?:failure to|loss of|lack of|decrease in|interference with|interruption of)\b)/;
const conclusion = /^\s*for (?:all )?the (?:above|foregoing) reasons,? no (?:rent reduction|reduction (?:of|in) (?:base )?rent) (?:is|was) warranted for this (?:claim|item)\b/;

// A split order can grant some services and deny others. Require an
// express service disposition and keep each list within its own verb.
function serviceOrder(request: Ruling, text: string, topics: Hit[]) {
  for (const sentence of text.matchAll(/[^.!?;]*\b(?:granted|denied) as to (?:the )?decreased housing services? claims? of [^.!?;]+/g)) {
    if (notRuling.test(sentence[0]) || conditional.test(sentence[0]) || /\bnot\b/.test(sentence[0])) continue;
    for (const list of sentence[0].matchAll(/\b(granted|denied) as to .+?(?=,? (?:and |but )?(?:granted|denied) as to |$)/g)) {
      const start = sentence.index + list.index;
      for (const entry of list[0].matchAll(/[^,]+?(?=,| and |$)/g)) {
        const from = start + entry.index;
        const end = from + entry[0].length;
        const near = topics.filter(h => h.start >= from && h.end <= end);
        if (!request.topics.every(i => near.some(h => h.term === i))) continue;
        const signal = rulingSignal(request, list[1] === "denied", near, { start, end }, false);
        if (signal) return signal;
      }
    }
  }
}

// Failure of proof about the service itself, as distinguished from a
// party disputing notice, access, payment, or a separate allegation.
function failedService(request: Ruling, text: string, topics: Hit[]) {
  const failure = /\b(?:judge|alj) (?:finds|found) that the tenants? (?:has |have )?failed to (?:meet|carry) (?:his|her|their|the) burden of proving (?:the existence of )?a (?:substantial decrease in housing services?|decreased housing service) due to /;
  const match = failure.exec(text);
  if (!match) return;
  const after = match.index + match[0].length;
  const end = Math.min(text.length, after + text.slice(after).split(/[.;!?]/)[0]!.length);
  const earlier = text.slice(0, match.index);
  if (/\b(?:other claim|separate claim|claim #|item #)|(?:^|\s)\d{1,2}\. /.test(earlier) ||
      notRuling.test(earlier.split(/[.;!?]/).at(-1)!)) return;
  const issue = topics.find(h => h.start >= after && h.end <= end);
  if (!issue) return;
  // Do not import a location from a separate sentence mentioning a
  // different issue. It must occur with the failure being adjudicated.
  const occurrence = topics.find(h => h.term === issue.term && h.end <= match.index);
  const sameEvent = occurrence && earlier.slice(occurrence.start).split(/[.;!?]/)[0]!;
  const near = topics.filter(h => (h.start >= after && h.end <= end) ||
    (occurrence && sameEvent && h.start >= occurrence.start && h.end <= occurrence.start + sameEvent.length));
  if (!request.topics.every(i => near.some(h => h.term === i))) return;
  const signal = rulingSignal(request, true, near, { start: match.index, end: Math.min(end, issue.end + 24) }, false);
  if (!signal) return;
  if (occurrence) signal.context = { start: occurrence.start, end: Math.min(match.index, occurrence.end + 32) };
  return signal;
}

function rulingSignal(request: Ruling, denied: boolean, near: Hit[], span: Span, recurring: boolean): Signal | undefined {
  const matched = new Set(near.map(h => h.term));
  if (!request.required.every(i => matched.has(i))) return;
  const coverage = matched.size / request.topics.length;
  const agrees = request.denied === denied;
  const adjustment = agrees ? 1 + 3 * coverage + (request.repeated && recurring ? 2 : 0) : -2 * coverage;
  return { adjustment, span, finding: agrees ? "supports" : "contradicts" };
}

// A numbered valuation may immediately follow the factual finding.
// Restrict frequency evidence to the same service in that finding.
function repeatedFinding(text: string, start: number, topics: Hit[], near: Hit[]) {
  const prior = text.slice(Math.max(0, start - 700), start);
  const valuation = /(?:\s\d{1,3}\.\s*)?(?:the )?value of this (?:decreased )?housing service\b[^!?;]{0,140}\.\s*$/.exec(prior);
  if (!valuation) return false;
  const finding = prior.slice(0, valuation.index).split(/(?:^|\s)\d{1,3}\.\s/).at(-1)!;
  if (!determined.test(finding) || disputed.test(finding)) return false;
  const end = start - valuation[0].length;
  return topics.some(h => h.start >= end - finding.length && h.end <= end
    && recurrence.test(text.slice(Math.max(end - finding.length, h.start - 32), h.end))
    && near.some(n => n.term === h.term));
}

export function rulingEvidence(request: Ruling, text: string, hits: Hit[], exact: number): Signal {
  // Related words can still contribute to topical relevance. Require
  // literal issue evidence for a ruling on the requested service.
  const topics = hits.filter(h => request.topics.includes(h.term) && (exact & (1 << h.term)));
  let best: Signal = { adjustment: 0 };
  if (!topics.length) return best;
  if (/\b(?:denied|granted) as to\b/.test(text)) best = serviceOrder(request, text, topics) ?? best;
  if (text.includes("burden of proving")) best = failedService(request, text, topics) ?? best;
  if (!reduction.test(text) && !liability.test(text)) return best;
  let start = 0;
  let previous = 0;
  let item = 0;
  for (const boundary of [...text.matchAll(split), { index: text.length, 0: "" }]) {
    const clause = text.slice(start, boundary.index);
    const signal = evaluateClause(clause, boundary.index);
    if (signal && strongerEvidence(signal, best)) best = signal;
    const next = boundary.index + boundary[0].length;
    const numbered = boundary[0] === "." && /(?:^|\s)\d{1,3}$/.test(clause);
    if (numbered || boundary[0].startsWith("(") || boundary[0] === ";") item = next;
    previous = boundary[0] === "." && !numbered ? start : next;
    start = next;
  }
  return best;

  function evaluateClause(clause: string, stop: number) {
    const remedy = reduction.exec(clause);
    const cue = remedy ?? liability.exec(clause);
    if (!cue) return;
    const end = cue.index + cue[0].length;
    if (!remedy) {
      const prior = text.slice(Math.max(0, start - 240), start);
      if (!/\bvalue of this (?:decreased )?housing service\b[^!?;]{0,140}\.\s*$/.test(prior)
        || conditional.test(clause) || notRuling.test(clause) || disputed.test(clause)) return;
    }
    const denied = remedy ? finding(clause, cue.index, end) : false;
    if (denied === undefined) return;
    const refers = remedy && /^\s*(?:therefore|accordingly|thus|consequently),? /.test(clause)
      && !reduction.test(text.slice(previous, start)) && !/\bfor (?!this claim|this item|this reason|these reasons|the period)/.test(clause.slice(end));
    const from = refers ? previous : start;
    const near = topics.filter(h => h.start >= from && h.end <= stop
      && h.end > start + cue.index - 200 && h.start < start + end + 180);
    // A missing location for "this item" needs a verified adjacent
    // heading. A mention of the subject alone cannot resolve the reference.
    if (/\bfor this item\b/.test(clause) && request.places.some(i => !near.some(h => h.term === i))) return;
    if (near.length) {
      const first = Math.min(near[0]!.start, start + cue.index);
      const last = Math.max(near.at(-1)!.end, start + end);
      const span = { start: Math.max(from, first - 24), end: Math.min(stop, last + 20) };
      const repeated = recurrence.test(text.slice(from, stop))
        || (!remedy && request.repeated && repeatedFinding(text, start, topics, near));
      return rulingSignal(request, denied, near, span, repeated);
    }

    // An explicit backward reference within one numbered claim. Never
    // join the disposition of the next item to this subject.
    if (!denied || !conclusion.test(clause) || start - item > 900) return;
    const earlier = text.slice(item, start);
    const local = topics.filter(h => h.start >= item && h.end <= start);
    if (!local.length || reduction.test(earlier) || liability.test(earlier)
      || /\b(?:other claim|separate claim|next claim|another claim)\b/.test(earlier)) return;
    const span = { start, end: Math.min(start + 85, stop) };
    const signal = rulingSignal(request, true, local, span, recurrence.test(earlier));
    if (signal) signal.context = { start: local[0]!.start, end: Math.min(start, local[0]!.end + 54) };
    return signal;
  }
}
