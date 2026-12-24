// Passage presentation only. A judge may be looking for the very case in
// which the remembered request was rejected. Keep that decision reachable.
import type { SearchResponse } from "@beedle/shared";
import { cachedNormalizedChunkText, isConclusionsLikeSectionLabel } from "./search-query-analysis";
import { matchesRentChange, rentChange } from "./search-rent-change";
import { servicePlace } from "./search-sentence-intent";
import { sentenceFit } from "./search-sentence";
import { normalize } from "./search-text";
import type { ChunkRow, SearchContext } from "./search-types";

type Notice = SearchResponse["results"][number]["judicialEvidence"];
type Span = { start: number; end: number };
type Selection = { row: ChunkRow; span?: Span; notice?: Notice };

const report = /\b(?:testif(?:y|ied|ies|ying)|testimony|argued|alleged|contended|asserted|claimed that|stated that)\b/;
const demand = /\b(?:requests|requested|seeks|seeking|demands|demanded|asks? for|is owed)\b/;
const conditional = /\b(?:if|unless|whether|might|would|could|may(?! \d)|should|appeal(?:s|ed)?|vacated|revers(?:al|ed)|remanded|prior decision|previous order)\b/;
const refused = /\b(?:denied|dismissed|rejected|not (?:granted|awarded|certified|deferred|entitled|warranted)|null and void)\b/;
const allowed = /\b(?:granted|awarded|ordered to (?:pay|refund|reimburse)|certified|upheld|deferred)\b/;
const disposition = /\b(?:is|are|was|were|hereby|therefore) (?:hereby |therefore |accordingly |expressly )?(?:not (?:granted|awarded|certified|warranted|entitled)|denied|granted|awarded|dismissed|rejected|upheld|certified|null and void|invalid|unlawful|ordered to (?:pay|refund|reimburse))\b|\bconstitutes? a null and void\b|\bfailed to (?:meet (?:\w+ )?burden of (?:proving|establishing)|establish|prove)\b|\bno (?:\w+ ){1,5}is warranted\b/;
const negative = /\b(?:failed to|no|not|denied|dismissed|rejected|invalid|unlawful|null and void)\b/;
const party = /\b(landlord|tenant)s?['’]s? (?:application|request|petition)\b/;
const procedural = /^(?:granted|grant|award|awarded|ordered|denied|dismissed|rejected|certified|upheld|entitled|void|invalid|unlawful|pay|paid|judge|court|board|claim|claims|decision|petition|application|request|rent|tenant|landlord|owner|renter|monthly|because|despite|after|before|even|though|while|when|which|under|only|from|through|therefore|week|month|year|day|did|not|was|were)s?$/;
const boundary = /(?:[^.!?;]|\.(?!\s|$))+/g;
const determination = /\b(?:judge|hearing officer|board) (?:finds|concludes|determines) that /;
const multiple = /\b(?:and|but|while|except|however)\b.*\b(?:granted|denied|awarded|certified|dismissed)\b/;
const limited = /\b(?:in part|as of|only through|until)\b/;
const uncertain = /\b(?:prior|original|earlier|previous|vacated|reversed|remanded|appeal|would|might|unless|if)\b/;
const earlierRuling = /["“”]|\b(?:on appeal|previously|prior order|prior case|was vacated|was reversed|is vacated|is reversed)\b/;
const conditionalResult = /\b(?:requests? that|requested that|argues|contends|alleges|asserts|claiming that)\b/;

// Compare complete values so that $500 does not match $1,500, and the
// effective date is not inferred from a different increase in the same case.
function specificDetails(text: string) {
  return new Set(Array.from(text.matchAll(/\b(?:january|february|march|april|may|june|july|august|september|october|november|december|\d+(?:,\d{3})*(?:\.\d+)?)\b/g),
    ([value]) => value.replace(/,/g, "").replace(/\.0+$/, "")));
}

// Coverage alone must not override a remembered ruling or attributed statement.
export function asksForJudicialEvidence(query: string) {
  const text = normalize(query);
  return report.test(text) || refused.test(text) || allowed.test(text)
    || /\b(?:ruled|ordered|liable|dismissal|denial|vacated|remanded|reversed|appeal)\b/.test(text);
}

// These are checks on the displayed passage, never new retrieval terms.
// Keep "lawful base rent" separate from "the increase is lawful".
const liability = /\b(landlord|owner|tenant|renter)s? (?:(?:is|are|was|were) (?:(?:therefore|accordingly|hereby) )?)?liable to (?:each |the |a )?(landlord|owner|tenant|renter)s?\b(?!['’])/;
// Allow an affirmative finding at the start of a sentence. An embedded
// "that" in a claim, hypothetical or negative finding stays ambiguous.
const findingLead = /^(?:it is (?:therefore )?determined|(?:the )?(?:evidence (?:established|establishes)|(?:judge|hearing officer|board) (?:finds|concludes|determines))) that (?:the )?$/;
const subjectWords = /\b(?:increase|notice|charge|fee|surcharge|lease|agreement)\b/g;
const validity = /\b(?:lawful|valid)(?: and (?:lawful|valid))?[?.]?$/;
const adverse = /\b(?:is|was) (?:(?:therefore|accordingly) )?(?:null and void|unlawful|invalid)\b/;
const landlordRole = /^(?:owner|landlord)$/;
const ambiguous = /\b(?:not|never|unless|might|would|could|should|if|possibly|prior|former|previous|earlier|appeal|reversed|vacated|alleging|alleges|argues|contends|reported|says|said|claims|denies|disputes)\b/;

function checkDirectionOrValidity(context: SearchContext, row: ChunkRow, query: string): Selection | undefined {
  const roles = liability.exec(query);
  const subjects = validity.test(query) ? query.match(subjectWords) : null;
  const subject = subjects?.length === 1 ? subjects[0] : undefined;
  if (!context.sentence || (!roles && !subject) || (roles && subject)) return;
  if (report.test(query) || ambiguous.test(query) || /\bwhether\b/.test(query) || demand.test(query)) return;
  if (!(isConclusionsLikeSectionLabel(row.sectionLabel) || /^orders?\b/i.test(row.sectionLabel))) return;
  const text = cachedNormalizedChunkText(row, context);
  const details = specificDetails(query);
  const topics = context.sentence.terms.filter(t => !procedural.test(t.word) && t.word !== subject
    && !/^(?:liable|valid|lawful|each)$/.test(t.word) && !specificDetails(t.word).size);
  // With multiple rulings in one passage, avoid assigning the first one
  // to the entire dispute. Preserve the existing excerpt instead.
  const clauses = Array.from(text.matchAll(boundary)).filter(([s]) => {
    if (!(roles ? liability : adverse).test(s)) return false;
    const values = specificDetails(s);
    return Array.from(details).every(d => values.has(d));
  });
  if (clauses.length !== 1) return;
  const match = clauses[0]!;
  const sentence = match[0];
  if (report.test(sentence) || demand.test(sentence) || conditionalResult.test(sentence) ||
      earlierRuling.test(sentence) || ambiguous.test(sentence) || /\b(?:but|except|however|sought|allegation|disputed)\b/.test(sentence)) return;
  const cue = roles ? liability.exec(sentence) : adverse.exec(sentence);
  if (!cue) return;
  const lead = sentence.slice(0, cue.index);
  if (/\b(?:whether|that|may(?! \d)|or|and|either)\b/.test(lead) &&
      !(roles && findingLead.test(lead.trimStart()))) return;
  // A service fee and a parking fee can have opposite dispositions.
  // Require independent subject evidence, apart from dates and amounts.
  if (topics.length && !topics.some(t => {
    t.direct.lastIndex = 0;
    return t.direct.test(sentence);
  })) return;
  const start = match.index + cue.index;
  const span = { start, end: start + cue[0].length };
  if (roles) {
    if (!/ (?:is|are|was|were) /.test(cue[0]) ||
        landlordRole.test(roles[1]!) === landlordRole.test(roles[2]!) ||
        landlordRole.test(cue[1]!) === landlordRole.test(cue[2]!) ||
        /\bliable\b/.test(sentence.slice(cue.index + cue[0].length))) return;
    if (landlordRole.test(roles[1]!) !== landlordRole.test(cue[1]!)) return { row, span, notice: "direction" };
    return;
  }
  // A different charge in the same paragraph cannot prove a contradiction.
  const change = rentChange(query);
  if (change && !matchesRentChange(lead, change.key)) return;
  const named = lead.match(subjectWords);
  if (named?.length === 1 && named[0] === subject) return { row, span, notice: "contrary" };
}

function outcomeQuestion(query: string) {
  if (report.test(query) || /\b(?:said|told|reported|allegation|appeal|vacated|reversed|remanded|not denied|not rejected|(?:requested|sought) by)\b/.test(query)) return;
  if (/\bdenied (?:access|entry|permission|receiving|knowing|that)\b/.test(query)) return;
  const deny = refused.test(query);
  const grant = allowed.test(query.replace(/\bnot (?:granted|awarded|certified|deferred)\b/g, ""));
  if (!deny && !grant) return;
  const recipient = /\b(tenant|landlord)s? (?:was |were )?(?:granted|awarded)\b(?! (?:the )?(?:other |a )?(?:tenant|landlord))/.exec(query)?.[1];
  return { deny, grant, recipient, certification: /\bcertified\b/.test(query),
    details: specificDetails(query) };
}

// Explicitly split orders get a single, contiguous source excerpt. Do not
// assign a single outcome to the entire petition or infer the winning party.
const splitOrder = /\b(?:granted|denied) as to\b[^.!?;]{1,110}\b(?:and|but) (?:is )?(?:granted|denied) as to\b[^.!?;]{1,95}/;

// A reported or hypothetical result can occur even in conclusions of law.
// Only a topical disposition in the same sentence can replace a request.
export function judicialPassage(context: SearchContext, original: ChunkRow, candidates: { row: ChunkRow }[]): Selection | undefined {
  const plan = context.sentence;
  if (!plan || context.requiredPhrases || original.fileType !== "decision_docx") return;
  if (plan.actor) return sentenceFit(context, original)?.evidence?.finding === "contradicts"
    ? { row: original, notice: "direction" } : undefined;
  const query = normalize(context.query);
  const intent = outcomeQuestion(query);
  if (!intent) return checkDirectionOrValidity(context, original, query);
  const fit = sentenceFit(context, original)!;
  const finding = fit.evidence?.finding;
  if (finding) return finding === "contradicts" ? { row: original, notice: "contrary" } : undefined;
  // Keep specialized location, timing and frequency evidence intact.
  if (plan.ruling) return { row: original, notice: "unconfirmed" };

  const topics = plan.terms.filter(t => !procedural.test(t.word));
  const places = topics.filter(t => servicePlace.test(t.word));
  const mentions = (text: string) => topics.filter(t => {
    t.direct.lastIndex = 0;
    return t.direct.test(text);
  });
  const change = rentChange(query);
  const source = cachedNormalizedChunkText(original, context);
  const originalTerms = new Set(mentions(source));
  let best: (Selection & { overlap: number }) | undefined;
  for (const { row } of candidates) {
    if (row.documentId !== original.documentId || row.documentRevision !== original.documentRevision ||
        row.retrievalRevision !== original.retrievalRevision ||
        !(isConclusionsLikeSectionLabel(row.sectionLabel) || /^orders?\b/i.test(row.sectionLabel))) continue;
    const text = cachedNormalizedChunkText(row, context);
    if (!disposition.test(text)) continue;
    for (const match of text.matchAll(boundary)) {
      const statement = match[0];
      const judge = determination.exec(statement);
      const offset = judge?.index ?? 0;
      const sentence = statement.slice(offset);
      if (report.test(statement) || conditionalResult.test(statement) || earlierRuling.test(statement)) continue;
      const cue = disposition.exec(sentence);
      // A rule quoted after a concrete finding does not invalidate it, but
      // "if a petition is granted" must never supply an actual grant.
      if (!cue || conditional.test(sentence.slice(0, cue.index))) continue;
      if (cue[0].includes("certified") && !intent.certification) continue;
      const rest = sentence.slice(cue.index + cue[0].length);
      if (uncertain.test(rest) || /^ (?:access|entry|permission|by the (?:tenant|landlord))\b/.test(rest)) continue;
      const split = splitOrder.exec(sentence);
      const mixed = split && /\bgranted\b/.test(split[0]) && /\bdenied\b/.test(split[0]);
      // A single disposition cannot explain both parts of a split request.
      if (intent.grant && intent.deny && !mixed) continue;
      const span = mixed ? split : cue;
      const start = match.index + offset + span.index;
      const nearby = sentence.slice(Math.max(0, span.index - 145), span.index + span[0].length + 145);
      if (intent.details.size) {
        const details = specificDetails(nearby);
        if (Array.from(intent.details).some(value => !details.has(value))) continue;
      }
      if (change && !matchesRentChange(nearby, change.key)) continue;
      const terms = mentions(nearby);
      const subject = party.exec(sentence.slice(0, cue.index));
      const checkParty = subject && intent.recipient && subject[1] !== intent.recipient &&
        /\b(?:granted|awarded)\b/.test(cue[0]) && !negative.test(cue[0]) && cue.index - subject.index < 180;
      if (!mixed && !checkParty && (multiple.test(rest) || limited.test(sentence))) continue;
      if (places.some(t => !terms.includes(t))) continue;
      const same = row.chunkId === original.chunkId;
      const shared = terms.filter(t => originalTerms.has(t));
      // A word like "outage" alone is no reason to substitute a different
      // service. Require topical overlap even for a formally styled order.
      if (!shared.length) continue;
      if (!checkParty && terms.length < 2 && (!same || topics.length > 1)) continue;
      if (!same && !checkParty && terms.length < originalTerms.size / 2) continue;
      const overlap = terms.length + shared.length + Number(same);
      if (best && best.overlap >= overlap) continue;
      // Failure of proof can concern a defense. Do not convert it into a
      // grant or denial of relief, even when the parties are named.
      let notice: Notice;
      if (mixed) notice = "mixed";
      else if (checkParty) notice = "party";
      else if (cue[0].startsWith("failed")) notice = "proof";
      else if (negative.test(cue[0]) !== intent.deny) notice = "contrary";
      const from = checkParty
        ? match.index + offset + subject.index : start;
      best = { row, span: { start: from, end: start + span[0].length }, notice, overlap };
    }
  }
  if (best) return best;
  const notice = disposition.test(source) ? "unconfirmed"
    : report.test(source) ? "reported" : demand.test(source) ? "request" : "unconfirmed";
  return { row: original, notice };
}
