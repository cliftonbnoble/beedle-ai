import { sentenceFit, type SentencePlan } from "./search-sentence";
import { recurrence, servicePlace } from "./search-sentence-intent";
import type { ChunkRow, SearchContext } from "./search-types";

// Only use the already retrieved rows. Document order, unlike ranking
// order, lets us check that nothing was skipped between the two passages.
const heading = /^(?:item|claim) #?\d+[:.]\s+[^.!?;]{3,100}?(?= \d+\. |$)/i;
const reference = /\bno (?:rent reduction|reduction (?:of|in) (?:base )?rent) (?:is|was) warranted for this (?:item|claim)\b/i;
const newIssue = /\b(?:(?:claim|item) #?\d+|other claim|separate claim|next claim|another claim)\b/i;
const water = /\b(?:(?:waste ?water|water) intrusion|intrusion of (?:waste ?water|water)|sewage backup|standing water)\b/i;

function direct(plan: SentencePlan, index: number, text: string) {
  return new RegExp(plan.terms[index]!.direct.source, "i").test(text);
}

function linkHeading(context: SearchContext, prior: ChunkRow, row: ChunkRow, text: string, at: RegExpExecArray) {
  const plan = context.sentence!;
  const request = plan.ruling!;
  if (prior.sectionLabel !== row.sectionLabel || prior.documentRevision !== row.documentRevision ||
      prior.retrievalRevision !== row.retrievalRevision) return;
  const before = prior.chunkText.replace(/\s+/g, " ").trim();
  const title = heading.exec(before)?.[0];
  if (!title || newIssue.test(before.slice(title.length)) || newIssue.test(text) ||
      !request.topics.every(i => direct(plan, i, title))) return;
  const rationale = text.slice(0, at.index);
  // The heading identifies the place. The reasons must repeat the issue
  // and refer back to this item, without switching to another disposition.
  // A location in the reasons takes precedence over an inherited heading.
  if (request.places.length && servicePlace.test(rationale) &&
      !request.places.every(i => direct(plan, i, rationale))) return;
  const paragraph = /^ (\d+)\. /.exec(before.slice(title.length));
  if (paragraph && !text.startsWith(String(Number(paragraph[1]) + 1) + ". ")) return;
  if (/\s\d{1,3}\. /.test(rationale) ||
      !request.topics.some(i => !request.places.includes(i) && direct(plan, i, rationale)) ||
      /\b(?:requested|seeking|if|would|whether|granted|denied|awarded|warranted)\b/i.test(rationale)) return;
  const evidence = sentenceFit(context, row)?.evidence;
  if (!evidence || evidence.finding) return;
  const instances = recurrence.exec(rationale.toLowerCase());
  const repeated = request.repeated && !!instances;
  evidence.finding = request.denied ? "supports" : "contradicts";
  evidence.boost += request.denied ? (repeated ? 6 : 4) : -2;
  evidence.heading = title;
  evidence.span = { start: at.index, end: at.index + at[0].length };
  if (repeated && instances && instances.index < at.index - 90) {
    const attribution = rationale.lastIndexOf(". ", instances.index) + 2;
    const start = attribution > 1 && instances.index - attribution <= 45 ? attribution : instances.index;
    evidence.contextHit = { start, end: Math.min(at.index, instances.index + 23), term: -1 };
  }
}

// A quantified water intrusion award can be related to a flood request.
// Require both a location and corroboration in the record. A lower level
// need not be a basement, and a single incident does not prove recurrence.
// This is partial credit only, with the original literal match labels.
function relatedWaterAward(context: SearchContext, rows: ChunkRow[], place: number, flood: boolean) {
  const plan = context.sentence!;
  const basement = /^basements?$/.test(plan.terms[place]!.word);
  const mentionsPlace = (s: string) => direct(plan, place, s);
  for (const row of rows) {
    if (!/conclusions? of law/i.test(row.sectionLabel)) continue;
    const text = row.chunkText.replace(/\s+/g, " ").trim();
    const relief = /\bwarranting a reduction (?:of|in) (?:base )?rent\. (?:the value of this housing service [^.?!;]{0,135}|therefore, the landlords? (?:is|are) liable to the tenants? for )\$[\d,.]+/i.exec(text);
    if (!relief) continue;
    const clause = text.slice(0, relief.index).split(/[.;!?]/).at(-1)!;
    const literal = flood ? /\bflood(?:s|ed|ing)?\b/i.exec(clause) : null;
    const event = literal ?? water.exec(clause);
    if (!event || /\b(?:may|might|could|not|if|alleged|testified|requested)\b/i.test(clause)) continue;
    if (!mentionsPlace(clause) && !(basement && /\blower level\b/i.test(clause)) &&
        (!literal || servicePlace.test(clause))) continue;
    // An award for a flood can omit the place. In that case retain it
    // only as related evidence if the record describes water there.
    const condition = literal ? /\b(?:flood(?:s|ing|ed)?|(?:flowing|standing|rising|river of) water)\b/i : water;
    const corroborated = rows.some(other => other !== row && other.documentRevision === row.documentRevision &&
      other.retrievalRevision === row.retrievalRevision && condition.test(other.chunkText) &&
      other.chunkText.split(/[.;!?]/).some(part => condition.test(part) && mentionsPlace(part) &&
        !/\b(?:no|not|never|denied|if|might|could)\b/i.test(part)));
    if (!corroborated) continue;
    const evidence = sentenceFit(context, row)?.evidence;
    if (!evidence || evidence.finding === "contradicts" || (evidence.finding && mentionsPlace(clause))) continue;
    // If the service itself already scored, give credit only for the
    // corroborating location. Keep the original finding and term labels.
    evidence.boost += literal || evidence.finding ? 1.5 : 2.5;
    const start = relief.index - clause.length + event.index;
    evidence.contextHit = { start, end: Math.min(relief.index, start + 60), term: -1 };
    evidence.span = { start: relief.index, end: relief.index + relief[0].length };
  }
}

export function linkRulingEvidence(context: SearchContext, candidates: { row: ChunkRow }[]) {
  const plan = context.sentence!;
  const request = plan.ruling!;
  const issue = request.topics.filter(i => !request.places.includes(i)).map(i => plan.terms[i]!.word).join(" ");
  const flood = /^flood(?:s|ing|ed)?$/.test(issue);
  const waterRequest = !request.denied && request.places.length === 1 &&
    (flood || /^(?:waste ?)?water intrusion$/.test(issue));
  const documents = new Map<string, ChunkRow[]>();
  for (const { row } of candidates) {
    const rows = documents.get(row.documentId) ?? [];
    rows.push(row);
    documents.set(row.documentId, rows);
  }
  for (const rows of documents.values()) {
    if (rows.length < 2) continue;
    if (waterRequest) relatedWaterAward(context, rows, request.places[0]!, flood);
    for (const row of rows) {
      if (!row.orderRank || row.orderRank >= 999999 || !/conclusions? of law/i.test(row.sectionLabel) ||
          !reference.test(row.chunkText)) continue;
      const text = row.chunkText.replace(/\s+/g, " ").trim();
      const at = reference.exec(text);
      const prior = rows.find(candidate => candidate.orderRank === row.orderRank! - 1);
      if (at && prior) linkHeading(context, prior, row, text, at);
    }
  }
}
