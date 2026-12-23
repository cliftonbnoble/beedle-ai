import type { SentencePlan } from './search-sentence';
import type { ChunkRow } from './search-types';
import { comparePassageOrder } from './search-passage-order';

const months = ['december', 'january', 'february'];
const failures = ['not working', 'not work', 'stopped working', 'would not turn on'];
const failureTokens = failures.map(phrase => phrase.split(' '));
const distance = 10;

// This is an additional discovery path, never a rewrite of ordinary winter,
// quoted, water-heater or month-specific searches.
export function winterHeatingQuery({ terms }: SentencePlan) {
  if (!terms.some(t => t.word === 'heater') || !terms.some(t => t.word === 'winter') ||
      !terms.some(t => t.negative && /^(?:work|working|worked|works)$/.test(t.word)) ||
      !terms.every(t => /^(?:heater|winter|work|working|worked|works|stopped)$/.test(t.word))) return;
  const near = failures.flatMap(failure => months.map(month =>
    'NEAR("heater" "' + failure + '" "' + month + '", ' + distance + ')'));
  return '(chunk_text : (' + near.join(' OR ') + ') NOT chunk_text : ("water heater" OR "water heaters" OR "pool heater" OR "pool heaters"))';
}

// Only apply this to the winter heater query. Use the cited passage before
// display truncation, so changing snippet length cannot change pagination.
// Treat the timing as evidence about the failure, not the decision date.
const season = /\b(?:winters?|december|january|february)\b/i;
const failure = /\b(?:heaters?|furnaces?|heating system|heat source|boiler|heat) (?:in the (?:living room|bedroom|unit) )?(?:would not turn on|(?:was |were |is |are |did |does |had )?not (?:work(?:ing)?|restored)|stopped working|failed to work)\b/gi;
const otherEquipment = /\b(?:water|pool|spa)[ -](?:heaters?|heating|heat source)\b|\b(?:pool|spa) water\b/i;
const roomHeatLoss = /\b(?:loss of|lack of|without|no) (?:room |space |central )?heat\b/i;

export function winterHeatingAdjustment(text: string) {
  // A boiler can also supply hot water. Require explicit loss of room
  // heat for that equipment. Keep ambiguous passages at their base score.
  for (const sentence of text.split(/(?<=[.!?])\s+|\n{2,}/)) {
    if (!season.test(sentence) || otherEquipment.test(sentence)) continue;
    for (const match of sentence.replace(/\s+/g, ' ').matchAll(failure)) {
      const context = match.input.slice(Math.max(0, match.index - 120), match.index + match[0].length + 120);
      if (/^boiler/i.test(match[0]) && !roomHeatLoss.test(context)) continue;
      if (season.test(context)) return 0.35;
    }
  }
  return 0;
}

type Candidate = {
  documentId: string;
  decisionDate: string;
  partition: number;
  lane?: number | null;
  topicalRank?: number | null;
  winterChunk?: string | null;
};

// Keep literal hits ahead of seasonal matches. Retain the normal excerpt
// for documents which already made the shortlist without the expansion.
export function selectWinterCandidates<T extends Candidate>(
  ordinary: T[], seasonal: T[], limit: number, perShard: number
) {
  const original = new Set(ordinary.slice(0, limit).map(r => r.documentId));
  const seasonalEvidence = new Map<string, Set<string>>();
  for (const hit of seasonal) {
    if (!hit.winterChunk || original.has(hit.documentId)) continue;
    const ids = seasonalEvidence.get(hit.documentId) ?? new Set<string>();
    ids.add(hit.winterChunk);
    seasonalEvidence.set(hit.documentId, ids);
  }
  seasonal.sort((a,b) => (a.topicalRank ?? Infinity) - (b.topicalRank ?? Infinity)
    || b.decisionDate.localeCompare(a.decisionDate) || a.documentId.localeCompare(b.documentId));
  const selected = new Map<string,T>();
  const counts = new Map<number,number>();
  // A new seasonal hit can displace a strong ordinary candidate at the
  // cutoff. Allow one extra evaluation, keeping the shard and final
  // result caps intact. Never extend a shortlist filled by strict hits.
  const strict = ordinary.filter(r => r.lane === 0);
  const evaluationLimit = seasonalEvidence.size > 0 && strict.length < limit ? limit + 1 : limit;
  for (const hit of [...strict, ...seasonal, ...ordinary]) {
    const count = counts.get(hit.partition) ?? 0;
    if (selected.has(hit.documentId) || count >= perShard) continue;
    selected.set(hit.documentId, hit);
    counts.set(hit.partition, count + 1);
    if (selected.size === evaluationLimit) break;
  }
  return { candidates: [...selected.values()], seasonalEvidence };
}

// Locate the actual FTS match in display coordinates. NEAR counts tokens
// between the end of the first phrase and the start of the last one.
export function winterHeatingSpan(text: string) {
  const tokens = Array.from(text.matchAll(/[\p{L}\p{N}]+/gu));
  const words = tokens.map(t => t[0].toLowerCase());
  let best: { start: number; end: number } | undefined;
  for (let i = 0; i < words.length; i++) {
    const phrase = failureTokens.find(parts => parts.every((word, j) => words[i+j] === word));
    if (!phrase) continue;
    const lo = Math.max(0, i-distance-1), hi = Math.min(words.length, i+distance+phrase.length+1);
    for (let h = lo; h < hi; h++) {
      if (words[h] !== 'heater') continue;
      for (let m = lo; m < hi; m++) {
        if (!months.includes(words[m]!)) continue;
        const first = Math.min(i, h, m), last = Math.max(i, h, m);
        if (last - first - (first === i ? phrase.length : 1) > distance) continue;
        const start = tokens[first]!.index!;
        const endWord = tokens[last === i ? i+phrase.length-1 : last]!;
        const end = endWord.index! + endWord[0].length;
        if (!best || end-start < best.end-best.start) best = { start, end };
      }
    }
  }
  return best;
}

// The indexed citation identifies the whole chunk. Supply a narrower reader
// fragment only when its paragraph boundaries agree with the stored range.
export function heatingParagraph(row: ChunkRow, span: { start: number; end: number }) {
  const start = /^(.+)-p(\d+)$/.exec(row.paragraphAnchor);
  const end = /^(.+)-p(\d+)$/.exec(row.paragraphAnchorEnd ?? '');
  if (!start || !end || start[1] !== end[1] || start[2] === end[2]) return;
  const first = Number(start[2]), last = Number(end[2]);
  const paragraphs = row.chunkText.split(/\n{2,}/).map(p => p.replace(/\s+/g, ' ').trim().normalize('NFC')).filter(Boolean);
  if (!Number.isSafeInteger(first) || !Number.isSafeInteger(last) || last-first+1 !== paragraphs.length) return;
  let offset = 0;
  for (const [index, text] of paragraphs.entries()) {
    if (span.start >= offset && span.end <= offset + text.length) {
      return index ? start[1] + '-p' + (first + index) : undefined;
    }
    offset += text.length + 1;
  }
}

export function winterHeatingPassage(
  winner: ChunkRow, matches: ReadonlySet<string>, rows: ReadonlyMap<string, ChunkRow>
) {
  let best: { row: ChunkRow; span: { start: number; end: number } } | undefined;
  for (const id of matches) {
    const row = rows.get(id);
    if (!row || row.documentId !== winner.documentId || row.documentRevision !== winner.documentRevision ||
        row.retrievalRevision !== winner.retrievalRevision || !row.paragraphAnchor || !row.citationAnchor) continue;
    const span = winterHeatingSpan(row.chunkText.replace(/\s+/g, ' ').trim().normalize('NFC'));
    if (!span) continue;
    if (row.chunkId === winner.chunkId) return { row, span };
    if (!best || comparePassageOrder(row, best.row) < 0) best = { row, span };
  }
  return best;
}
