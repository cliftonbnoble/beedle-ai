// Always one aggregate row per sampled partition, regardless of the number of
// word forms. The compact FTS docsize table supports SQLite's Count opcode.
export const tokenFrequenciesSql = `
  SELECT json_group_object(term, doc)
  FROM search_chunks_fts_vocab WHERE term IN (SELECT value FROM json_each(?))`;
export const sentenceVocabularySql = `
  SELECT (SELECT count(*) FROM search_chunks_fts_docsize) AS passages,
         (${tokenFrequenciesSql}) AS frequencies`;

export type VocabularyRow = { passages: number; frequencies: string };

export function vocabularyForms(seeds: { forms: string[]; derived?: string[] }[]) {
  return JSON.stringify([...new Set(seeds.flatMap(seed => [...seed.forms, ...(seed.derived ?? [])]))]);
}

// A successful lookup distinguishes an absent term (zero) from a word we
// never looked up (undefined). Only the original tokens feed the two-word
// fallback, even when the sample also includes alternate endings.
export function localWordCounts(words: string[], json?: string) {
  if (!json) return;
  try {
    const entries: unknown = JSON.parse(json);
    if (!entries || typeof entries !== "object" || Array.isArray(entries)) return;
    const counts = new Map<string, number>();
    for (const word of words) {
      const count: unknown = Object.hasOwn(entries, word) ? Reflect.get(entries, word) : 0;
      if (typeof count !== "number" || !Number.isSafeInteger(count) || count < 0) return;
      counts.set(word, count);
    }
    return counts;
  } catch {
    return;
  }
}

// A partial sample would bias the scores. Use equal weights on every partition
// if even one optional vocabulary lookup fails.
export function combineVocabulary(rows: (VocabularyRow | null)[]) {
  const counts = new Map<string, number>();
  let passages = 0;
  for (const row of rows) {
    if (!row || !Number.isSafeInteger(row.passages)) return;
    passages += row.passages;
    try {
      for (const [term, count] of Object.entries<number>(JSON.parse(row.frequencies))) {
        counts.set(term, (counts.get(term) ?? 0) + count);
      }
    } catch {
      return;
    }
  }
  return passages ? { passages, counts } : undefined;
}
