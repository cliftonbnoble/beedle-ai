// Always one aggregate row per sampled partition, regardless of the number of
// word forms. The compact FTS docsize table supports SQLite's Count opcode.
export const sentenceVocabularySql = `
  SELECT (SELECT count(*) FROM search_chunks_fts_docsize) AS passages,
         json_group_object(term, doc) AS frequencies
  FROM search_chunks_fts_vocab WHERE term IN (SELECT value FROM json_each(?))`;

export type VocabularyRow = { passages: number; frequencies: string };

export function vocabularyForms(seeds: { forms: string[] }[]) {
  return JSON.stringify([...new Set(seeds.flatMap(seed => seed.forms))]);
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
