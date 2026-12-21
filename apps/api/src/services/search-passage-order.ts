import type { ChunkRow, RankingDiagnostics } from "./search-types";

function compareText(a: string, b: string) {
  return a < b ? -1 : a > b ? 1 : 0;
}

// Ingestion assigns a fresh UUID to each chunk. Resolve ties within a decision
// by source position, including when two unrelated imports have different IDs.
// Retrieval passages can share a sentinel rank or have no physical position.
export function comparePassageOrder(a: ChunkRow, b: ChunkRow) {
  return compareText(a.documentId, b.documentId)
    || (a.orderRank ?? Number.MAX_SAFE_INTEGER) - (b.orderRank ?? Number.MAX_SAFE_INTEGER)
    || compareText(a.paragraphAnchor, b.paragraphAnchor)
    || compareText(a.citationAnchor, b.citationAnchor)
    || compareText(a.sectionLabel, b.sectionLabel)
    || compareText(a.chunkText, b.chunkText)
    || compareText(a.chunkId, b.chunkId);
}

type Candidate = { row: ChunkRow; diagnostics: RankingDiagnostics };

export function compareRankedPassages(a: Candidate, b: Candidate) {
  return b.diagnostics.rerankScore - a.diagnostics.rerankScore
    || compareText(b.row.decisionDate ?? "", a.row.decisionDate ?? "")
    || comparePassageOrder(a.row, b.row);
}
