import { browseSearchResponseSchema, searchRequestSchema, type BrowseSearchResponse } from "@beedle/shared";
import { RequestValidationError, SearchIndexUnavailableError } from "../lib/http";
import type { Env } from "../lib/types";
import { corpusPartitions, corpusPartitionIndex } from "./corpus-partitions";
import { trustLabelSql } from "./publication-policy";
import { buildSearchScope, requestedIndexCodeFilters } from "./search-filter-policy";
import { searchReadyEnvironment } from "./search-readiness";
import { hasAnyExactIndexCodeCoverage } from "./search-scope-repository";
import { createSearchSession, readSearchSession, searchCorpusRevision, searchSnapshotPage } from "./search-sessions";
import { enhanceQueryWithIndexCodeContext, expandQueryForRetrieval } from "./search-query-plan";
import { tokenize } from "./search-text";
import { searchBudgetEnvironment } from "./search-work-budget";

type Match = BrowseSearchResponse["results"][number];

export async function browseSearch(original: Env, body: unknown): Promise<BrowseSearchResponse> {
  const input = searchRequestSchema.parse(body);
  if (input.offset !== 0 || input.limit > 25) {
    throw new RequestValidationError("Use a browse cursor and request at most 25 decisions per page.");
  }
  const env = searchBudgetEnvironment(original);
  const layout = corpusPartitions(env);
  if (!layout) throw new SearchIndexUnavailableError("Browse all matches requires the restored corpus.");
  if (input.cursor) {
    const { row, snapshot, position } = await readSearchSession(env, input, "browse");
    return browseSearchResponseSchema.parse(await searchSnapshotPage(env, input, snapshot, position, row.corpus_revision, row));
  }

  const terms = [...new Set(tokenize(expandQueryForRetrieval(enhanceQueryWithIndexCodeContext(input.query, input.filters)))
    .filter(term => Array.from(term).length >= 3))].slice(0, 16);
  if (!terms.length) throw new RequestValidationError("Enter a search term of at least three characters.");
  const match = terms.map(term => '"' + term.replaceAll('"', '""') + '"').join(" OR ");
  const revision = await searchCorpusRevision(env);
  const requestedIds = input.filters.documentIds ?? (input.filters.documentId ? [input.filters.documentId] : null);
  const selected = requestedIds && new Set(await Promise.all(requestedIds.map(corpusPartitionIndex)));
  const parts = layout.partitions.filter(part => !selected || selected.has(part.index));
  const codes = requestedIndexCodeFilters(input.filters);
  let exactCoverage = codes.length > 0;
  for (const code of codes) {
    let found = false;
    for (const part of parts) {
      if (await hasAnyExactIndexCodeCoverage({ ...env, DB: part.database }, { ...input.filters, indexCode: undefined, indexCodes: [code] })) {
        found = true;
        break;
      }
    }
    if (!found) {
      exactCoverage = false;
      break;
    }
  }
  const scope = buildSearchScope(input, input.corpusMode, {
    useSoftIndexCodeScope: codes.length > 0 && !exactCoverage && !input.filters.indexCodeOperator
  });
  const results: Match[] = [];
  const ids = new Set<string>();
  // Discovery runs only for the first browse page. Bounded shard concurrency
  // keeps these queries separate from the ordinary ranked-search request path.
  for (let start = 0; start < parts.length; start += 2) {
    const batch = await Promise.all(parts.slice(start, start + 2).map(async part => {
      await searchReadyEnvironment({ ...env, DB: part.database });
      const { results } = await part.database.prepare(`SELECT d.id AS documentId, d.title, d.citation,
         d.valid_decision_date AS decisionDate,
         CASE WHEN ${trustLabelSql()} = 1 THEN 'trusted' ELSE 'provisional' END AS corpusTier
       FROM documents d ${scope.where}
       AND (d.id IN (SELECT m.document_id FROM search_body_substrings
         JOIN search_body_identity m ON m.row_id=search_body_substrings.rowid WHERE search_body_substrings MATCH ?
         AND ((m.source_kind='document' AND NOT EXISTS(SELECT 1 FROM retrieval_search_chunks a WHERE a.document_id=m.document_id AND a.active=1))
           OR (m.source_kind='retrieval' AND EXISTS(SELECT 1 FROM retrieval_search_chunks a WHERE a.chunk_id=m.chunk_id AND a.active=1))))
         OR d.id IN (SELECT m.document_id FROM search_metadata_substrings
           JOIN search_document_identity m ON m.row_id=search_metadata_substrings.rowid WHERE search_metadata_substrings MATCH ?))`)
        .bind(...scope.params, match, match).all<Match>();
      if (results.length > part.publishedDocuments) throw new SearchIndexUnavailableError("Browse corpus totals disagree.");
      for (const row of results) {
        if (await corpusPartitionIndex(row.documentId) !== part.index) {
          throw new SearchIndexUnavailableError("Restored corpus document routing is inconsistent.");
        }
      }
      return results;
    }));
    for (const row of batch.flat()) {
      if (ids.has(row.documentId)) throw new SearchIndexUnavailableError("Browse corpus contains overlapping document identities.");
      ids.add(row.documentId);
      results.push(row);
    }
  }

  results.sort((a, b) => (b.decisionDate ?? "").localeCompare(a.decisionDate ?? "") ||
    (a.documentId < b.documentId ? -1 : a.documentId > b.documentId ? 1 : 0));
  const snapshot = { results };
  const row = results.length > input.limit ? await createSearchSession(env, input, "browse", snapshot, revision) : undefined;
  return browseSearchResponseSchema.parse(await searchSnapshotPage(env, input, snapshot, 0, revision, row));
}
