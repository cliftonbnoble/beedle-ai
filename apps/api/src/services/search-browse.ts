import { browseSearchResponseSchema, searchRequestSchema, type BrowseSearchResponse, type SearchRequest } from "@beedle/shared";
import { RequestConflictError, RequestValidationError, SearchIndexUnavailableError } from "../lib/http";
import type { Env } from "../lib/types";
import { corpusPartitions, corpusPartitionIndex } from "./corpus-partitions";
import { searchPublicationSql, trustLabelSql } from "./publication-policy";
import { buildSearchScope, requestedIndexCodeFilters } from "./search-filter-policy";
import { searchReadyEnvironment } from "./search-readiness";
import { hasAnyExactIndexCodeCoverage } from "./search-scope-repository";
import { createSearchSession, readSearchSession, searchCorpusRevision, searchSnapshotPage } from "./search-sessions";
import { enhanceQueryWithIndexCodeContext, expandQueryForRetrieval } from "./search-query-plan";
import { requiredSearchPhrases, STOPWORD_TOKENS, tokenize } from "./search-text";
import { searchBudgetEnvironment } from "./search-work-budget";

type Match = BrowseSearchResponse["results"][number];
type BrowseIdentity = Pick<Match, "documentId">;
type BrowseCandidate = Pick<Match, "documentId" | "decisionDate">;
type BrowseSession = Awaited<ReturnType<typeof createSearchSession>>;

async function serveBrowsePage(
  env: Env,
  layout: NonNullable<ReturnType<typeof corpusPartitions>>,
  input: SearchRequest,
  snapshot: { results: BrowseIdentity[] },
  position: number,
  revision: number,
  row?: BrowseSession,
  cursorExpiresAt?: number
): Promise<BrowseSearchResponse> {
  const ids = snapshot.results.slice(position, position + input.limit).map(match => match.documentId);
  const grouped = new Map<number, string[]>();
  for (const id of ids) {
    const shard = await corpusPartitionIndex(id);
    const group = grouped.get(shard);
    if (group) group.push(id);
    else grouped.set(shard, [id]);
  }

  const metadata = new Map<string, Match>();
  const groups = [...grouped];
  for (let start = 0; start < groups.length; start += 4) {
    const batch = await Promise.all(groups.slice(start, start + 4).map(async ([shard, group]) => {
      const { results } = await layout.partitions[shard]!.database.prepare(`SELECT d.id AS documentId, d.title, d.citation,
          d.valid_decision_date AS decisionDate,
          CASE ${trustLabelSql()} WHEN 1 THEN 'trusted' ELSE 'provisional' END AS corpusTier
        FROM documents d WHERE d.id IN (SELECT value FROM json_each(?)) AND ${searchPublicationSql(input)}`)
        .bind(JSON.stringify(group)).all<Match>();
      return results;
    }));
    for (const match of batch.flat()) metadata.set(match.documentId, match);
  }

  const results = ids.map(id => {
    const match = metadata.get(id);
    if (!match) throw new RequestConflictError("These browse results changed. Start Browse all matches again.");
    return match;
  });

  // Check the revision again after reading page metadata before issuing the next cursor.
  const page = await searchSnapshotPage(env, input, snapshot, position, revision, row, cursorExpiresAt);
  return browseSearchResponseSchema.parse({ ...page, results });
}

export async function browseSearch(original: Env, body: unknown): Promise<BrowseSearchResponse> {
  const input = searchRequestSchema.parse(body);
  if (input.offset !== 0 || input.limit > 25) {
    throw new RequestValidationError("Use a browse cursor and request at most 25 decisions per page.");
  }
  const env = searchBudgetEnvironment(original);
  const layout = corpusPartitions(env);
  if (!layout) throw new SearchIndexUnavailableError("Browse all matches requires the restored corpus.");
  if (input.cursor) {
    const { row, snapshot, position, cursorExpiresAt } = await readSearchSession(env, input, "browse");
    return serveBrowsePage(env, layout, input, snapshot, position, row.corpus_revision, row, cursorExpiresAt);
  }

  const rawTerms = tokenize(input.query).filter(term => Array.from(term).length >= 3 && !STOPWORD_TOKENS.has(term));
  const expandedTerms = tokenize(expandQueryForRetrieval(enhanceQueryWithIndexCodeContext(input.query, input.filters)))
    .filter(term => Array.from(term).length >= 3 && !STOPWORD_TOKENS.has(term));
  const terms = [...new Set([...rawTerms, ...expandedTerms])].slice(0, 16);
  const required = requiredSearchPhrases(input.query);
  const bodyIndex = required ? "search_chunks_fts" : "search_body_substrings";
  if (!terms.length && !required) throw new RequestValidationError("Enter a search term of at least three characters.");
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
  const results: BrowseCandidate[] = [];
  const ids = new Set<string>();
  // Discovery runs only for the first browse page. Bounded shard concurrency
  // keeps these queries separate from the ordinary ranked-search request path.
  for (let start = 0; start < parts.length; start += 2) {
    const batch = await Promise.all(parts.slice(start, start + 2).map(async part => {
      await searchReadyEnvironment({ ...env, DB: part.database });
      const { results } = await part.database.prepare(`SELECT d.id AS documentId, d.valid_decision_date AS decisionDate
       FROM documents d ${scope.where}
       AND (d.id IN (SELECT m.document_id FROM ${bodyIndex}
         JOIN search_body_identity m ON m.row_id=${bodyIndex}.rowid
         WHERE ${bodyIndex} MATCH ?
         AND ((m.source_kind='document' AND NOT EXISTS(SELECT 1 FROM retrieval_search_chunks a WHERE a.document_id=m.document_id AND a.active=1))
           OR (m.source_kind='retrieval' AND EXISTS(SELECT 1 FROM retrieval_search_chunks a WHERE a.chunk_id=m.chunk_id AND a.active=1))))
         ${required?.citation ? 'OR d.citation = ? COLLATE NOCASE' : required ? '' : `OR d.id IN (SELECT m.document_id FROM search_metadata_substrings
           JOIN search_document_identity m ON m.row_id=search_metadata_substrings.rowid WHERE search_metadata_substrings MATCH ?)`})`)
        .bind(...scope.params, ...(required ? [required.fts] : [match, match]),
          ...(required?.citation ? [required.citation] : [])).all<BrowseCandidate>();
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
  // Keep only ordered identities in the session. Titles and citations are read
  // for the current page so even a corpus-sized browse fits the existing row cap.
  const snapshot = { results: results.map(({ documentId }) => ({ documentId })) };
  const row = results.length > input.limit ? await createSearchSession(env, input, "browse", snapshot, revision) : undefined;
  return serveBrowsePage(env, layout, input, snapshot, 0, revision, row);
}
