import type { SearchRequest } from '@beedle/shared';
import type { Env } from '../lib/types';
import type { SearchContext } from './search-types';
import { SearchIndexUnavailableError } from '../lib/http';
import { corpusPartitions, corpusPartitionIndex } from './corpus-partitions';
import { searchReadyEnvironment } from './search-readiness';
import { runSearchInternal } from './search-pipeline';
import { searchSessionPolicy } from './search-sessions';
import { buildSearchScope, requestedIndexCodeFilters } from './search-filter-policy';
import { hasAnyExactIndexCodeCoverage } from './search-scope-repository';
import { enhanceQueryWithIndexCodeContext, expandQueryForRetrieval } from './search-scoring';
import { tokenize } from './search-text';
import { corpusPartitionPolicy } from '../../scripts/lib/corpus-partition-contract.mjs';

type Input=SearchRequest&{queryType?:SearchContext['queryType']};
type Snapshot=Awaited<ReturnType<typeof runSearchInternal>>;

async function mapPartitions<T, R>(parts: readonly T[], run: (part: T) => Promise<R>) {
  const results: R[] = [];
  let next = 0;
  let stopped = false;
  const worker = async () => {
    while (!stopped && next < parts.length) {
      const index = next++;
      try {
        results[index] = await run(parts[index]!);
      } catch (error) {
        stopped = true;
        throw error;
      }
    }
  };
  await Promise.all(Array.from({length:Math.min(parts.length,corpusPartitionPolicy.fanout)},worker));
  return results;
}

// Every selected database must finish successfully. A failed partition is never
// presented as an empty result. The merge is deterministic, independent of I/O
// completion order, and explicitly versioned separately from single-DB ranking.
export function mergePartitionSearchResults(snapshots:Snapshot[]) {
  const results=snapshots.flatMap(snapshot=>snapshot.results);
  const identities=new Set<string>();
  for(const row of results){
    if(identities.has(row.documentId))throw new SearchIndexUnavailableError('Restored corpus contains overlapping document identities.');
    identities.add(row.documentId);
  }
  return results.sort((a,b)=>b.score-a.score||a.documentId.localeCompare(b.documentId)).slice(0,searchSessionPolicy.maxResults);
}

export async function runPartitionedSearch(env:Env,input:Input,kind:'search'|'debug') {
  const layout=corpusPartitions(env);
  if(!layout||!env.SEARCH_WORK_BUDGET)throw new SearchIndexUnavailableError('Restored corpus search is not configured.');
  if(env.VECTOR_LIFECYCLE_READY==='true'||env.VECTOR_FILTERS_READY==='true'||env.AI||env.VECTOR_INDEX)
    throw new SearchIndexUnavailableError('The restored corpus release requires its verified lexical-only configuration.');
  const selected=input.filters.documentIds?.length?new Set(await Promise.all(input.filters.documentIds.map(corpusPartitionIndex))):null;
  const parts=layout.partitions.filter(part=>!selected||selected.has(part.index));
  const ready = new Map<number, Env>();
  const checkReady = async (part: typeof parts[number]) => {
    const child = await searchReadyEnvironment({...env,DB:part.database,CORPUS_PARTITIONS_JSON:undefined,
      CORPUS_COORDINATOR_DB:undefined,CORPUS_LOCAL_PARTITION:part.index});
    ready.set(part.index,child);
    return child;
  };
  // The legacy soft index-code fallback is a corpus-wide decision, never a
  // separate fallback in partitions that happen not to contain that code.
  const codes = requestedIndexCodeFilters(input.filters);
  const prepared = codes.length ? await mapPartitions(parts,checkReady) : [];
  let exactCoverage = codes.length>0;
  for(const code of codes){
    let found=false;
    for(let at=0;at<prepared.length&&!found;at+=corpusPartitionPolicy.fanout){
      const checks=await Promise.all(prepared.slice(at,at+corpusPartitionPolicy.fanout).map(child=>
        hasAnyExactIndexCodeCoverage(child,{...input.filters,indexCode:undefined,indexCodes:[code]})));
      found=checks.some(Boolean);
    }
    if(!found){exactCoverage=false;break;}
  }
  const scope=buildSearchScope(input,input.corpusMode,{useSoftIndexCodeScope:codes.length>0&&!exactCoverage&&!input.filters.indexCodeOperator});
  const terms=[...new Set(tokenize(expandQueryForRetrieval(enhanceQueryWithIndexCodeContext(input.query,input.filters))).filter(term=>Array.from(term).length>=3))].slice(0,16);
  const match=terms.map(term=>'"'+term.replaceAll('"','""')+'"').join(' OR ');
  // Combine readiness and discovery on the same shard when there is no global
  // index-code decision to make. Each completed shard frees a slot immediately.
  const groups = await mapPartitions(parts, async part => {
    const child = ready.get(part.index) ?? await checkReady(part);
    // Retrieval document IDs are non-null. Build their exclusion set once
    // rather than probing for active retrieval on every matching posting.
    const text=match?`AND (d.id IN (SELECT m.document_id FROM search_body_substrings
      JOIN search_body_identity m ON m.row_id=search_body_substrings.rowid WHERE search_body_substrings MATCH ?
      AND ((m.source_kind='document' AND m.document_id NOT IN (
          SELECT document_id FROM retrieval_search_chunks WHERE active=1
        ))
        OR (m.source_kind='retrieval' AND EXISTS(SELECT 1 FROM retrieval_search_chunks a WHERE a.chunk_id=m.chunk_id AND a.active=1))))
      OR d.id IN (SELECT m.document_id FROM search_metadata_substrings JOIN search_document_identity m
        ON m.row_id=search_metadata_substrings.rowid WHERE search_metadata_substrings MATCH ?))`:'';
    const rows=(await child.DB.prepare(`SELECT d.id AS documentId,COALESCE(d.decision_date,'') AS decisionDate FROM documents d
      ${scope.where} ${text} ORDER BY COALESCE(d.decision_date,'') DESC,d.id LIMIT ?`)
      .bind(...scope.params,...(match?[match,match]:[]),searchSessionPolicy.maxResults).all<{documentId:string;decisionDate:string}>()).results;
    for (const row of rows) if (await corpusPartitionIndex(row.documentId)!==part.index)
      throw new SearchIndexUnavailableError('Restored corpus document routing is inconsistent.');
    return rows.map(row=>({...row,partition:part.index}));
  });
  const candidates=groups.flat().sort((a,b)=>b.decisionDate.localeCompare(a.decisionDate)||a.documentId.localeCompare(b.documentId))
    .slice(0,searchSessionPolicy.maxResults);
  const byPartition=new Map<number,string[]>();
  for (const {documentId,partition} of candidates) {
    const list=byPartition.get(partition)??[];
    list.push(documentId);
    byPartition.set(partition,list);
  }
  // Discovery already applied the publication predicate to each candidate.
  // The ranking pipeline rechecks it in its own filtered reads.
  const snapshots:Snapshot[] = await mapPartitions(parts.filter(part=>byPartition.has(part.index)), async part=>{
    const {budget,database}=env.SEARCH_WORK_BUDGET!.forkDatabase(part.database);
    const child={...ready.get(part.index)!,DB:database,CORPUS_EXACT_INDEX_COVERAGE:exactCoverage,SEARCH_WORK_BUDGET:budget};
    const documentIds=byPartition.get(part.index)!;
    return runSearchInternal(child,{...input,filters:{...input.filters,documentIds},cursor:undefined,offset:0,
      limit:searchSessionPolicy.candidatePageSize},input.queryType||'keyword',kind==='debug');
  });
  return {snapshots,results:mergePartitionSearchResults(snapshots)};
}
