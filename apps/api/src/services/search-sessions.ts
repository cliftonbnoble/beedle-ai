import { VECTOR_PIPELINE_VERSION, CHUNKER_VERSION, RETRIEVAL_CHUNKER_VERSION } from "./vector-profile";
import type { Env, DatabaseEnv } from '../lib/types';
import type { SearchRequest } from '@beedle/shared';
import { RequestConflictError, RequestValidationError, SearchIndexUnavailableError } from '../lib/http';
import { assertCorpusPartitionRevisions } from './corpus-partitions';
import {corpusPartitionPolicy} from '../../scripts/lib/corpus-partition-contract.mjs';
export const searchRankingVersion='search-ranking-m08-v1';
export const rankingVersionFor=(env:Env)=>env.CORPUS_PARTITIONS_JSON?corpusPartitionPolicy.rankingVersion:searchRankingVersion;
export const searchSessionPolicy={scope:'public-published-corpus-v1',ttlMs:600_000,maxBytes:524_288,maxExpandedBytes:8*1024*1024,totalBytes:16*1024*1024,totalSessions:256,maxResults:200,cleanupBatch:32,candidatePageSize:20} as const;
// Older Workers reject this scope as expired if the deployment is rolled back.
const compressedScope = 'public-published-corpus-gzip-v1';
const browseScope = 'public-browse-corpus-v1';
const compressedBrowseScope = 'public-browse-corpus-gzip-v1';
const browseIndexScope = 'public-browse-index-v2';
const compressedBrowseIndexScope = 'public-browse-index-gzip-v2';
const browseScopes = [browseScope, compressedBrowseScope, browseIndexScope, compressedBrowseIndexScope];
const browseCapacity = { sessions: 16, bytes: 2 * 1024 * 1024 };
type SessionKind = 'search' | 'debug' | 'browse';
type Row={id:string;secret:string;request_hash:string;scope:string;ranking_version:string;corpus_revision:number;payload_json:string;expires_at:number};
type Snapshot={results:Array<{documentId:string;corpusTier?:string;[key:string]:unknown}>;[key:string]:unknown};
type Input=SearchRequest&{queryType?:string};
const encode=new TextEncoder();
const decode = new TextDecoder('utf-8', { fatal: true, ignoreBOM: false });
const snapshotTooLarge = () => new SearchIndexUnavailableError('Search result snapshot is too large. Narrow the query and try again.');

async function boundedStreamBytes(stream: ReadableStream<Uint8Array>, limit: number) {
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > limit) {
        await reader.cancel().catch(() => {});
        throw snapshotTooLarge();
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  const output = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    output.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return output;
}

async function serializeSnapshot(payload: Omit<Snapshot, 'query' | 'filters'>, kind: SessionKind) {
  const json = JSON.stringify(payload);
  const raw = encode.encode(json);
  if (raw.byteLength <= searchSessionPolicy.maxBytes) {
    return { json, bytes: raw.byteLength, scope: kind === 'browse' ? browseIndexScope : searchSessionPolicy.scope };
  }
  if (raw.byteLength > searchSessionPolicy.maxExpandedBytes) throw snapshotTooLarge();

  // The existing D1 column requires valid JSON. A quoted Base64 string adds
  // two quote bytes and four bytes per three compressed bytes.
  const gzipLimit = Math.floor((searchSessionPolicy.maxBytes - 2) / 4) * 3;
  const compressed = await boundedStreamBytes(
    new Blob([raw]).stream().pipeThrough(new CompressionStream('gzip')), gzipLimit
  );
  const binary: string[] = [];
  for (let offset = 0; offset < compressed.length; offset += 8192) {
    binary.push(String.fromCharCode(...compressed.subarray(offset, offset + 8192)));
  }
  const stored = JSON.stringify(btoa(binary.join('')));
  return { json: stored, bytes: stored.length, scope: kind === 'browse' ? compressedBrowseIndexScope : compressedScope };
}

async function parseSnapshot(row: Row): Promise<Snapshot> {
  if (row.scope === searchSessionPolicy.scope || row.scope === browseScope || row.scope === browseIndexScope) return JSON.parse(row.payload_json) as Snapshot;
  try {
    const encoded: unknown = JSON.parse(row.payload_json);
    if (typeof encoded !== 'string') throw new Error('Invalid compressed snapshot');
    const compressed = Uint8Array.from(atob(encoded), character => character.charCodeAt(0));
    const raw = await boundedStreamBytes(new Blob([compressed]).stream().pipeThrough(new DecompressionStream('gzip')),
      searchSessionPolicy.maxExpandedBytes);
    const snapshot = JSON.parse(decode.decode(raw)) as Snapshot;
    if (!Array.isArray(snapshot?.results)) throw new Error('Invalid compressed snapshot');
    return snapshot;
  } catch {
    throw new RequestConflictError('This search could not be restored. Run the search again.');
  }
}

function randomKey(){return [...crypto.getRandomValues(new Uint8Array(32))].map(n=>n.toString(16).padStart(2,'0')).join('');}
async function hmac(secret:string,value:string){const key=await crypto.subtle.importKey('raw',encode.encode(secret),{name:'HMAC',hash:'SHA-256'},false,['sign']);return [...new Uint8Array(await crypto.subtle.sign('HMAC',key,encode.encode(value)))].map(n=>n.toString(16).padStart(2,'0')).join('');}
function canonical(value:unknown):string {
  if(Array.isArray(value))return '['+value.map(canonical).join(',')+']';
  if(value&&typeof value==='object')return '{'+Object.entries(value).filter(([,v])=>v!==undefined).sort(([a],[b])=>a<b?-1:a>b?1:0).map(([k,v])=>JSON.stringify(k)+':'+canonical(v)).join(',')+'}';
  return JSON.stringify(value);
}
function requestIdentity(input:Input,kind:SessionKind,env:Env) {
  return canonical({kind,query:input.query,filters:input.filters,corpusMode:input.corpusMode,snippetMaxLength:input.snippetMaxLength,queryType:input.queryType||'keyword',scope:searchSessionPolicy.scope,rankingVersion:rankingVersionFor(env),partitionManifest:env.CORPUS_PARTITIONS_JSON,retrievalProfile:{model:env.AI_EMBEDDING_MODEL,dimensions:env.AI_EMBEDDING_DIMENSIONS,namespace:env.VECTOR_NAMESPACE,semanticAvailable:Boolean(env.AI&&env.VECTOR_INDEX),lifecycleReady:env.VECTOR_LIFECYCLE_READY,filtersReady:env.VECTOR_FILTERS_READY,pipeline:VECTOR_PIPELINE_VERSION,chunker:CHUNKER_VERSION,retrievalChunker:RETRIEVAL_CHUNKER_VERSION},sourceProxy:env.SOURCE_PROXY_BASE_URL,environment:env.APP_ENV});
}
export async function searchCorpusRevision(env:DatabaseEnv & Pick<Env,'CORPUS_PARTITIONS_JSON'|'CORPUS_COORDINATOR_DB'>) {
  const partitioned=await assertCorpusPartitionRevisions(env);if(partitioned!==null)return partitioned;
  const value=await env.DB.prepare('SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1').first<number>('revision');
  if(!Number.isSafeInteger(value))throw new SearchIndexUnavailableError('Search corpus revision is unavailable');return value!;
}
export async function expireSearchSessions(env:Env,now=Date.now()) {
  await env.DB.prepare('DELETE FROM search_sessions WHERE id IN (SELECT id FROM search_sessions WHERE expires_at<=? ORDER BY expires_at,id LIMIT 32)').bind(now).run();
}
async function cursor(row:Row,position:number) {
  const signature=await hmac(row.secret,`${row.id}|${position}|${row.request_hash}|${row.corpus_revision}|${row.ranking_version}|${row.scope}`);
  return `s1.${row.id}.${position}.${signature}`;
}
function expired():never{throw new RequestConflictError('This search has expired or the corpus changed. Run the search again.');}
export async function createSearchSession(env:Env,input:Input,kind:SessionKind,snapshot:Snapshot,revision:number) {
  await expireSearchSessions(env);
  // Store public evidence and numeric diagnostics, without the raw query or filters.
  const {query:_query,filters:_filters,...payload}=snapshot;
  const { json, bytes, scope } = await serializeSnapshot(payload, kind);
  env.SEARCH_WORK_BUDGET?.assertAvailable();
  const now=Date.now();const secret=randomKey();const id=crypto.randomUUID();
  const row:Row={id,secret,request_hash:await hmac(secret,requestIdentity(input,kind,env)),scope,ranking_version:rankingVersionFor(env),corpus_revision:revision,payload_json:json,expires_at:now+searchSessionPolicy.ttlMs};
  // Browse snapshots share the existing housekeeping but can reserve only a small
  // fraction of the coordinator's storage and session capacity.
  const browseLimit=kind==='browse'?` AND EXISTS(SELECT 1 FROM (
    SELECT COUNT(*) AS sessions, COALESCE(SUM(payload_bytes),0) AS bytes
    FROM search_sessions WHERE scope IN (?,?,?,?)
  ) WHERE sessions < ? AND bytes+? <= ?)`:'';
  const capacityBindings=kind==='browse'?[...browseScopes,browseCapacity.sessions,bytes,browseCapacity.bytes]:[];
  const inserted=await env.DB.prepare(`INSERT INTO search_sessions(id,secret,request_hash,scope,ranking_version,corpus_revision,payload_json,payload_bytes,created_at,expires_at)
   SELECT ?,?,?,?,?,?,?,?,?,? WHERE (SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1)=? AND EXISTS(SELECT 1 FROM search_session_capacity WHERE singleton=1 AND reserved_count<? AND reserved_bytes+?<=?)${browseLimit} RETURNING id`).bind(id,secret,row.request_hash,row.scope,row.ranking_version,revision,json,bytes,now,row.expires_at,revision,searchSessionPolicy.totalSessions,bytes,searchSessionPolicy.totalBytes,...capacityBindings).first();
  if(!inserted){if(await searchCorpusRevision(env)!==revision)expired();throw new SearchIndexUnavailableError('Search pagination is temporarily at capacity. Please retry shortly.');}
  return row;
}
export async function readSearchSession(env:Env,input:Input,kind:SessionKind) {
  const parts=/^s1\.([a-f0-9-]{36})\.(\d{1,5})\.([a-f0-9]{64})$/.exec(input.cursor||'');
  if(!parts)throw new RequestValidationError('Invalid search cursor');
  const row=await env.DB.prepare('SELECT * FROM search_sessions WHERE id=? AND expires_at>?').bind(parts[1],Date.now()).first<Row>();
  if(!row||row.ranking_version!==rankingVersionFor(env))expired();
  if(row.request_hash!==await hmac(row.secret,requestIdentity(input,kind,env)))throw new RequestConflictError('Search cursor does not match this query, filters, or result format. Run the search again.');
  const scopes=kind==='browse'?browseScopes:[searchSessionPolicy.scope,compressedScope];
  if(!scopes.includes(row.scope))expired();
  if(await cursor(row,Number(parts[2]))!==input.cursor)throw new RequestValidationError('Invalid search cursor');
  if(await searchCorpusRevision(env)!==row.corpus_revision)expired();
  const snapshot=await parseSnapshot(row);
  if(kind==='debug')snapshot.filters=input.filters;
  const position=Number(parts[2]);if(position>snapshot.results.length)throw new RequestValidationError('Invalid search cursor position');
  return {row,snapshot,position};
}
export async function searchSnapshotPage(env:Env,input:Input,snapshot:Snapshot,position:number,revision:number,row?:Row) {
  const results=snapshot.results.slice(position,position+input.limit);const next=position+results.length;const hasMore=next<snapshot.results.length;
  const nextCursor=hasMore&&row?await cursor(row,next):null;
  if(await searchCorpusRevision(env)!==revision || (row && row.expires_at<=Date.now()))expired();
  env.SEARCH_WORK_BUDGET?.assertAvailable();
  return {...snapshot,query:input.query,...('filters' in snapshot?{filters:input.filters}:{}),offset:position,limit:input.limit,total:snapshot.results.length,results,hasMore:hasMore&&Boolean(row),nextCursor,sessionExpiresAt:row?new Date(row.expires_at).toISOString():null,countKind:'bounded_candidates' as const,corpusExhaustive:false as const,candidateExhausted:!hasMore,rankingVersion:rankingVersionFor(env),corpusRevision:String(revision),tierCounts:{trusted:results.filter(result=>result.corpusTier==='trusted').length,provisional:results.filter(result=>result.corpusTier!=='trusted').length}};
}
