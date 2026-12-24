import { VECTOR_PIPELINE_VERSION, CHUNKER_VERSION, RETRIEVAL_CHUNKER_VERSION } from "./vector-profile";
import type { Env, DatabaseEnv } from '../lib/types';
import type { SearchRequest, SearchResponse } from '@beedle/shared';
import { openKeywordText, tokenize } from './search-text';
import { RequestConflictError, RequestValidationError, SearchIndexUnavailableError } from '../lib/http';
import { assertCorpusPartitionRevisions } from './corpus-partitions';
import {corpusPartitionPolicy} from '../../scripts/lib/corpus-partition-contract.mjs';
export const searchRankingVersion='search-ranking-m08-v1';
// Keep the recovery-pinned corpus policy as the base. Invalidate old application
// snapshots on an ordering change without modifying the sealed release contract.
export const rankingVersionFor = (env: Env) =>
  env.CORPUS_PARTITIONS_JSON ? corpusPartitionPolicy.rankingVersion + '-sentence-v12' : searchRankingVersion + '-sentence-v10';
export const searchSessionPolicy={scope:'public-published-corpus-v1',ttlMs:600_000,maxBytes:524_288,maxExpandedBytes:8*1024*1024,totalBytes:16*1024*1024,totalSessions:256,maxResults:200,cleanupBatch:32,candidatePageSize:20} as const;
// Older Workers reject this scope as expired if the deployment is rolled back.
const compressedScope = 'public-published-corpus-gzip-v1';
const browseScope = 'public-browse-corpus-v1';
const compressedBrowseScope = 'public-browse-corpus-gzip-v1';
const browseIndexScope = 'public-browse-index-v2';
const compressedBrowseIndexScope = 'public-browse-index-gzip-v2';
const renewableBrowseScope = 'public-browse-index-v3';
const compressedRenewableBrowseScope = 'public-browse-index-gzip-v3';
const browseScopes = [browseScope, compressedBrowseScope, browseIndexScope, compressedBrowseIndexScope,
  renewableBrowseScope, compressedRenewableBrowseScope];
const browseCapacity = { sessions: 16, bytes: 2 * 1024 * 1024 };
const browseLifetime = { idleMs: 10 * 60_000, maximumMs: 30 * 60_000 };
const isRenewableBrowse = (scope: string) => scope === renewableBrowseScope || scope === compressedRenewableBrowseScope;
type SessionKind = 'search' | 'debug' | 'browse';
type Row={id:string;secret:string;request_hash:string;scope:string;ranking_version:string;corpus_revision:number;payload_json:string;expires_at:number};
type QueryMatch = NonNullable<SearchResponse['results'][number]['queryMatch']>;
type MatchPositions = Record<keyof QueryMatch, number[]>;
type Snapshot = {
  results: Array<{ documentId: string; corpusTier?: string; queryMatch?: QueryMatch; matchPositions?: MatchPositions; [key: string]: unknown }>;
  [key: string]: unknown;
};

// Missing words in particular are private user input. Keep only token positions
// in the saved snapshot and resolve them after the cursor's request check.
function packMatches(results: Snapshot['results'], query: string) {
  const tokens = tokenize(openKeywordText(query));
  const positions = (terms: string[]) => terms.map(term => tokens.indexOf(term)).filter(i => i >= 0);
  return results.map(result => {
    if (!result.queryMatch) return result;
    const { queryMatch, ...rest } = result;
    return { ...rest, matchPositions: {
      matched: positions(queryMatch.matched), viaSynonym: positions(queryMatch.viaSynonym), missing: positions(queryMatch.missing)
    } };
  });
}

function restoreMatches(results: Snapshot['results'], query: string) {
  const tokens = tokenize(openKeywordText(query));
  const words = (indices: number[]) => indices.flatMap(i => tokens[i] ?? []);
  for (const result of results) {
    const positions = result.matchPositions;
    if (!positions) continue;
    result.queryMatch = {
      matched: words(positions.matched), viaSynonym: words(positions.viaSynonym), missing: words(positions.missing)
    };
    delete result.matchPositions;
  }
}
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

// A partitioned first page can save hundreds of KB even below the hard cap.
// Keep small pages cheap and fall back to plain JSON if compression costs space.
const compressAboveBytes = 64 * 1024;
async function serializeSnapshot(payload: Omit<Snapshot, 'query' | 'filters'>, kind: SessionKind, compressForTransfer: boolean) {
  const json = JSON.stringify(payload);
  const raw = encode.encode(json);
  if (raw.byteLength > searchSessionPolicy.maxExpandedBytes) throw snapshotTooLarge();
  if (raw.byteLength > searchSessionPolicy.maxBytes) return gzipSnapshot(raw, kind);
  const plain = { json, bytes: raw.byteLength, scope: kind === 'browse' ? renewableBrowseScope : searchSessionPolicy.scope };
  if (!compressForTransfer || raw.byteLength <= compressAboveBytes) return plain;
  const compressed = await gzipSnapshot(raw, kind).catch(() => null);
  return compressed && compressed.bytes < plain.bytes ? compressed : plain;
}

async function gzipSnapshot(raw: Uint8Array, kind: SessionKind) {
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
  return { json: stored, bytes: stored.length, scope: kind === 'browse' ? compressedRenewableBrowseScope : compressedScope };
}

async function parseSnapshot(row: Row): Promise<Snapshot> {
  if (row.scope === searchSessionPolicy.scope || row.scope === browseScope ||
      row.scope === browseIndexScope || row.scope === renewableBrowseScope) return JSON.parse(row.payload_json) as Snapshot;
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
function hmacKey(secret: string, usage: 'sign' | 'verify') {
  return crypto.subtle.importKey('raw', encode.encode(secret), {name: 'HMAC', hash: 'SHA-256'}, false, [usage]);
}
async function hmac(secret: string, value: string) {
  const signature = await crypto.subtle.sign('HMAC', await hmacKey(secret, 'sign'), encode.encode(value));
  return [...new Uint8Array(signature)].map(byte => byte.toString(16).padStart(2, '0')).join('');
}
async function verifyHmac(secret: string, value: string, signature: string) {
  if (!/^[a-f0-9]{64}$/.test(signature)) return false;
  const bytes = Uint8Array.from({length: 32}, (_, index) => parseInt(signature.slice(index * 2, index * 2 + 2), 16));
  return crypto.subtle.verify('HMAC', await hmacKey(secret, 'verify'), bytes, encode.encode(value));
}
function canonical(value:unknown):string {
  if(Array.isArray(value))return '['+value.map(canonical).join(',')+']';
  if(value&&typeof value==='object')return '{'+Object.entries(value).filter(([,v])=>v!==undefined).sort(([a],[b])=>a<b?-1:a>b?1:0).map(([k,v])=>JSON.stringify(k)+':'+canonical(v)).join(',')+'}';
  return JSON.stringify(value);
}
function requestIdentity(input:Input,kind:SessionKind,env:Env) {
  return canonical({...(env.WORKSPACE_SCOPE ? {workspace:env.WORKSPACE_SCOPE} : {}),kind,query:input.query,filters:input.filters,corpusMode:input.corpusMode,snippetMaxLength:input.snippetMaxLength,queryType:input.queryType||'keyword',scope:searchSessionPolicy.scope,rankingVersion:rankingVersionFor(env),partitionManifest:env.CORPUS_PARTITIONS_JSON,retrievalProfile:{model:env.AI_EMBEDDING_MODEL,dimensions:env.AI_EMBEDDING_DIMENSIONS,namespace:env.VECTOR_NAMESPACE,semanticAvailable:Boolean(env.AI&&env.VECTOR_INDEX),lifecycleReady:env.VECTOR_LIFECYCLE_READY,filtersReady:env.VECTOR_FILTERS_READY,pipeline:VECTOR_PIPELINE_VERSION,chunker:CHUNKER_VERSION,retrievalChunker:RETRIEVAL_CHUNKER_VERSION},sourceProxy:env.SOURCE_PROXY_BASE_URL,environment:env.APP_ENV});
}
export async function searchCorpusRevision(env:DatabaseEnv & Pick<Env,'CORPUS_PARTITIONS_JSON'|'CORPUS_COORDINATOR_DB'|'SEARCH_WORK_BUDGET'>) {
  const partitioned=await assertCorpusPartitionRevisions(env,env.SEARCH_WORK_BUDGET);if(partitioned!==null)return partitioned;
  const value=await env.DB.prepare('SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1').first<number>('revision');
  if(!Number.isSafeInteger(value))throw new SearchIndexUnavailableError('Search corpus revision is unavailable');return value!;
}
function expiredSessionsStatement(env:Env,now:number) {
  return env.DB.prepare('DELETE FROM search_sessions WHERE id IN (SELECT id FROM search_sessions WHERE expires_at<=? ORDER BY expires_at,id LIMIT 32)').bind(now);
}
export async function expireSearchSessions(env:Env,now=Date.now()) {
  await expiredSessionsStatement(env,now).run();
}
function cursorIdentity(row: Row, position: number, expiresAt?: number) {
  const identity = `${row.id}|${position}|${row.request_hash}|${row.corpus_revision}|${row.ranking_version}|${row.scope}`;
  return expiresAt === undefined ? identity : `b2|${identity}|${expiresAt}`;
}
async function cursor(row: Row, position: number, expiresAt?: number) {
  const signature = await hmac(row.secret, cursorIdentity(row, position, expiresAt));
  return expiresAt === undefined ? `s1.${row.id}.${position}.${signature}` :
    `b2.${row.id}.${position}.${expiresAt}.${signature}`;
}
function expired():never{throw new RequestConflictError('This search has expired or the corpus changed. Run the search again.');}
export async function createSearchSession(env:Env,input:Input,kind:SessionKind,snapshot:Snapshot,revision:number) {
  const partitionedSearch = kind === 'search' && Boolean(env.CORPUS_PARTITIONS_JSON);
  if (!partitionedSearch) await expireSearchSessions(env);
  // Store public evidence and numeric diagnostics, without the raw query or filters.
  const {query:_query,filters:_filters,...payload}=snapshot;
  if (kind !== 'browse') payload.results = packMatches(payload.results, input.query);
  const { json, bytes, scope } = await serializeSnapshot(payload, kind, partitionedSearch);
  env.SEARCH_WORK_BUDGET?.assertAvailable();
  const now=Date.now();const secret=randomKey();const id=crypto.randomUUID();
  const row:Row={id,secret,request_hash:await hmac(secret,requestIdentity(input,kind,env)),scope,ranking_version:rankingVersionFor(env),corpus_revision:revision,payload_json:json,expires_at:now+(kind==='browse'?browseLifetime.maximumMs:searchSessionPolicy.ttlMs)};
  // Browse snapshots share the existing housekeeping but can reserve only a small
  // fraction of the coordinator's storage and session capacity.
  const browseLimit=kind==='browse'?` AND EXISTS(SELECT 1 FROM (
    SELECT COUNT(*) AS sessions, COALESCE(SUM(payload_bytes),0) AS bytes
    FROM search_sessions WHERE scope IN (${browseScopes.map(()=>'?').join(',')})
  ) WHERE sessions < ? AND bytes+? <= ?)`:'';
  const capacityBindings=kind==='browse'?[...browseScopes,browseCapacity.sessions,bytes,browseCapacity.bytes]:[];
  const insert=env.DB.prepare(`INSERT INTO search_sessions(id,secret,request_hash,scope,ranking_version,corpus_revision,payload_json,payload_bytes,created_at,expires_at)
   SELECT ?,?,?,?,?,?,?,?,?,? WHERE (SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1)=? AND EXISTS(SELECT 1 FROM search_session_capacity WHERE singleton=1 AND reserved_count<? AND reserved_bytes+?<=?)${browseLimit} RETURNING id`).bind(id,secret,row.request_hash,row.scope,row.ranking_version,revision,json,bytes,now,row.expires_at,revision,searchSessionPolicy.totalSessions,bytes,searchSessionPolicy.totalBytes,...capacityBindings);
  // D1 applies the bounded expiry and its capacity triggers before the guarded
  // insert in the same transaction. The request budget still counts both.
  const inserted = partitionedSearch
    ? (await env.DB.batch<{id:string}>([expiredSessionsStatement(env,now),insert]))[1]?.results[0]
    : await insert.first();
  if(!inserted){if(await searchCorpusRevision(env)!==revision)expired();throw new SearchIndexUnavailableError('Search pagination is temporarily at capacity. Please retry shortly.');}
  return row;
}
export async function readSearchSession(env: Env, input: Input, kind: SessionKind) {
  const value = input.cursor || '';
  const renewable = /^b2\.([a-f0-9-]{36})\.(\d{1,5})\.(\d{13})\.([a-f0-9]{64})$/.exec(value);
  const parts = renewable ?? /^s1\.([a-f0-9-]{36})\.(\d{1,5})\.([a-f0-9]{64})$/.exec(value);
  if (!parts) throw new RequestValidationError('Invalid search cursor');
  const cursorExpiresAt = renewable ? Number(renewable[3]) : undefined;
  const now = Date.now();
  const row = await env.DB.prepare('SELECT * FROM search_sessions WHERE id=? AND expires_at>?')
    .bind(parts[1], now).first<Row>();
  if (!row || row.ranking_version !== rankingVersionFor(env)) expired();
  if (!await verifyHmac(row.secret, requestIdentity(input, kind, env), row.request_hash)) {
    throw new RequestConflictError('Search cursor does not match this query, filters, or result format. Run the search again.');
  }
  const scopes = kind === 'browse' ? browseScopes : [searchSessionPolicy.scope, compressedScope];
  if (!scopes.includes(row.scope) || Boolean(renewable) !== isRenewableBrowse(row.scope)) expired();
  const position = Number(parts[2]);
  if (String(position) !== parts[2] ||
      !await verifyHmac(row.secret, cursorIdentity(row, position, cursorExpiresAt), parts.at(-1)!)) {
    throw new RequestValidationError('Invalid search cursor');
  }
  if (cursorExpiresAt !== undefined && (cursorExpiresAt <= now || cursorExpiresAt > row.expires_at)) expired();
  if (await searchCorpusRevision(env) !== row.corpus_revision) expired();
  const snapshot = await parseSnapshot(row);
  if (kind !== 'browse') restoreMatches(snapshot.results, input.query);
  if (kind === 'debug') snapshot.filters = input.filters;
  if (position > snapshot.results.length) throw new RequestValidationError('Invalid search cursor position');
  return {row, snapshot, position, cursorExpiresAt};
}
export async function searchSnapshotPage(env:Env,input:Input,snapshot:Snapshot,position:number,revision:number,row?:Row,cursorExpiresAt?:number) {
  const results=snapshot.results.slice(position,position+input.limit);const next=position+results.length;const hasMore=next<snapshot.results.length;
  if (await searchCorpusRevision(env) !== revision) expired();
  const now = Date.now();
  if ((row && row.expires_at <= now) || (cursorExpiresAt !== undefined && cursorExpiresAt <= now)) expired();
  // Each valid page signs a fresh idle deadline without modifying its immutable
  // snapshot. The stored expiry limits both renewal and the storage reservation.
  const nextExpiry = row && isRenewableBrowse(row.scope) ? Math.min(row.expires_at, now + browseLifetime.idleMs) : undefined;
  const nextCursor=hasMore&&row?await cursor(row,next,nextExpiry):null;
  env.SEARCH_WORK_BUDGET?.assertAvailable();
  return {...snapshot,query:input.query,...('filters' in snapshot?{filters:input.filters}:{}),offset:position,limit:input.limit,total:snapshot.results.length,results,hasMore:hasMore&&Boolean(row),nextCursor,sessionExpiresAt:row?new Date(row.expires_at).toISOString():null,countKind:'bounded_candidates' as const,corpusExhaustive:false as const,candidateExhausted:!hasMore,rankingVersion:rankingVersionFor(env),corpusRevision:String(revision),tierCounts:{trusted:results.filter(result=>result.corpusTier==='trusted').length,provisional:results.filter(result=>result.corpusTier!=='trusted').length}};
}
