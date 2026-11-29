import {validatedStoredJson} from '../lib/stored-json';
import { sha256Bytes } from '../lib/digests';
import { RequestConflictError, RequestQuotaError, RequestValidationError, ServiceUnavailableError } from '../lib/http';
import type { Env } from '../lib/types';
import { ingestionKeySchema,ingestionReceiptResultSchemaV1,type IngestionReceiptResultV1,type IngestDocumentInput } from '@beedle/shared';
type Input = Omit<IngestDocumentInput, 'sourceFile'> & {
    sourceFile: {
        filename: string;
        mimeType: string;
    };
};
export interface IngestionReceipt {
    request_id: string;
    operation: string;
    fingerprint: string;
    source_sha256: string;
    document_id: string;
    source_key: string;
    record_id: string;
    source_revision: number;
    predecessor_document_id: string | null;
    predecessor_revision: number | null;
    state: 'processing' | 'retryable' | 'complete' | 'conflict';
    owner_token: string | null;
    lease_expires_at: string | null;
    result_json: string | null;
}
export class IngestionInProgress extends Error {
    constructor(readonly receipt: IngestionReceipt) { super('Ingestion is in progress'); }
}
const digest = (value: unknown) => sha256Bytes(new TextEncoder().encode(JSON.stringify(value)));
export async function ingestionRequestId(operation: string, key: string, scope: 'deployment' | 'corpus-intake' = 'deployment') {
    return digest([`ingestion/${scope}/1`, operation, ingestionKeySchema.parse(key)]);
}
export interface IntakeReservation {
    requestId: string;
    documentId: string;
    storageGuardBytes: number;
}
export function parseIngestionReceiptResult(raw:string,receipt:Pick<IngestionReceipt,'document_id'|'request_id'|'record_id'|'source_revision'|'source_sha256'|'predecessor_document_id'>):IngestionReceiptResultV1 {
    const value=validatedStoredJson(ingestionReceiptResultSchemaV1,raw);
    const identity=value.sourceIdentity;
    const identityMatches=identity && identity.recordId===receipt.record_id
        && identity.sourceRevision===receipt.source_revision && identity.sha256===receipt.source_sha256
        && identity.predecessorDocumentId===receipt.predecessor_document_id;
    if(value.documentId!==receipt.document_id || value.ingestionRequestId!==receipt.request_id || !identityMatches) {
        throw new RequestConflictError('Stored ingestion receipt identity differs from its reservation; inspect recovery evidence');
    }
    return value;
}
function forwardedMember(object:object,key:PropertyKey):unknown {
 const value:unknown=Reflect.get(object,key);
 if(typeof value!=='function')return value;
 return (...args:unknown[]):unknown=>{const result:unknown=Reflect.apply(value,object,args);return result;};
}
export function ingestionStatus(receipt: IngestionReceipt) {
    return { requestId: receipt.request_id, state: receipt.state, documentId: receipt.document_id,
        recordId: receipt.record_id, sourceRevision: receipt.source_revision, statusUrl: `/ingest/requests/${receipt.request_id}`,
        ...(receipt.result_json ? { result: parseIngestionReceiptResult(receipt.result_json,receipt) } : {}) };
}
export async function readIngestionStatus(env: Env, requestId: string) {
    if (!/^[a-f0-9]{64}$/.test(requestId))
        throw new RequestValidationError('Invalid ingestion request ID');
    const receipt = await env.DB.prepare('SELECT * FROM ingestion_requests WHERE request_id=?').bind(requestId).first<IngestionReceipt>();
    return receipt ? ingestionStatus(receipt) : null;
}
export interface IngestionAttempt {
    receipt: IngestionReceipt;
    env: Env;
    intake?: IntakeReservation;
    completion(result: {
        chunkCount: number;
        extractionStatus: string;
    }): D1PreparedStatement[];
}

// A retained intake may have thousands of index entries. Remove its leaves in
// bounded statements so a single cascading delete does not have to rewrite all
// of its indexes at once. Every caller supplies the current attempt's fenced DB.
async function removeIntakePreparingDocument(db: D1Database, documentId: string): Promise<boolean> {
    const sql = [
        'DELETE FROM document_chunks WHERE id IN (SELECT id FROM document_chunks WHERE document_id=? ORDER BY id LIMIT 64)',
        `DELETE FROM section_paragraphs WHERE id IN (SELECT p.id FROM section_paragraphs p
         JOIN document_sections s ON s.id=p.section_id WHERE s.document_id=? ORDER BY p.id LIMIT 64)`,
        'DELETE FROM document_sections WHERE id IN (SELECT id FROM document_sections WHERE document_id=? ORDER BY id LIMIT 64)',
    ];
    const preparing = await db.prepare("SELECT id FROM documents WHERE id=? AND ingestion_state='preparing' AND document_revision=1")
        .bind(documentId).first<{id:string}>();
    if (!preparing) return false;
    let pagesWritten = 0;
    for (const statement of sql) {
        const page = db.prepare(statement + ' RETURNING id').bind(documentId);
        for (;;) {
            const result = await page.all<{id:string}>();
            const count = result.results.length;
            if (!result.success || count > 64)
                throw new Error('Intake cleanup was not acknowledged');
            if (count > 0) {
                if (++pagesWritten > 64) throw new Error('Intake cleanup reached its per-attempt budget');
                // D1 can reject bursts of index maintenance within a rolling ten-second window.
                await new Promise<void>(resolve=>setTimeout(resolve,1500));
            }
            if (count < 64) break;
        }
    }
    const removed = await db.prepare("DELETE FROM documents WHERE id=? AND ingestion_state='preparing' AND document_revision=1 RETURNING id")
        .bind(documentId).first<{id:string}>();
    return removed?.id === documentId;
}

export async function beginIngestion(env: Env, input: Input, sourceSha256: string, intake?: IntakeReservation): Promise<IngestionAttempt> {
    const requestId = await ingestionRequestId(input.fileType, input.idempotencyKey!, intake ? 'corpus-intake' : 'deployment');
    if (intake && (intake.requestId !== requestId || input.revisionOf))
        throw new RequestValidationError('Invalid corpus intake reservation');
    const fingerprint = await digest([1, input.fileType, input.jurisdiction, input.title, input.citation, input.decisionDate ?? null,
        input.sourceFile.filename, input.sourceFile.mimeType, input.performVectorUpsert, sourceSha256, input.revisionOf ?? null]);
    let receipt = await env.DB.prepare('SELECT * FROM ingestion_requests WHERE request_id=?').bind(requestId).first<IngestionReceipt>();
    if (!receipt) {
        let recordId: string | undefined, revision = 1;
        if (input.revisionOf) {
            const parent = await env.DB.prepare(`SELECT d.document_revision,d.file_type,d.jurisdiction,r.record_id,r.source_revision,
    (SELECT MAX(source_revision) FROM document_source_revisions WHERE record_id=r.record_id) AS latest
    FROM documents d JOIN document_source_revisions r ON r.document_id=d.id WHERE d.id=? AND d.ingestion_state IN ('ready','needs_review')`)
                .bind(input.revisionOf.documentId).first<{
                document_revision: number;
                file_type: string;
                jurisdiction: string;
                record_id: string;
                source_revision: number;
                latest: number;
            }>();
            if (!parent || parent.document_revision !== input.revisionOf.expectedRevision || parent.latest !== parent.source_revision)
                throw new RequestConflictError('Revision predecessor changed or is unavailable; reload it before submitting a new request');
            if (parent.file_type !== input.fileType || parent.jurisdiction !== input.jurisdiction)
                throw new RequestValidationError('A source revision must retain its record type and jurisdiction');
            recordId = parent.record_id;
            revision = parent.source_revision + 1;
        }
        const documentId = intake?.documentId ?? `doc_${crypto.randomUUID()}`, now = new Date().toISOString();
        await env.DB.prepare(`INSERT INTO ingestion_requests(request_id,operation,fingerprint,source_sha256,document_id,source_key,record_id,source_revision,
   predecessor_document_id,predecessor_revision,state,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,'retryable',?,?) ON CONFLICT(request_id) DO NOTHING`)
            .bind(requestId, input.fileType, fingerprint, sourceSha256, documentId, `ingestion/${requestId}/source`, recordId ?? documentId, revision, input.revisionOf?.documentId ?? null, input.revisionOf?.expectedRevision ?? null, now, now).run();
        receipt = await env.DB.prepare('SELECT * FROM ingestion_requests WHERE request_id=?').bind(requestId).first<IngestionReceipt>();
    }
    if (!receipt)
        throw new Error('Ingestion reservation unavailable');
    if (intake && receipt.document_id !== intake.documentId)
        throw new RequestConflictError('Stored ingestion receipt differs from the routed document');
    if (receipt.fingerprint !== fingerprint)
        throw new RequestConflictError('Idempotency key was already used for different source bytes or metadata');
    if (receipt.state === 'complete')
        return { receipt, env, intake, completion: () => [] };
    if (receipt.state === 'conflict')
        throw new RequestConflictError('Ingestion predecessor changed; use a new key after reviewing the current source revision');
    const token = crypto.randomUUID(), now = new Date().toISOString(), expires = new Date(Date.now() + 180000).toISOString();
    const exclusive = intake ? `AND NOT EXISTS(SELECT 1 FROM ingestion_requests active
        WHERE active.state='processing' AND active.request_id!=? AND julianday(active.lease_expires_at)>julianday(?))` : '';
    const claim = env.DB.prepare(`UPDATE ingestion_requests SET owner_token=?,lease_expires_at=?,state='processing',updated_at=?
 WHERE request_id=? AND (state='retryable' OR (state='processing' AND COALESCE(julianday(lease_expires_at),0)<=julianday(?)))
 ${exclusive} RETURNING *`).bind(token, expires, now, requestId, now, ...(intake ? [requestId, now] : []));
    const admitted = intake ? await claim.all<IngestionReceipt>() : undefined;
    const claimed = admitted ? admitted.results[0] : await claim.first<IngestionReceipt>();
    if (admitted && (!admitted.success || admitted.results.length > 1))
        throw new ServiceUnavailableError('The intake writer was not acknowledged');
    if (intake && !claimed) {
        const current = await env.DB.prepare('SELECT * FROM ingestion_requests WHERE request_id=?').bind(requestId).first<IngestionReceipt>();
        if (current?.state === 'complete') return { receipt:current, env, intake, completion:()=>[] };
        if (current?.state === 'processing' && (current.lease_expires_at ?? '') > now)
            throw new IngestionInProgress(current);
        throw new RequestQuotaError('Another upload owns this intake partition. Try again once it finishes.', 15);
    }
    if (!claimed)
        throw new IngestionInProgress(receipt);
    receipt = claimed;
    if (intake) {
        // A previous writer may have grown the shard between the first read and this claim.
        const bytes = admitted?.meta.size_after;
        if (typeof bytes !== 'number' || !Number.isSafeInteger(bytes) || bytes < 1 || bytes >= intake.storageGuardBytes) {
            await releaseIngestion(env,receipt);
            throw new ServiceUnavailableError('The intake partition is held for a capacity check');
        }
    }
    const guard = () => env.DB.prepare(`INSERT INTO ingestion_write_guard(singleton) SELECT CASE WHEN EXISTS(
 SELECT 1 FROM ingestion_requests WHERE request_id=? AND owner_token=? AND state='processing'
 AND julianday(lease_expires_at)>julianday('now')) THEN 1 ELSE 0 END ON CONFLICT(singleton) DO NOTHING`).bind(requestId, token);
    const rawStatements = new WeakMap<D1PreparedStatement, D1PreparedStatement>();
    function wrap(target: D1PreparedStatement, mutating: boolean): D1PreparedStatement {
        const proxy = new Proxy(target, { get(object, key) {
                if (key === 'bind')
                    return (...args: unknown[]) => wrap(object.bind(...args), mutating);
                // Fence every mutation, including RETURNING. Reads preserve native metadata.
                if (mutating && key === 'raw')
                    return () => { throw new Error('Raw mutations are not supported in an ingestion attempt'); };
                if (mutating && ['run', 'first', 'all'].includes(String(key)))
                    return async (...args: unknown[]) => {
                        const results = await env.DB.batch([guard(), object]);
                        const result = results[1]!;
                        if (key === 'first') {
                            const row = result.results[0] ?? null;
                            if(args[0] && row){
                                if(typeof row!=='object'||Array.isArray(row))throw new Error('Unexpected database row shape');
                                const selected:unknown=Reflect.get(row,String(args[0]));
                                return selected??null;
                            }
                            return row;
                        }
                        if (key === 'run' || key === 'all')
                            return result;
                        throw new Error('Raw statements are not supported in an ingestion attempt');
                    };
                return forwardedMember(object,key);
            } });
        rawStatements.set(proxy, target);
        return proxy;
    }
    const DB = new Proxy(env.DB, { get(object, key) {
            if (key === 'exec' || key === 'withSession')
                return () => { throw new Error('Unfenced database execution is not supported in an ingestion attempt'); };
            if (key === 'prepare')
                return (sql: string) => wrap(object.prepare(sql), !/^[\s]*(SELECT|PRAGMA|EXPLAIN)\b/i.test(sql));
            if (key === 'batch')
                return async (statements: D1PreparedStatement[]) => (await object.batch([guard(), ...statements.map(row => rawStatements.get(row) || row)])).slice(1);
            return forwardedMember(object,key);
        } });
    // Reserved source keys are immutable for this fingerprint. Never let delayed
    // compensation delete bytes needed by a newer owner; recovery handles orphans.
    const SOURCE_BUCKET = new Proxy(env.SOURCE_BUCKET, { get(object, key) { if (key === 'delete')
            return async () => { }; return forwardedMember(object,key); } });
    const attempt = { ...env, DB, SOURCE_BUCKET };
    const partial = await DB.prepare('SELECT ingestion_state,document_revision FROM documents WHERE id=?').bind(receipt.document_id)
        .first<{
        ingestion_state: string;
        document_revision: number;
    }>();
    if (partial) {
        if (partial.ingestion_state !== 'preparing' || partial.document_revision !== 1) {
            await env.DB.prepare("UPDATE ingestion_requests SET state='conflict',owner_token=NULL,lease_expires_at=NULL WHERE request_id=? AND owner_token=?").bind(requestId, token).run();
            throw new RequestConflictError('Unfinished ingestion was edited; preserve it for manual reconciliation');
        }
        if (intake) {
            try {
                if (!await removeIntakePreparingDocument(DB,receipt.document_id))
                    throw new RequestConflictError('The staged intake changed during recovery');
            } catch (error) {
                await releaseIngestion(env,receipt);
                throw error;
            }
        } else {
            await DB.prepare("DELETE FROM documents WHERE id=? AND ingestion_state='preparing' AND document_revision=1").bind(receipt.document_id).run();
        }
    }
    if (receipt.predecessor_document_id) {
        const parent = await env.DB.prepare(`SELECT d.document_revision,r.source_revision,(SELECT MAX(source_revision) FROM document_source_revisions WHERE record_id=r.record_id) AS latest FROM documents d JOIN document_source_revisions r ON r.document_id=d.id WHERE d.id=?`).bind(receipt.predecessor_document_id).first<{
            document_revision: number;
            source_revision: number;
            latest: number;
        }>();
        if (!parent || parent.document_revision !== receipt.predecessor_revision || parent.source_revision !== receipt.source_revision - 1 || parent.latest !== parent.source_revision) {
            await env.DB.prepare("UPDATE ingestion_requests SET state='conflict',owner_token=NULL,lease_expires_at=NULL WHERE request_id=? AND owner_token=?").bind(requestId, token).run();
            throw new RequestConflictError('Revision predecessor changed; review it and submit a new request key');
        }
    }
    const current = receipt;
    return { receipt, env: attempt, intake, completion(result: {
            chunkCount: number;
            extractionStatus: string;
        }) {
            return [
                env.DB.prepare(`INSERT INTO ingestion_write_guard(singleton) SELECT CASE WHEN EXISTS(SELECT 1 FROM documents d WHERE id=? AND source_r2_key=? AND document_revision=1
   AND ((?='needs_review' AND ingestion_state='needs_review') OR (?='extracted' AND ingestion_state='preparing' AND (SELECT COUNT(*) FROM document_chunks WHERE document_id=d.id)=? AND ?>0)))
   THEN 1 ELSE 0 END ON CONFLICT(singleton) DO NOTHING`).bind(current.document_id, current.source_key, result.extractionStatus, result.extractionStatus, result.chunkCount, result.chunkCount),
                ...(current.predecessor_document_id ? [env.DB.prepare(`INSERT INTO ingestion_write_guard(singleton) SELECT CASE WHEN EXISTS(
   SELECT 1 FROM documents d JOIN document_source_revisions r ON r.document_id=d.id WHERE d.id=? AND d.document_revision=?
   AND r.record_id=? AND r.source_revision=? AND NOT EXISTS(SELECT 1 FROM document_source_revisions n WHERE n.record_id=r.record_id AND n.source_revision>r.source_revision))
   THEN 1 ELSE 0 END ON CONFLICT(singleton) DO NOTHING`).bind(current.predecessor_document_id, current.predecessor_revision, current.record_id, current.source_revision - 1)] : []),
                env.DB.prepare('INSERT INTO source_records(record_id) VALUES(?) ON CONFLICT DO NOTHING').bind(current.record_id),
                env.DB.prepare(`INSERT INTO document_source_revisions(document_id,record_id,source_revision,predecessor_document_id,source_sha256,identity_origin) VALUES(?,?,?,?,?,'verified_upload')`)
                    .bind(current.document_id, current.record_id, current.source_revision, current.predecessor_document_id, current.source_sha256),
                env.DB.prepare(`UPDATE ingestion_requests SET state='complete',result_json=?,owner_token=NULL,lease_expires_at=NULL,updated_at=? WHERE request_id=? AND owner_token=?`)
                    .bind(JSON.stringify(result), new Date().toISOString(), current.request_id, token)
            ];
        } };
}
export async function releaseIngestion(env: Env, receipt: IngestionReceipt): Promise<boolean> {
    let conflict = false;
    if (receipt.predecessor_document_id) {
        const current = await env.DB.prepare(`SELECT document_revision FROM documents WHERE id=? AND NOT EXISTS(
   SELECT 1 FROM document_source_revisions WHERE record_id=? AND source_revision>=? AND document_id!=?)`)
            .bind(receipt.predecessor_document_id, receipt.record_id, receipt.source_revision, receipt.document_id).first<{
            document_revision: number;
        }>();
        conflict = !current || current.document_revision !== receipt.predecessor_revision;
    }
    await env.DB.prepare(`UPDATE ingestion_requests SET state=?,owner_token=NULL,lease_expires_at=NULL,updated_at=? WHERE request_id=? AND owner_token=? AND state='processing'`)
        .bind(conflict ? 'conflict' : 'retryable', new Date().toISOString(), receipt.request_id, receipt.owner_token).run();
    return conflict;
}
