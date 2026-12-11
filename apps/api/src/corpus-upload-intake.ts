import { parseCorpusPartitionManifest } from '../scripts/lib/corpus-partition-contract.mjs';
import { corpusUploadClaimQuery, corpusUploadStorageGuardBytes, parseCorpusUploadTargets } from '../scripts/lib/corpus-upload-targets.mjs';
import { json, markPreAdmissionError, RequestConflictError, RequestValidationError, ServiceUnavailableError, toErrorResponse } from './lib/http';
import type { Env } from './lib/types';
import { handleMultipartUpload } from './routes/ingest';
import { corpusPartitionIndex } from './services/corpus-partitions';
import { corpusUploadBudget } from './services/corpus-upload-budget';
import { approveCorpusDraft, canApprove, publicationPacket, readDraftApproval, verifyReviewConfirmation } from './services/corpus-draft-approval';
import { preparePrivatePublication } from './services/corpus-publication-candidate';
import { corpusUploadOriginalFormat, loadCorpusUploadDraft } from './services/corpus-upload-review';
import { ingestDocumentBytes } from './services/ingest';
import { ingestionRequestId, readIngestionStatus, type IntakeReservation } from './services/ingestion-requests';
import { sourceDownloadHeaders } from './services/source-format';

const decisionType = 'decision_docx';
const requestHash = /^[a-f0-9]{64}$/;
const keyShape = /^[a-f0-9-]{36}$/i;

export async function routeCorpusUpload(requestId: string) {
    if (!requestHash.test(requestId))
        throw new RequestValidationError('Invalid intake request ID');
    const id = requestId.slice(0,32);
    const documentId = 'doc_' + [id.slice(0,8),id.slice(8,12),id.slice(12,16),id.slice(16,20),id.slice(20)].join('-');
    return { requestId, documentId, partitionIndex: await corpusPartitionIndex(documentId) };
}

type Route = Awaited<ReturnType<typeof routeCorpusUpload>>;
function isDatabase(value: unknown): value is D1Database {
    return typeof value === 'object' && value !== null &&
        typeof Reflect.get(value,'prepare') === 'function' && typeof Reflect.get(value,'batch') === 'function';
}

function intakeTargets(env: Env) {
    try {
        const published = parseCorpusPartitionManifest(env.CORPUS_PARTITIONS_JSON ?? '');
        return parseCorpusUploadTargets(env.CORPUS_UPLOAD_TARGETS_JSON,published,env.APP_ENV);
    } catch {
        throw new ServiceUnavailableError('Corpus intake storage is unavailable');
    }
}

async function intakeEnvironment(env: Env, route: Route, storageGuard?: number): Promise<Env> {
    const target = intakeTargets(env).get(route.partitionIndex);
    const db:unknown = target && Reflect.get(env,target.binding);
    const bucket = env.CORPUS_UPLOAD_SOURCE_BUCKET;
    if (!target || !isDatabase(db) || !bucket || bucket === env.SOURCE_BUCKET ||
        db === env.DB || db === env.CORPUS_COORDINATOR_DB)
        throw new ServiceUnavailableError('The intake partition is unavailable');
    const result = await db.prepare(corpusUploadClaimQuery).all<{partitionIndex:number;resourceId:string}>()
        .catch(()=>{throw new ServiceUnavailableError('The intake partition is not verified');});
    if (!result.success || result.results.length !== 1 || result.results[0]?.partitionIndex !== route.partitionIndex ||
        result.results[0]?.resourceId !== target.resourceId)
        throw new ServiceUnavailableError('The intake partition is not verified');
    const allocated = result.meta.size_after;
    if (storageGuard !== undefined && (!Number.isSafeInteger(storageGuard) || !Number.isSafeInteger(allocated) ||
        allocated < 1 || allocated >= storageGuard))
        throw new ServiceUnavailableError('The intake partition is held for a capacity check');
    return {...env,DB:db,SOURCE_BUCKET:bucket,R2_PUBLIC_BASE_URL:new URL(env.SOURCE_PROXY_BASE_URL).origin,
        AI:undefined,VECTOR_INDEX:undefined,VECTOR_JOBS_QUEUE:undefined};
}

export async function handleCorpusUploadIntake(request: Request, env: Env, storageGuard = corpusUploadStorageGuardBytes): Promise<Response> {
    const path = new URL(request.url).pathname;
    if (request.method === 'GET' && path === '/ingest/upload-key') {
        try {
            const targets = intakeTargets(env);
            const storageGuardBytes = Math.min(storageGuard, corpusUploadStorageGuardBytes);
            const partitionCapacity = new Map<number, boolean>();
            for (let attempt = 0; targets.size && attempt < 1024; attempt++) {
                const key = crypto.randomUUID();
                const route = await routeCorpusUpload(await ingestionRequestId(decisionType,key,'corpus-intake'));
                if (!targets.has(route.partitionIndex)) continue;
                let hasCapacity = partitionCapacity.get(route.partitionIndex);
                if (hasCapacity === undefined) {
                    try {
                        await intakeEnvironment(env, route, storageGuardBytes);
                        hasCapacity = true;
                    } catch {
                        hasCapacity = false;
                    }
                    partitionCapacity.set(route.partitionIndex, hasCapacity);
                }
                if (hasCapacity)
                    return json({ key, requestId: route.requestId }, { headers: { 'cache-control': 'private, no-store' } });
                if (partitionCapacity.size >= targets.size && [...partitionCapacity.values()].every(ok => !ok)) break;
            }
            throw new ServiceUnavailableError('An upload slot is unavailable');
        } catch (error) {
            return toErrorResponse(error);
        }
    }
    if (request.method === 'POST' && path === '/ingest/decision-upload') {
        return handleMultipartUpload(request,async (payload,bytes)=>{
            if (!payload.idempotencyKey || payload.revisionOf) {
                const err = new RequestValidationError('Corpus intake accepts new documents with an idempotency key');
                markPreAdmissionError(err);
                throw err;
            }
            const route = await routeCorpusUpload(await ingestionRequestId(decisionType,payload.idempotencyKey,'corpus-intake'));
            const storageGuardBytes = Math.min(storageGuard,corpusUploadStorageGuardBytes);
            const target = await intakeEnvironment(env,route,storageGuardBytes);
            const reservation:IntakeReservation = {requestId:route.requestId,documentId:route.documentId,storageGuardBytes};
            return ingestDocumentBytes(target,{...payload,performVectorUpsert:false},bytes,reservation);
        },decisionType,corpusUploadBudget.sourceBytes);
    }
    const status = /^\/ingest\/requests\/([^/]+)(?:\/(source|draft|approval|publication-preview|publication-packet))?$/.exec(path);
    const action = status?.[2];
    const approvalAction = action === 'approval' || action === 'publication-preview';
    if (status?.[1] && request.method === (approvalAction ? 'POST' : 'GET')) {
        try {
            const approvals = env.CORPUS_DRAFT_APPROVALS === 'true';
            const preview = env.APP_ENV === 'preview' && Boolean(env.CORPUS_PUBLICATION_CANDIDATE_DB);
            if ((!approvals && (approvalAction || action === 'publication-packet')) || (action === 'publication-preview' && !preview))
                return json({ error: 'Not found' }, { status: 404 });
            const supplied = status[1];
            const id = keyShape.test(supplied) ? await ingestionRequestId(decisionType,supplied,'corpus-intake') : supplied;
            const route = await routeCorpusUpload(id);
            const target = await intakeEnvironment(env,route);
            const receipt = await readIngestionStatus(target,id);
            if (receipt && receipt.documentId !== route.documentId)
                throw new ServiceUnavailableError('The stored intake identity does not match the upload');
            if (action === 'draft' || approvalAction || action === 'publication-packet') {
                if (!receipt) return json({ error: 'Ingestion request not found' }, { status: 404 });
                if (receipt.state !== 'complete') return json({ state: receipt.state }, { status: 409 });
                const draft = await loadCorpusUploadDraft(target,receipt);
                const headers = { 'cache-control': 'private, no-store' };
                if (action === 'draft') {
                    const approval = approvals ? await readDraftApproval(target.DB, draft) : null;
                    return json({ ...draft.snapshot, approval, eligibleForApproval: approvals && canApprove(draft),
                        publicationPreviewAvailable: preview && approvals }, { headers });
                }
                if (action === 'approval') {
                    await verifyReviewConfirmation(request, draft);
                    const reviewer = request.headers.get('X-Beedle-Reviewer');
                    if (!reviewer) return json({ error: 'Reviewer access required' }, { status: 403 });
                    const approval = await approveCorpusDraft(target.DB, draft, reviewer);
                    return json({ approval, reviewSha256: draft.snapshot.reviewSha256 }, { headers });
                }
                if (action === 'publication-preview') {
                    if (!request.headers.get('X-Beedle-Reviewer')) return json({ error: 'Reviewer access required' }, { status: 403 });
                    await verifyReviewConfirmation(request, draft);
                    const result = await preparePrivatePublication(env, target, draft);
                    return json(result, { headers, status: result.state === 'blocked' ? 422 : 200 });
                }
                const approval = await readDraftApproval(target.DB, draft);
                if (!approval) throw new RequestConflictError('Approve this exact draft before exporting its release evidence');
                return json(publicationPacket(draft, approval, route.partitionIndex), { headers: { ...headers,
                    'content-disposition': 'attachment; filename="private-draft-publication-packet.json"' } });
            }
            if (action === 'source') {
                if (receipt?.state !== 'complete')
                    return json({error:'Intake source not found'},{status:404});
                const originalKey = `ingestion/${id}/source`;
                const [object, document] = await Promise.all([
                    target.SOURCE_BUCKET.get(originalKey),
                    target.DB.prepare('SELECT metadata_json AS metadata FROM documents WHERE id = ? AND source_r2_key = ?')
                        .bind(receipt.documentId, originalKey).first<{ metadata: string }>()
                ]);
                if (!object)
                    return json({error:'Intake source temporarily unavailable'},{status:503});
                const filename = document ? corpusUploadOriginalFormat(document.metadata).filename : 'intake-source';
                return new Response(object.body,{headers:sourceDownloadHeaders(filename,'application/octet-stream')});
            }
            return receipt ? json(receipt,{headers:{'cache-control':'private, no-store'}}) :
                json({error:'Ingestion request not found'},{status:404});
        } catch(error) {
            return toErrorResponse(error);
        }
    }
    return json({error:'Not found'},{status:404});
}
