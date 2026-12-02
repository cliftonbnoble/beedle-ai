import { z } from 'zod';
import { createHash } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { reviewedDraftPublicationPolicy, reviewedBatchPublicationPolicy, reviewedBatchLimit,
    reviewedBatchFingerprint } from './corpus-partition-contract.mjs';
const id = z.string().min(1).max(160), sha = z.string().regex(/^[a-f0-9]{64}$/);
const scopeText = z.string().min(1).max(200);
const calendarDate = z.string().regex(/^\d{4}-\d{2}-\d{2}$/).refine(value => { const date = new Date(value); return !Number.isNaN(date.getTime()) && date.toISOString().slice(0, 10) === value; }, 'Use a valid calendar date');
// A deliberately small delivery canary DTO, validated before deployment. Full
// application mutation/search DTO bounds remain owned by their route contracts.
const canaryFilters = z.object({ approvedOnly: z.literal(true).default(true), documentIds: z.array(id).min(1).max(8).optional(), judgeNames: z.array(scopeText).max(12).optional(), indexCodes: z.array(scopeText).max(50).optional(), jurisdiction: scopeText.optional(), fromDate: calendarDate.optional(), toDate: calendarDate.optional() }).strict().refine(scope => !scope.fromDate || !scope.toDate || scope.fromDate <= scope.toDate, 'Date scope must be ordered');
const searchCase = z.object({ id, category: z.enum(['positive', 'negative', 'filtered']), query: z.string().min(2).max(2000), filters: canaryFilters, expectedDocumentIds: z.array(id).max(10) }).strict();
const sources=z.array(z.object({ documentId: id, sha256: sha }).strict()).min(1).max(3);
const legacyPlan=z.object({ version: z.literal(1), capability: z.enum(['semantic', 'lexical_only']), cases: z.array(searchCase).min(3).max(12), sources }).strict();
const provisionalFilters=canaryFilters.innerType().extend({approvedOnly:z.literal(false)}).strict()
  .refine(scope=>!scope.fromDate||!scope.toDate||scope.fromDate<=scope.toDate,'Date scope must be ordered');
const restoredPlan=z.object({version:z.literal(2),capability:z.literal('lexical_only'),corpusMode:z.literal('trusted_plus_provisional'),
  publicationPolicy:z.literal('unreviewed-provisional-v1'),cases:z.array(searchCase.extend({filters:provisionalFilters})).min(3).max(12),sources}).strict();
const reviewedDocument=z.object({documentId:z.string().regex(/^doc_[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/),
        partitionIndex:z.number().int().min(0).max(31),documentRevision:z.number().int().positive().safe(),
        reviewSha256:sha,sourceSha256:sha,searchQuery:z.string().trim().min(3).max(2000)}).strict();
const reviewedPlan=restoredPlan.extend({version:z.literal(3),publicationPolicy:z.literal(reviewedDraftPublicationPolicy),
    reviewedDraft:reviewedDocument});
const reviewedBatchPlan=restoredPlan.extend({version:z.literal(4),publicationPolicy:z.literal(reviewedBatchPublicationPolicy),
    reviewedDocuments:z.array(reviewedDocument).min(1).max(reviewedBatchLimit),
    cases:z.array(searchCase.extend({filters:provisionalFilters,expectedTrustedDocumentIds:z.array(id).max(10)})).min(3).max(12)});
export const smokePlanSchema=z.discriminatedUnion('version',[legacyPlan,restoredPlan,reviewedPlan,reviewedBatchPlan]);
export function readSmokePlan(plan) {
    plan = smokePlanSchema.parse(plan);
    for (const category of ['positive', 'negative', 'filtered'])
        if (!plan.cases.some(row => row.category === category))
            throw new Error('Positive, negative and filtered smoke cases are required');
    if (new Set(plan.cases.map(row => row.id)).size !== plan.cases.length)
        throw new Error('Smoke case identities must be unique');
    for (const row of plan.cases) {
        if (row.category === 'negative' ? row.expectedDocumentIds.length !== 0 : row.expectedDocumentIds.length === 0)
            throw new Error('Smoke expected identities must match their category');
        if (row.category === 'filtered' && Object.keys(row.filters).filter(key => key !== 'approvedOnly').length === 0)
            throw new Error('Filtered smoke needs an explicit predicate');
        if(plan.version===4){
            const trusted=new Set(row.expectedTrustedDocumentIds);
            if(trusted.size!==row.expectedTrustedDocumentIds.length||
                row.expectedTrustedDocumentIds.some(documentId=>!row.expectedDocumentIds.includes(documentId))||
                plan.reviewedDocuments.some(document=>row.expectedDocumentIds.includes(document.documentId)&&!trusted.has(document.documentId)))
                throw new Error('Reviewed smoke tiers must match the exact expected identities');
        }
    }
    if(plan.version===4&&new Set(plan.reviewedDocuments.map(row=>row.documentId)).size!==plan.reviewedDocuments.length)
        throw new Error('Reviewed smoke document identities must be unique');
    return plan;
}
export async function assertReviewedBatchPlan(plan,batch){
    if(plan.version===4?(!batch||plan.reviewedDocuments.length!==batch.count||
        await reviewedBatchFingerprint(plan.reviewedDocuments)!==batch.sha256):Boolean(batch))
        throw new Error('The protected plan does not match the reviewed batch declaration');
}
const readinessWindowMs = 45000;
const readinessIntervalMs = 5000;
const maxOpeningReads = 3;

export class SemanticSmokeError extends Error {
    constructor(reason, message, httpStatus) {
        super(message);
        this.reason = reason;
        this.httpStatus = httpStatus;
    }
}

export class ReleaseReadinessError extends Error {
    constructor(phase, reason, fields, attempts, elapsedMs, httpStatus) {
        const diagnostic = { phase, reason, fields, attempts, elapsedMs,
            ...(httpStatus === undefined ? {} : { httpStatus }) };
        super('Release readiness ' + (reason === 'http_failure' ? 'HTTP failure' : reason) + ' ' + JSON.stringify(diagnostic));
        this.diagnostic = diagnostic;
    }
}

export async function semanticSmoke({ apiBase, environment, revision, configSha256, contractSha256, plan, reviewedBatch,
    previousRevision, fetchImpl = fetch, now = () => performance.now(), wait = sleep }) {
    plan = readSmokePlan(plan);
    await assertReviewedBatchPlan(plan,reviewedBatch);
    const partitioned=plan.version!==1;
    const draft=plan.version===3?plan.reviewedDraft:null;
    const url = new URL(apiBase);
    if (url.username || url.password || url.search || url.hash || url.pathname !== '/' || (!['127.0.0.1', 'localhost', '[::1]'].includes(url.hostname) && url.protocol !== 'https:'))
        throw new Error('An explicit API origin is required');
    async function request(route, body, maxBytes = 2 * 1024 * 1024, signal = AbortSignal.timeout(45000)) {
        const headers = { 'user-agent': 'Beedle-Release-Smoke/1.0' };
        if (body !== undefined)
            headers['content-type'] = 'application/json';
        if (route === '/admin/release-readiness')
            headers['cache-control'] = 'no-cache';
        const response = await fetchImpl(new URL(route, url), { method: body === undefined ? 'GET' : 'POST', headers, body: body === undefined ? undefined : JSON.stringify(body), redirect: 'error', signal });
        if (!response.ok) {
            void response.body?.cancel().catch(() => {});
            throw new SemanticSmokeError('http_failure', 'Semantic smoke HTTP failure: ' + response.status, response.status);
        }
        if (!response.body)
            throw new SemanticSmokeError('invalid_response', 'Smoke response has no body');
        const reader = response.body.getReader(), parts = [];
        const cancel = () => { void reader.cancel().catch(() => {}); };
        signal.addEventListener('abort', cancel, { once: true });
        let bytes = 0;
        try {
            signal.throwIfAborted();
            while (true) {
                const { done, value } = await reader.read();
                signal.throwIfAborted();
                if (done)
                    break;
                bytes += value.byteLength;
                if (bytes > maxBytes)
                    throw new SemanticSmokeError('response_too_large', 'Smoke response exceeds its bound');
                parts.push(value);
            }
        }
        catch (error) {
            cancel();
            throw error;
        }
        finally {
            signal.removeEventListener('abort', cancel);
            reader.releaseLock();
        }
        return { response, bytes: Buffer.concat(parts) };
    }
    const expected = { ready: true, environment, codeRevision: revision, configSha256, contractSha256, capability: plan.capability,
        ...(partitioned ? { partitionContract: 'restored-corpus-32-v1', partitionCount: 32, corpusReadOnly: true,
            reviewedDraftSha256: draft?.reviewSha256, reviewedBatchSha256: reviewedBatch?.sha256,
            reviewedInventorySha256: reviewedBatch?.inventorySha256 } : {}) };

    async function readiness(phase, opening = false) {
        const started = now();
        const elapsed = () => now() - started;
        let attempts = 0;
        const failure = (reason, fields = [], httpStatus) =>
            new ReleaseReadinessError(phase, reason, fields, attempts, Math.floor(elapsed()), httpStatus);

        while (true) {
            const remaining = Math.floor(readinessWindowMs - elapsed());
            if (remaining <= 0) throw failure('deadline_exceeded');
            const signal = AbortSignal.timeout(remaining);
            let state;
            attempts++;
            try {
                const { bytes } = await request('/admin/release-readiness', undefined, undefined, signal);
                state = JSON.parse(bytes.toString('utf8'));
            } catch (error) {
                if (signal.aborted || elapsed() >= readinessWindowMs) throw failure('deadline_exceeded');
                if (error instanceof SemanticSmokeError) throw failure(error.reason, [], error.httpStatus);
                throw failure(error instanceof SyntaxError ? 'invalid_response' : 'request_failure');
            }
            if (elapsed() >= readinessWindowMs) throw failure('deadline_exceeded');
            if (!state || typeof state !== 'object' || Array.isArray(state))
                throw failure('invalid_response');

            const fields = Object.keys(expected).filter(field => state[field] !== expected[field]);
            if (!Number.isSafeInteger(state.corpusRevision) || state.corpusRevision < 0)
                fields.push('corpusRevision');
            if (!fields.length) return { state, attempts, elapsedMs: Math.floor(elapsed()) };
            if (!opening || fields.length !== 1 || fields[0] !== 'codeRevision' ||
                !/^[a-f0-9]{40}$/.test(previousRevision ?? '') || state.codeRevision !== previousRevision)
                throw failure('mismatch', fields);
            if (attempts >= maxOpeningReads) throw failure('previous_revision_still_serving', fields);
            if (elapsed() + readinessIntervalMs >= readinessWindowMs) throw failure('deadline_exceeded', fields);
            await wait(readinessIntervalMs);
        }
    }
    const { state: before } = await readiness('opening_readiness', true);
    const checks = { readiness: true, positive: 0, negative: 0, filtered: 0, source: 0 };
    for (const row of plan.cases) {
        const { bytes } = await request('/search', { query: row.query, filters: row.filters, limit: 10,...(partitioned?{corpusMode:plan.corpusMode}:{}) });
        const body = JSON.parse(bytes.toString('utf8'));
        if (!Array.isArray(body.results) || body.corpusRevision !== String(before.corpusRevision))
            throw new SemanticSmokeError('search_contract', 'Search contract or corpus revision changed');
        const trusted=plan.version===4?row.expectedTrustedDocumentIds:draft?[draft.documentId]:[];
        if(partitioned&&body.results.some(result=>result.corpusTier!==(trusted.includes(result.documentId)?'trusted':'provisional')))
            throw new SemanticSmokeError('search_tiers', 'Restored smoke requires truthful provisional result labels and exact reviewed result labels');
        const actual = [...new Set(body.results.map(result => result.documentId))].sort(), expected = [...new Set(row.expectedDocumentIds)].sort();
        if (JSON.stringify(actual) !== JSON.stringify(expected))
            throw new SemanticSmokeError('search_identity', 'Search semantic smoke identity mismatch');
        checks[row.category]++;
    }
    for (const source of plan.sources) {
        const { response, bytes } = await request('/source/' + encodeURIComponent(source.documentId), undefined, 16 * 1024 * 1024);
        if (response.headers.has('x-beedle-source-fallback') || createHash('sha256').update(bytes).digest('hex') !== source.sha256)
            throw new SemanticSmokeError('source_bytes', 'Original source smoke failed');
        checks.source++;
    }
    for(const document of plan.version===4?plan.reviewedDocuments:draft?[draft]:[]){
        const {bytes}=await request('/search',{query:document.searchQuery,filters:{approvedOnly:true,documentIds:[document.documentId]},
            limit:10,corpusMode:'trusted_only'});
        const body=JSON.parse(bytes.toString('utf8'));
        if(body.corpusRevision!==String(before.corpusRevision)||!Array.isArray(body.results)||!body.results.length||
            body.results.some(result=>result.documentId!==document.documentId||result.corpusTier!=='trusted'))
            throw new SemanticSmokeError('reviewed_search', 'Reviewed draft is absent from trusted preview search or its exact filter escaped');
        const original=await request('/source/'+encodeURIComponent(document.documentId),undefined,512*1024);
        if(original.response.headers.has('x-beedle-source-fallback')||createHash('sha256').update(original.bytes).digest('hex')!==document.sourceSha256)
            throw new SemanticSmokeError('reviewed_source_bytes', 'Reviewed draft original source smoke failed');
        if(draft)checks.reviewedDraft=true;
        else checks.reviewedBatch=(checks.reviewedBatch??0)+1;
    }
    const after = await readiness('closing_readiness');
    if (after.state.corpusRevision !== before.corpusRevision)
        throw new ReleaseReadinessError('closing_readiness', 'corpus_revision_changed', ['corpusRevision'], after.attempts, after.elapsedMs);
    return { version: 1, passed: true, environment, codeRevision: revision, configSha256, contractSha256, capability: plan.capability, corpusRevision: before.corpusRevision, checks, completedAt: new Date().toISOString(),
      ...(partitioned?{partitionContract:before.partitionContract,partitionCount:32,corpusReadOnly:true,publicationPolicy:plan.publicationPolicy}:{}),
      ...(draft?{reviewedDraftSha256:draft.reviewSha256}:{}),
      ...(reviewedBatch?{reviewedBatchSha256:reviewedBatch.sha256,reviewedInventorySha256:reviewedBatch.inventorySha256}:{}) };
}
