import { z } from 'zod';
import { createHash } from 'node:crypto';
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
export async function semanticSmoke({ apiBase, environment, revision, configSha256, contractSha256, plan, reviewedBatch, fetchImpl = fetch }) {
    plan = readSmokePlan(plan);
    await assertReviewedBatchPlan(plan,reviewedBatch);
    const partitioned=plan.version!==1;
    const draft=plan.version===3?plan.reviewedDraft:null;
    const url = new URL(apiBase);
    if (url.username || url.password || url.search || url.hash || url.pathname !== '/' || (!['127.0.0.1', 'localhost', '[::1]'].includes(url.hostname) && url.protocol !== 'https:'))
        throw new Error('An explicit API origin is required');
    async function request(route, body, maxBytes = 2 * 1024 * 1024) {
        const headers = { 'user-agent': 'Beedle-Release-Smoke/1.0' };
        if (body !== undefined)
            headers['content-type'] = 'application/json';
        const response = await fetchImpl(new URL(route, url), { method: body === undefined ? 'GET' : 'POST', headers, body: body === undefined ? undefined : JSON.stringify(body), redirect: 'error', signal: AbortSignal.timeout(45000) });
        if (!response.ok){await response.body?.cancel().catch(()=>{});throw new Error('Semantic smoke HTTP failure: ' + response.status);}
        const reader = response.body.getReader(), parts = [];
        let bytes = 0;
        try {
            while (true) {
                const { done, value } = await reader.read();
                if (done)
                    break;
                bytes += value.byteLength;
                if (bytes > maxBytes)
                    throw new Error('Smoke response exceeds its bound');
                parts.push(value);
            }
        }
        catch (error) {
            await reader.cancel().catch(() => { });
            throw error;
        }
        return { response, bytes: Buffer.concat(parts) };
    }
    async function readiness() { const { bytes } = await request('/admin/release-readiness'); const state = JSON.parse(bytes.toString('utf8')); if (!state.ready || state.environment !== environment || state.codeRevision !== revision || state.configSha256 !== configSha256 || state.contractSha256 !== contractSha256 || state.capability !== plan.capability ||
      (partitioned&&(state.partitionContract!=='restored-corpus-32-v1'||state.partitionCount!==32||state.corpusReadOnly!==true||
        state.reviewedDraftSha256!==(draft?.reviewSha256)||state.reviewedBatchSha256!==reviewedBatch?.sha256||
        state.reviewedInventorySha256!==reviewedBatch?.inventorySha256)))
        throw new Error('Candidate identity, schema, backfill or capability mismatch'); return state; }
    const before = await readiness(), checks = { readiness: true, positive: 0, negative: 0, filtered: 0, source: 0 };
    for (const row of plan.cases) {
        const { bytes } = await request('/search', { query: row.query, filters: row.filters, limit: 10,...(partitioned?{corpusMode:plan.corpusMode}:{}) });
        const body = JSON.parse(bytes.toString('utf8'));
        if (!Array.isArray(body.results) || body.corpusRevision !== String(before.corpusRevision))
            throw new Error('Search contract or corpus revision changed');
        const trusted=plan.version===4?row.expectedTrustedDocumentIds:draft?[draft.documentId]:[];
        if(partitioned&&body.results.some(result=>result.corpusTier!==(trusted.includes(result.documentId)?'trusted':'provisional')))
            throw Error('Restored smoke requires truthful provisional result labels and exact reviewed result labels');
        const actual = [...new Set(body.results.map(result => result.documentId))].sort(), expected = [...new Set(row.expectedDocumentIds)].sort();
        if (JSON.stringify(actual) !== JSON.stringify(expected))
            throw new Error('Search semantic smoke identity mismatch');
        checks[row.category]++;
    }
    for (const source of plan.sources) {
        const { response, bytes } = await request('/source/' + encodeURIComponent(source.documentId), undefined, 16 * 1024 * 1024);
        if (response.headers.has('x-beedle-source-fallback') || createHash('sha256').update(bytes).digest('hex') !== source.sha256)
            throw new Error('Original source smoke failed');
        checks.source++;
    }
    for(const document of plan.version===4?plan.reviewedDocuments:draft?[draft]:[]){
        const {bytes}=await request('/search',{query:document.searchQuery,filters:{approvedOnly:true,documentIds:[document.documentId]},
            limit:10,corpusMode:'trusted_only'});
        const body=JSON.parse(bytes.toString('utf8'));
        if(body.corpusRevision!==String(before.corpusRevision)||!Array.isArray(body.results)||!body.results.length||
            body.results.some(result=>result.documentId!==document.documentId||result.corpusTier!=='trusted'))
            throw Error('Reviewed draft is absent from trusted preview search or its exact filter escaped');
        const original=await request('/source/'+encodeURIComponent(document.documentId),undefined,512*1024);
        if(original.response.headers.has('x-beedle-source-fallback')||createHash('sha256').update(original.bytes).digest('hex')!==document.sourceSha256)
            throw Error('Reviewed draft original source smoke failed');
        if(draft)checks.reviewedDraft=true;
        else checks.reviewedBatch=(checks.reviewedBatch??0)+1;
    }
    const after = await readiness();
    if (after.corpusRevision !== before.corpusRevision)
        throw new Error('Corpus changed across smoke checks; repeat on a stable snapshot');
    return { version: 1, passed: true, environment, codeRevision: revision, configSha256, contractSha256, capability: plan.capability, corpusRevision: before.corpusRevision, checks, completedAt: new Date().toISOString(),
      ...(partitioned?{partitionContract:before.partitionContract,partitionCount:32,corpusReadOnly:true,publicationPolicy:plan.publicationPolicy}:{}),
      ...(draft?{reviewedDraftSha256:draft.reviewSha256}:{}),
      ...(reviewedBatch?{reviewedBatchSha256:reviewedBatch.sha256,reviewedInventorySha256:reviewedBatch.inventorySha256}:{}) };
}
