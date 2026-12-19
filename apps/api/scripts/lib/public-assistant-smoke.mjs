import { createHash } from 'node:crypto';
import { lstatSync, readFileSync } from 'node:fs';
import { readSmokePlan } from './release-smoke.mjs';

const chatPath = '/api/assistant/chat';
const allowedModels = new Set(['openai/gpt-5-mini', 'google/gemini-3.5-flash']);
const reportedModels = new Set([...allowedModels, 'grounded-extractive-fallback', 'deterministic-clarification', 'deterministic-order-schedule']);
const reportedFallbacks = new Set(['no_evidence', 'no_complete_quotation', 'clarification_required', 'compute_limited', 'budget_unavailable',
    'unconfigured', 'model_unavailable', 'timeout', 'cancelled', 'response_too_large', 'invalid_response', 'truncated', 'provider_rejected',
    'provider_rate_limited', 'network_failure', 'invalid_claim_structure', 'unknown_evidence_id', 'quote_not_in_evidence',
    'claim_not_related_to_quotes', 'possible_contradiction', 'provision_not_in_quotes', 'unmatched_number_or_provision']);
const marker = 'X-Beedle-Assistant';
const decisionCitation = /^(?:[LT]\d{5,9}|M\d{3}-\d{2}[A-Z]?)(?:-[A-Z][A-Z0-9]*)*(?:\/[A-Z][A-Z0-9]*)?$/i;
const notice = /\bnotices?\b/i;
const noticeCanaryReview = 'Check this release’s procedural notice canary against its verified original.';

function requireCheck(ok, check, status) {
    if (!ok) throw new Error(`Public Assistant smoke failed (${check}${status === undefined ? '' : `, HTTP ${status}`})`);
}

function requireResponse(response, ok, phase) {
    if (!ok) void response.body?.cancel().catch(() => {});
    requireCheck(ok, phase, response.status);
}

export function readPublicAssistantCanary(file) {
    const details = lstatSync(file);
    requireCheck(details.isFile() && (details.mode & 0o077) === 0 && details.size <= 256 * 1024, 'private_plan');
    try {
        return publicAssistantCanary(JSON.parse(readFileSync(file, 'utf8')));
    } catch {
        throw new Error('Public Assistant smoke needs a published search canary with a verified original source.');
    }
}

export function publicAssistantCanary(plan) {
    plan = readSmokePlan(plan);
    for (const row of plan.cases) {
        const source = plan.sources.find(({ documentId }) => row.expectedDocumentIds.includes(documentId));
        if (source) {
            const topic = row.query.trim().replace(/[?.!]+$/, '');
            if ((topic.match(/[\p{L}\p{N}]/gu)?.length ?? 0) >= 3) {
                const citation = topic.replace(/^"(.+)"$/, '$1');
                // The released named-case canary is a procedural document that describes a notice.
                // Ask about a fact in the document so an honest abstention on its merits stays a failure.
                if (decisionCitation.test(citation)) return { ...source, question: `What notice did ${citation} describe?`, fact: 'notice' };
                return { ...source, question: `Has the Board addressed cases involving ${topic}?` };
            }
        }
    }
    throw new Error('No shared public search and source canary');
}

export function assertAssistantPreview(proof, revision) {
    if (proof?.passed !== true || proof.environment !== 'preview' || proof.revision !== revision || proof.documents !== 68 ||
        proof.publicAssistant?.passed !== true || proof.publicAssistant.version !== 1) {
        throw new Error('Matching protected Assistant preview and public cited chat smoke required');
    }
}

function requireCitedModel(result, corpusRevision, fact) {
    requireCheck(result && typeof result === 'object' && !Array.isArray(result), 'chat_shape');
    if (result.evidenceStatus !== 'unverified_claims' || result.fallbackReason !== null || !allowedModels.has(result.model) ||
        typeof result.answer !== 'string' || !result.answer.trim() || !Array.isArray(result.claims) || result.claims.length === 0) {
        const model = reportedModels.has(result.model) ? result.model : 'unknown';
        const fallback = result.fallbackReason === null ? 'none' : reportedFallbacks.has(result.fallbackReason) ? result.fallbackReason : 'unknown';
        const abstained = allowedModels.has(model) && (fallback === 'no_evidence' || result.evidenceStatus === 'no_evidence');
        const reason = abstained ? 'model_abstained' : fallback !== 'none' ? 'model_fallback' : 'invalid_model_answer';
        const hint = abstained && fact === 'notice' ? ` ${noticeCanaryReview}` : '';
        throw new Error(`Public Assistant smoke failed (cited_model_answer, ${reason}, model=${model}, fallback=${fallback}).${hint}`);
    }
    requireCheck(result.evidenceCorpusRevision === String(corpusRevision), 'corpus_revision_mismatch');
}

async function readBounded(response, signal, maxBytes, phase, consume) {
    const reader = response.body?.getReader();
    requireCheck(reader, phase);
    const cancel = () => { void reader.cancel().catch(() => {}); };
    signal.addEventListener('abort', cancel, { once: true });
    let total = 0;
    try {
        while (true) {
            signal.throwIfAborted();
            const { done, value } = await reader.read();
            signal.throwIfAborted();
            if (done) break;
            total += value.byteLength;
            if (total > maxBytes) throw new Error('Body exceeds bound');
            consume(value);
        }
    } catch {
        cancel();
        throw new Error(`Public Assistant smoke failed (${phase})`);
    } finally {
        signal.removeEventListener('abort', cancel);
        reader.releaseLock();
    }
}

export async function publicAssistantSmoke({ apiOrigin, pageOrigin, corpusRevision, canary, fetchImpl = fetch, recheckDeployment }) {
    async function request(path, phase, init, timeout = 15_000) {
        const signal = AbortSignal.timeout(timeout);
        const headers = new Headers(init.headers);
        headers.set('User-Agent', 'Beedle-Release-Smoke/1.0');
        try {
            const response = await fetchImpl(new URL(path, apiOrigin), { ...init, credentials: 'omit', redirect: 'manual', signal, headers });
            return { response, signal };
        } catch {
            throw new Error(`Public Assistant smoke failed (${phase})`);
        }
    }

    const expectedOrigin = { Origin: pageOrigin };
    const marked = { ...expectedOrigin, [marker]: '1', 'Content-Type': 'application/json' };
    const invalidPost = { method: 'POST', body: '{}' };
    const { response: preflight } = await request(chatPath, 'cors_preflight', { method: 'OPTIONS', headers: {
        ...expectedOrigin, 'Access-Control-Request-Method': 'POST', 'Access-Control-Request-Headers': 'content-type, x-beedle-assistant'
    } });
    requireResponse(preflight, preflight.status === 204 && preflight.headers.get('access-control-allow-origin') === pageOrigin &&
        preflight.headers.get('access-control-allow-methods')?.split(/,\s*/).includes('POST') &&
        ['content-type', 'x-beedle-assistant'].every(header => preflight.headers.get('access-control-allow-headers')?.toLowerCase().split(/,\s*/).includes(header)),
    'cors_preflight');

    async function reject(path, phase, init, status, noCors = false) {
        const { response } = await request(path, phase, init);
        void response.body?.cancel().catch(() => {});
        requireCheck(response.status === status && !response.headers.has('location') &&
            (!noCors || !response.headers.has('access-control-allow-origin')), phase, response.status);
    }

    // Invalid JSON payloads cannot spend model credits even if a boundary fails.
    await reject(chatPath, 'chat_method', { headers: expectedOrigin }, 404);
    await reject(chatPath, 'chat_origin', { ...invalidPost, headers: { ...marked, Origin: 'https://invalid.example' } }, 403, true);
    await reject(chatPath, 'chat_marker', { ...invalidPost, headers: { ...expectedOrigin, 'Content-Type': 'application/json' } }, 403);
    await reject('/ingest/upload', 'operator_upload_route', { ...invalidPost, headers: marked }, 404);
    await reject('/ingest/decision-upload', 'public_api_upload', { ...invalidPost, headers: marked }, 503);

    const chatRequest = { method: 'POST', headers: marked, body: JSON.stringify({
        messages: [{ role: 'user', content: canary.question }], filters: { documentIds: [canary.documentId] }, limit: 1
    }) };
    let result;
    for (let attempt = 1; attempt <= 3; attempt++) {
        const { response, signal } = await request(chatPath, 'chat_request', chatRequest, 45_000);
        requireResponse(response, response.status === 200 && response.headers.get('access-control-allow-origin') === pageOrigin &&
            response.headers.get('cache-control')?.split(/,\s*/).includes('no-store'), 'chat_response');
        const parts = [];
        await readBounded(response, signal, 128 * 1024, 'chat_body', data => parts.push(data));
        try {
            result = JSON.parse(Buffer.concat(parts).toString('utf8'));
        } catch {
            throw new Error('Public Assistant smoke failed (chat_json)');
        }
        const unavailable = result?.model === 'grounded-extractive-fallback' && result.fallbackReason === 'model_unavailable' &&
            ['retrieved_excerpts', 'no_evidence'].includes(result.evidenceStatus) && result.evidenceCorpusRevision === String(corpusRevision);
        if (!unavailable || !recheckDeployment || attempt === 3) break;
        await recheckDeployment();
    }
    const path = '/source/' + encodeURIComponent(canary.documentId);
    assertCanaryEvidence(result, corpusRevision, canary, new URL(path, apiOrigin).href);
    const original = await request(path, 'cited_original', { headers: expectedOrigin });
    requireResponse(original.response, original.response.status === 200 && !original.response.headers.has('x-beedle-source-fallback'), 'cited_original');
    const hash = createHash('sha256');
    await readBounded(original.response, original.signal, 16 * 1024 * 1024, 'original_body', data => hash.update(data));
    requireCheck(hash.digest('hex') === canary.sha256, 'original_digest');
    return { version: 1, passed: true };
}

export function assertCanaryEvidence(result, corpusRevision, canary, expectedSource) {
    requireCitedModel(result, corpusRevision, canary.fact);

    const citation = result.citations?.[0];
    requireCheck(Array.isArray(result.citations) && result.citations.length === 1 && citation?.documentId === canary.documentId &&
        citation.sourceLink === expectedSource && ['trusted', 'provisional'].includes(citation.corpusTier), 'citation_link');
    requireCheck(result.claims.every(claim =>
        Array.isArray(claim?.evidence) && claim.evidence.length > 0 && claim.evidence.every(span =>
            span?.documentId === canary.documentId && span.occurrenceVerified === true && typeof span.quote === 'string' && span.quote.trim() &&
            typeof span.excerpt === 'string' && span.excerpt.includes(span.quote))), 'claim_evidence');
    if (canary.fact === 'notice' && !result.claims.some(claim => claim.evidence.some(span => notice.test(span.quote)))) {
        throw new Error(`Public Assistant smoke failed (notice_evidence_missing). ${noticeCanaryReview}`);
    }
}
