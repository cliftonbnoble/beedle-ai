import { createHash } from 'node:crypto';
import { fixtureTransport, origin as previewApi, page as previewPage } from './helpers/preview-service.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import { assertAssistantPreview, publicAssistantCanary, publicAssistantSmoke } from '../scripts/lib/public-assistant-smoke.mjs';

const apiOrigin = 'https://api.example.com';
const pageOrigin = 'https://preview.example.com';
const chatPath = '/api/assistant/chat';
const documentId = 'doc-canary';
const sourcePath = '/source/' + documentId;
const source = 'published original canary bytes';
const sha256 = createHash('sha256').update(source).digest('hex');
const plan = {
    version: 2, capability: 'lexical_only', corpusMode: 'trusted_plus_provisional', publicationPolicy: 'unreviewed-provisional-v1',
    cases: [
        { id: 'positive', category: 'positive', query: 'repair notice', filters: { approvedOnly: false }, expectedDocumentIds: ['doc-other'] },
        { id: 'negative', category: 'negative', query: 'no matches', filters: { approvedOnly: false }, expectedDocumentIds: [] },
        { id: 'filtered', category: 'filtered', query: 'repair notice', filters: { approvedOnly: false, documentIds: [documentId] }, expectedDocumentIds: [documentId] }
    ],
    sources: [{ documentId, sha256 }]
};

function fixture(api = apiOrigin, pages = pageOrigin) {
    const canary = publicAssistantCanary(plan);
    const calls = [];
    const result = {
        answer: 'The notice was received.', evidenceStatus: 'unverified_claims', model: 'openai/gpt-5-mini',
        fallbackReason: null, evidenceCorpusRevision: '7',
        citations: [{ documentId, sourceLink: api + sourcePath, corpusTier: 'provisional' }],
        claims: [{ evidence: [{ documentId, occurrenceVerified: true, quote: 'The notice was received', excerpt: 'The notice was received.' }] }]
    };
    const cors = { 'Access-Control-Allow-Origin': pages };
    const options = { apiOrigin:api, pageOrigin:pages, corpusRevision: 7, canary, fetchImpl: async (url, request) => {
        const headers = new Headers(request.headers);
        assert.equal(request.redirect, 'manual');
        assert.equal(request.credentials, 'omit');
        assert.equal(headers.get('User-Agent'), 'Beedle-Release-Smoke/1.0');
        assert.equal(headers.has('authorization'), false);
        assert.equal(headers.has('cookie'), false);
        const method = request.method ?? 'GET';
        const body = request.body && JSON.parse(request.body);
        calls.push([url.pathname, method, headers, body]);
        if (url.pathname === '/ingest/upload') return new Response(null, { status: 404 });
        if (url.pathname === '/ingest/decision-upload') return new Response(null, { status: 503 });
        if (url.pathname === sourcePath) return new Response(source);
        if (method === 'OPTIONS') return new Response(null, { status: 204, headers: { ...cors,
            'Access-Control-Allow-Methods': 'GET,POST,OPTIONS', 'Access-Control-Allow-Headers': 'Content-Type, X-Beedle-Assistant' } });
        if (method !== 'POST') return new Response(null, { status: 404 });
        if (headers.get('Origin') !== pages) return new Response(null, { status: 403 });
        if (headers.get('X-Beedle-Assistant') !== '1') return new Response(null, { status: 403, headers: cors });
        return Response.json(result, { headers: { ...cors, 'Cache-Control': 'private, no-store' } });
    } };
    return { canary, calls, result, options };
}

test('private transport preserves eight Assistant requests, negative controls, citation and exact original', async () => {
    const { calls, options } = fixture(previewApi, previewPage);
    const t = await fixtureTransport(options.fetchImpl);
    assert.deepEqual(await publicAssistantSmoke({ ...options, fetchImpl:t.fetchImpl }), {version:1,passed:true});
    await t.confirm();
    assert.equal(calls.length,8);
    assert.deepEqual(calls.slice(4,6).map(call=>call[3]),[{},{}]);
});

test('protected Assistant release verifies anonymous chat and its source using the existing public smoke plan', async () => {
    const { canary, calls, options } = fixture();
    assert.deepEqual(canary, { documentId, sha256, question: 'Has the Board addressed cases involving repair notice?' });
    assert.deepEqual(await publicAssistantSmoke(options), { version: 1, passed: true });
    assert.deepEqual(calls.map(([route, method]) => [route, method]), [
        [chatPath, 'OPTIONS'], [chatPath, 'GET'], [chatPath, 'POST'], [chatPath, 'POST'],
        ['/ingest/upload', 'POST'], ['/ingest/decision-upload', 'POST'], [chatPath, 'POST'], [sourcePath, 'GET']
    ]);
    assert.equal(calls[0][2].get('Access-Control-Request-Headers'), 'content-type, x-beedle-assistant');
    assert.ok(calls[2][2].get('Origin') !== pageOrigin);
    assert.equal(calls[3][2].get('X-Beedle-Assistant'), null);
    assert.deepEqual(calls.filter(call => call[3]?.messages).map(call => call[3]), [
        { messages: [{ role: 'user', content: canary.question }], filters: { documentIds: [documentId] }, limit: 1 }
    ]);
});

test('public Assistant smoke rejects wrong or fallback citations and suppresses response contents', async () => {
    for (const [phase, change] of [
        ['cited_model_answer', result => { result.fallbackReason = 'PRIVATE_EXCERPT'; }],
        ['corpus_revision_mismatch', result => { result.evidenceCorpusRevision = '8'; }],
        ['citation_link', result => { result.citations[0].sourceLink = 'https://foreign.example/PRIVATE_EXCERPT'; }],
        ['claim_evidence', result => { result.claims[0].evidence[0].documentId = 'PRIVATE_EXCERPT'; }]
    ]) {
        const { result, options, calls } = fixture();
        change(result);
        await assert.rejects(() => publicAssistantSmoke(options), error => error.message.includes(phase) && !error.message.includes('PRIVATE_EXCERPT'));
        assert.ok(calls.every(([route]) => route !== sourcePath));
    }
    await assert.rejects(() => publicAssistantSmoke({ ...fixture().options, canary: { ...publicAssistantCanary(plan), sha256: '0'.repeat(64) } }), /original_digest/);
});

test('the released named-case smoke plan asks about a procedural notice', () => {
    const namedPlan = structuredClone(plan);
    for (const query of ['L12345-CORRECTED-DECISION', '"L12345-CORRECTED-DECISION"']) {
        namedPlan.cases[2].query = query;
        assert.deepEqual(publicAssistantCanary(namedPlan), {
            documentId, sha256, question: 'What notice did L12345-CORRECTED-DECISION describe?', fact: 'notice'
        });
    }
});

test('procedural notice smoke requires an affirmative cited model result and reports abstention safely', async () => {
    const canary = { ...publicAssistantCanary(plan), fact: 'notice' };
    assert.deepEqual(await publicAssistantSmoke({ ...fixture().options, canary }), { version: 1, passed: true });

    const abstention = fixture();
    Object.assign(abstention.result, { answer: 'PRIVATE_BODY', evidenceStatus: 'no_evidence', claims: [], citations: [], fallbackReason: 'no_evidence' });
    await assert.rejects(() => publicAssistantSmoke({ ...abstention.options, canary }), error =>
        /model_abstained, model=openai\/gpt-5-mini, fallback=no_evidence.*procedural notice canary/.test(error.message) && !error.message.includes('PRIVATE_BODY'));
    assert.ok(abstention.calls.every(([route]) => route !== sourcePath));

    const unrelated = fixture();
    Object.assign(unrelated.result.claims[0].evidence[0], { quote: 'The hearing took place.', excerpt: 'The hearing took place.' });
    await assert.rejects(() => publicAssistantSmoke({ ...unrelated.options, canary }), /notice_evidence_missing.*procedural notice canary/);
    assert.ok(unrelated.calls.every(([route]) => route !== sourcePath));
});

test('protected release can recheck a temporarily unavailable model without accepting its fallback', async () => {
    const { result, options, calls } = fixture();
    const modelAnswer = structuredClone(result);
    Object.assign(result, { model: 'grounded-extractive-fallback', evidenceStatus: 'retrieved_excerpts', fallbackReason: 'model_unavailable' });
    let rechecks = 0;
    const recheckDeployment = async () => {
        rechecks++;
        assert.ok(calls.every(([route]) => route !== sourcePath));
        if (rechecks === 2) Object.assign(result, modelAnswer);
    };
    assert.deepEqual(await publicAssistantSmoke({ ...options, recheckDeployment }), { version: 1, passed: true });
    assert.equal(rechecks, 2);
    assert.equal(calls.filter(call => call[3]?.messages).length, 3);
    assert.equal(calls.filter(([route]) => route === sourcePath).length, 1);
});

test('rechecks stop on persistent unavailability, a displaced deployment or different evidence', async () => {
    for (const { changes, recheckError, attempts, reason } of [
        { changes: {}, attempts: 3, reason: /model_unavailable/ },
        { changes: {}, recheckError: true, attempts: 1, reason: /Deployment changed/ },
        { changes: { evidenceCorpusRevision: '8' }, attempts: 1, reason: /model_unavailable/ },
        { changes: { fallbackReason: 'provider_rejected' }, attempts: 1, reason: /provider_rejected/ },
    ]) {
        const { result, options, calls } = fixture();
        Object.assign(result, { model: 'grounded-extractive-fallback', evidenceStatus: 'retrieved_excerpts',
            fallbackReason: 'model_unavailable', ...changes });
        let rechecks = 0;
        const recheckDeployment = async () => {
            rechecks++;
            if (recheckError) throw new Error('Deployment changed');
        };
        await assert.rejects(() => publicAssistantSmoke({ ...options, recheckDeployment }), reason);
        assert.equal(rechecks, recheckError ? 1 : attempts - 1);
        assert.equal(calls.filter(call => call[3]?.messages).length, attempts);
        assert.ok(calls.every(([route]) => route !== sourcePath));
    }
});

test('release preview proof requires the exact protected commit and successful public smoke', () => {
    const revision = 'b'.repeat(40);
    const proof = { passed: true, environment: 'preview', revision, documents: 68, publicAssistant: { version: 1, passed: true } };
    assert.doesNotThrow(() => assertAssistantPreview(proof, revision));
    assert.throws(() => assertAssistantPreview(proof, 'a'.repeat(40)), /Matching protected Assistant preview/);
    assert.throws(() => assertAssistantPreview({ ...proof, publicAssistant: undefined }, revision), /public cited chat smoke/);
});
