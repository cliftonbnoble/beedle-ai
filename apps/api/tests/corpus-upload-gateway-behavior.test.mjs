import assert from 'node:assert/strict';
import test from 'node:test';
import { loadTs } from './helpers/load-ts.mjs';

const { default: gateway } = loadTs('src/corpus-upload-gateway.ts');
const origin = 'https://upload.example.test';
const access = (email = 'operator@example.test', aud = 'app-audience') => ({
    access: { aud, getIdentity: async () => ({ email }) },
});
const env = {
    UPLOAD_ORIGIN: origin,
    UPLOAD_ACCESS_AUD: 'app-audience',
    UPLOAD_OPERATOR_EMAIL: 'operator@example.test',
    UPLOADS_ENABLED: 'true',
    CORPUS_UPLOAD_INTAKE: { fetch() { assert.fail('Request must stop at the gateway'); } },
};
const upload = (headers = {}) => new Request(origin + '/ingest/decision-upload', {
    method: 'POST', body: 'fixture bytes', headers: { 'X-Beedle-Upload': '1', ...headers },
});

test('requires actual Access context for the exact application and allowed operator', async () => {
    for (const context of [{}, access('other@example.test'), access('operator@example.test','different-app')]) {
        const request = upload({ 'Cf-Access-Authenticated-User-Email': env.UPLOAD_OPERATOR_EMAIL });
        assert.equal((await gateway.fetch(request,env,context)).status,403);
    }
    assert.equal((await gateway.fetch(new Request(origin + '/ingest/session'),env,access())).status,204);
    assert.equal((await gateway.fetch(new Request(origin + '/ingest/session'),env,{
        access: { aud: env.UPLOAD_ACCESS_AUD, getIdentity: async () => { throw new Error('provider details'); } },
    })).status,503);
});

test('rejects unknown and cross-site requests and keeps paused storage unreachable', async () => {
    for (const request of [upload({Origin:'https://other.example.test'}), upload({'Sec-Fetch-Site':'same-site'}),
        upload({'X-Beedle-Upload':''})])
        assert.equal((await gateway.fetch(request,env,access())).status,403);
    assert.equal((await gateway.fetch(new Request(origin + '/admin/ingestion'),env,access())).status,404);
    assert.equal((await gateway.fetch(upload(),{...env,UPLOADS_ENABLED:'false'},access())).status,503);
});

test('forwards only intake headers and the original body, and disables caching', async () => {
    const request = upload({ Authorization: 'Bearer fixture', Cookie: 'fixture=test', 'Idempotency-Key':'fixture-key',
        'Content-Type':'multipart/form-data; boundary=fixture', 'Cf-Access-Jwt-Assertion':'fixture' });
    const result = await gateway.fetch(request,{...env,CORPUS_UPLOAD_INTAKE:{async fetch(forwarded) {
        assert.equal(forwarded.url,request.url);
        assert.equal(forwarded.method,request.method);
        assert.equal(forwarded.headers.get('idempotency-key'),'fixture-key');
        assert.equal(forwarded.headers.has('authorization'),false);
        assert.equal(forwarded.headers.has('cookie'),false);
        assert.equal(forwarded.headers.has('cf-access-jwt-assertion'),false);
        assert.equal(await forwarded.text(),'fixture bytes');
        return new Response('{"draft":true}',{status:201,headers:{'cache-control':'public'}});
    }}},access());
    assert.equal(result.status,201);
    assert.equal(result.headers.get('cache-control'),'private, no-store');
    assert.deepEqual(await result.json(),{draft:true});
});

test('serves owner-only upload and review pages without adding a publication endpoint', async () => {
    for (const path of ['/ingest/upload', '/ingest/review/' + 'a'.repeat(64)]) {
        const request = new Request(origin + path);
        assert.equal((await gateway.fetch(request,env,{})).status,403);
        const page = await gateway.fetch(request,env,access());
        assert.equal(page.status,200);
        assert.equal(page.headers.get('cache-control'),'private, no-store');
        assert.match(page.headers.get('content-security-policy'), /frame-ancestors 'none'/);
        const html = await page.text();
        assert.match(html, /Original text/);
        assert.match(html, /Extracted draft/);
        assert.match(html, /<input type="file"[^>]+ multiple /);
        assert.match(html, /aria-label="Upload queue"/);
        assert.doesNotThrow(() => new Function(html.match(/<script nonce="[^"]+">([\s\S]*?)<\/script>/)[1]));
    }
    assert.equal((await gateway.fetch(new Request(origin+'/ingest/requests/'+'a'.repeat(64)+'/publish',{
        method:'POST',headers:{'X-Beedle-Upload':'1'},
    }),env,access())).status,404);
});

test('approval requires the same-origin owner action and forwards only the authenticated reviewer', async () => {
    const path=origin+'/ingest/requests/'+'a'.repeat(64)+'/approval';
    const create=(headers={})=>new Request(path,{method:'POST',body:'{}',headers:{Origin:origin,'Sec-Fetch-Site':'same-origin',
        'X-Beedle-Review':'1','X-Beedle-Reviewer':'forged@example.test',...headers}});
    assert.equal((await gateway.fetch(create(),env,access())).status,404);
    const enabled={...env,CORPUS_DRAFT_APPROVALS:'true'};
    assert.equal((await gateway.fetch(create(),enabled,access('other@example.test'))).status,403);
    assert.equal((await gateway.fetch(create({Origin:'https://other.test'}),enabled,access())).status,403);
    assert.equal((await gateway.fetch(create({'Sec-Fetch-Site':'same-site'}),enabled,access())).status,403);
    const result=await gateway.fetch(create(),{...enabled,CORPUS_UPLOAD_INTAKE:{async fetch(request){
        assert.equal(request.headers.get('X-Beedle-Reviewer'),'operator@example.test');
        assert.equal(await request.text(),'{}');
        return new Response('{}',{status:200});
    }}},access());
    assert.equal(result.status,200);
});
