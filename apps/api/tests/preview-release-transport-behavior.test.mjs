import assert from 'node:assert/strict';
import test from 'node:test';
import { readFileSync } from 'node:fs';
import { releaseTransport } from '../scripts/lib/preview-release-transport.mjs';
import { fixtureTransport, origin, page, client, challenge } from './helpers/preview-service.mjs';

const headers = { 'User-Agent':'Beedle-Release-Smoke/1.0' };
const marked = { ...headers, Origin:page, 'Content-Type':'application/json', 'X-Beedle-Assistant':'1' };
const fail = /Preview Access verification failed/;

test('production gets its original transport and refuses preview credentials', async () => {
    const send = () => assert.fail('no extra network calls');
    const live = 'https://beedle-api.clifton23.workers.dev';
    const transport = await releaseTransport('production',live,{},send);
    assert.equal(transport.fetchImpl,send);
    await transport.confirm();
    await assert.rejects(releaseTransport('production',live,{...client},send),fail);
    await assert.rejects(releaseTransport('preview',live,{...client},send),fail);
});
test('missing or malformed credentials stop before any request or deployment', async () => {
    let sends = 0;
    for (const env of [{}, {...client, BEEDLE_PREVIEW_CLIENT_ID:''}, {...client, BEEDLE_PREVIEW_CLIENT_SECRET:'bad'},
        {...client, BEEDLE_PREVIEW_CLIENT_SECRET:'unsafe\n'.repeat(8)}])
        await assert.rejects(releaseTransport('preview',origin,env,()=>{ sends++; }),fail);
    assert.equal(sends,0);
});
test('a public response, generic 403, wrong issuer, wrong hostname or cacheable redirect cannot release credentials',async()=>{
    for (const wrong of [Response.json({ok:true}),new Response('',{status:403}),challenge()]) {
        if (wrong.status === 302) {
            wrong.headers.set('cache-control','public, no-store');
        }
        let calls=0;
        await assert.rejects(releaseTransport('preview',origin,{...client},async(url,init)=>{
            calls++;
            assert.equal(new Headers(init.headers).has('CF-Access-Client-Secret'),false);
            return wrong;
        }),fail);
        assert.equal(calls,1);
    }
    for(const location of ['https://other.example/cdn-cgi/access/login/'+new URL(origin).hostname,
        'https://clifton23.cloudflareaccess.com/cdn-cgi/access/login/other.example']) {
        const wrong=challenge();
        wrong.headers.set('location',location);
        await assert.rejects(fixtureTransport(null,{anonymous:()=>wrong}),fail);
    }
});
test('authenticated health must be bounded, preview, read-only and served by the API',async()=>{
    for(const health of [()=>Response.json({ok:true,environment:'production',corpusReadOnly:true}),
        ()=>Response.json({ok:true,environment:'preview',corpusReadOnly:false}),
        ()=>Response.json({ok:true,environment:'preview',corpusReadOnly:true,pad:'x'.repeat(8192)}),
        ()=>new Response('<html>Login</html>'),()=>challenge()]) {
        await assert.rejects(fixtureTransport(null,{health}),fail);
    }
    let calls=0;
    await assert.rejects(releaseTransport('preview',origin,{...client},async()=>++calls<=7?challenge():
        Response.json({ok:true,environment:'preview',corpusReadOnly:true})),fail);
    assert.equal(calls,8);
});
test('no pass-through to unrelated destinations, private routes, cookies or upload payloads',async()=>{
    let requests=0;
    const {fetchImpl}=await fixtureTransport(()=>{ requests++;return new Response('unexpected'); });
    for(const path of ['/','/health','/source/a?b','/source/a#','/source/a%2Fb','/admin/dashboard','/admin/release-readiness?x=1',
        'https://other.example/source/a','https://someone@'+new URL(origin).hostname+'/source/a']) {
        await assert.rejects(fetchImpl(new URL(path,origin),{headers}),fail);
    }
    for(const k of ['Cookie','Authorization','CF-Access-Client-Secret','X-Forwarded-Host'])
        await assert.rejects(fetchImpl(origin+'/source/a',{headers:{...headers,[k]:'no'}}),fail);
    for(const path of ['/ingest/upload','/ingest/decision-upload','/admin/import']) {
        await assert.rejects(fetchImpl(origin+path,{method:'POST',headers:marked,body:'{"file":"sample"}'}),fail);
    }
    assert.equal(requests,0);
});
test('disallowed redirects, generic denials and transport messages cannot masquerade as application smoke',async()=>{
    for(const handler of [()=>challenge(),()=>new Response('denied',{status:403,headers:{'Content-Type':'text/html'}}),
        ()=>{ throw new Error(client.BEEDLE_PREVIEW_CLIENT_SECRET); }]){
        const {fetchImpl}=await fixtureTransport(handler);
        await assert.rejects(fetchImpl(origin+'/source/test',{headers}),e=>fail.test(e.message)&&!e.message.includes('test-only-'));
    }
    let calls=0;
    const {fetchImpl}=await releaseTransport('preview',origin,{...client},async()=>{
        if(++calls<=7)return challenge();
        if(calls===8)return Response.json({ok:true,environment:'preview',corpusReadOnly:true},{headers:{'x-request-id':crypto.randomUUID()}});
        return new Response(null,{status:403});
    });
    await assert.rejects(fetchImpl(origin+'/api/assistant/chat',{method:'POST',headers:{...marked,Origin:'https://invalid.example'},body:'{}'}),fail);
});
test('a challenge on health alone does not release credentials for another path',async()=>{
    const paths=[];
    let credentials=0;
    await assert.rejects(releaseTransport('preview',origin,{...client},async (url,init)=>{
        paths.push(url.pathname);
        if(new Headers(init.headers).has('CF-Access-Client-Secret')) credentials++;
        return url.pathname==='/api/assistant/chat'?new Response(null,{status:404}):challenge();
    }),fail);
    assert.equal(credentials,0);
    assert.deepEqual(paths,['/health','/admin/release-readiness','/source/preview-probe','/search','/api/assistant/chat']);
});
test('a reopened edge after a successful preflight fails the final check',async()=>{
    let reopened=false;
    const t=await fixtureTransport(null,{anonymous:path=> reopened && path==='/search'?Response.json({ok:true}):challenge()});
    reopened=true;
    await assert.rejects(t.confirm(),fail);
});
test('only two protected preview steps receive credentials and both confirm before activation',()=>{
    const workflow=readFileSync(new URL('../../../.github/workflows/deploy-api.yml',import.meta.url),'utf8');
    const steps=workflow.split('      - name: ').filter(step=>step.includes('BEEDLE_PREVIEW_CLIENT_'));
    assert.equal(steps.length,2);
    assert.ok(steps[0].includes('pnpm deploy:preview') && steps[1].includes('deploy:assistant-portal'));
    for(const step of steps) for(const key of Object.keys(client))
        assert.ok(step.includes("inputs.target == 'preview' && secrets."+key+" || ''"));
    for (const [file,trigger] of [['deploy-environment',"runWrangler(['deploy', '--env', environment, '--var'"],['deploy-assistant-portal','const activation=await cf']]) {
        const src=readFileSync(new URL('../scripts/'+file+'.mjs',import.meta.url),'utf8');
        const at=src.indexOf(trigger);
        assert.ok(src.indexOf('await releaseTransport(')>0 && src.indexOf('await releaseTransport(')<src.indexOf('await transport.confirm()'));
        const check = src.indexOf('await transport.confirm()');
        assert.ok(check<at && src.lastIndexOf('await transport.confirm()')>check);
        if (file === 'deploy-assistant-portal') {
            const stable = src.indexOf('A release moved during preparation');
            assert.ok(check < stable && stable < at);
        }
        assert.match(src,/fetchImpl:\s*transport.fetchImpl/);
    }
});

test('the real preview router passes protected canary checks on 32 synthetic databases without changes', async t => {
    const { createPartitionFixture } = await import('./helpers/corpus-partitions.mjs');
    const { loadTs } = await import('./helpers/load-ts.mjs');
    const { publicAssistantSmoke } = await import('../scripts/lib/public-assistant-smoke.mjs');
    const { createHash } = await import('node:crypto');
    const worker = loadTs('src/index.ts').default;
    const fixture = await createPartitionFixture();
    t.after(() => fixture.close());
    const changes = () => fixture.stores.map(({sqlite}) => sqlite.prepare('SELECT total_changes() AS n').get().n);
    const baseline = changes();
    const bytes = Buffer.from('The tenant retained possession of the dwelling after a disputed notice. The possession claim was considered.');
    const limiter = { limit:async () => ({success:true}) };
    let answers = 0, downloads = 0;
    const env = {
        ...fixture.env, APP_ENV:'preview', DEPLOYMENT_READY:'true', VECTOR_NAMESPACE:'beedle-docs-preview',
        CORS_ALLOWED_ORIGINS:page, SOURCE_PROXY_BASE_URL:origin, TELEMETRY_SUCCESS_SAMPLE_RATE:'0',
        LLM_RATE_LIMIT:limiter, REVIEW_READ_RATE_LIMIT:limiter, SEARCH_RATE_LIMIT:limiter,
        SOURCE_BUCKET:{ async get(key) {
            assert.equal(key,'source');
            downloads++;
            return {body:bytes};
        } },
        ASSISTANT_MODEL:{ async completePublicAssistant(target, messages) {
            answers++;
            assert.equal(target,'preview');
            const {text, quoteId} = JSON.parse(messages[1].content).evidence[0].quotes[0];
            return {ok:true,result:{model:'openai/gpt-5-mini',content:JSON.stringify({claims:[{text,evidence:[{quoteId}]}]})}};
        } }
    };
    const statuses = [];
    const transport = await releaseTransport('preview',origin,{...client},async (url,init)=>{
        const headers = new Headers(init.headers);
        if (!headers.has('CF-Access-Client-Id')) return challenge();
        assert.equal(headers.get('CF-Access-Client-Secret'),client.BEEDLE_PREVIEW_CLIENT_SECRET);
        headers.delete('CF-Access-Client-Id');
        headers.delete('CF-Access-Client-Secret');
        const response = await worker.fetch(new Request(url,{...init,headers}),env,{});
        statuses.push(response.status);
        return response;
    });
    const canary = {documentId:fixture.ids[4],question:'disputed notice',sha256:createHash('sha256').update(bytes).digest('hex')};
    const corpusRevision = JSON.parse(env.CORPUS_PARTITIONS_JSON).partitions[0].revision;
    const report = await publicAssistantSmoke({apiOrigin:origin,pageOrigin:page,corpusRevision,canary,fetchImpl:transport.fetchImpl});
    assert.equal(report.passed,true);
    await transport.confirm();
    assert.deepEqual(statuses,[200,204,404,403,403,404,503,200,200,200]);
    assert.equal(answers,1);
    assert.equal(downloads,1);
    assert.deepEqual(changes(),baseline);
});
