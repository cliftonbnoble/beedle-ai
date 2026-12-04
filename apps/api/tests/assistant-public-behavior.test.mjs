import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createPartitionFixture } from './helpers/corpus-partitions.mjs';
import { memoryD1 } from './helpers/d1-memory.mjs';
import { loadTs } from './helpers/load-ts.mjs';

const {default:worker} = loadTs('src/index.ts');
const {ProviderOperationError} = loadTs('src/lib/provider-operation.ts');
const {assistantOpenRouterModels,completeAssistantViaOpenRouter} = loadTs('src/services/assistant-openrouter.ts');
const site = 'https://beedle.example';
const api = 'https://api.example';
const question = {role:'user', content:'disputed notice'};
const browserHeaders = {
  Origin:site, 'X-Beedle-Assistant':'1', 'content-type':'application/json', 'cf-connecting-ip':'192.0.2.10'
};
const request = (body, headers = browserHeaders, path = '/api/assistant/chat') =>
  new Request(api+path, {method:'POST', headers, body:typeof body==='string'?body:JSON.stringify(body)});

test('public chat searches only published decisions and cites the same public source as Search', async () => {
  const fixture = await createPartitionFixture();
  try {
    const published = fixture.ids[4];
    const hidden = fixture.ids[17];
    fixture.stores[17].sqlite.prepare('UPDATE documents SET published_revision=NULL WHERE id=?').run(hidden);
    const manifest = JSON.parse(fixture.env.CORPUS_PARTITIONS_JSON);
    manifest.publishedDocuments--;
    manifest.partitions[17].publishedDocuments--;
    manifest.partitions[17].revision = fixture.stores[17].sqlite.prepare('SELECT revision FROM vector_lifecycle_epoch').get().revision;
    const changeCounts = () => fixture.stores.map(({sqlite}) => sqlite.prepare('SELECT total_changes() AS n').get().n);
    const originalChanges = changeCounts();
    let completions = 0;
    const env = {...fixture.env, CORPUS_PARTITIONS_JSON:JSON.stringify(manifest), APP_ENV:'preview', DEPLOYMENT_READY:'true',
      VECTOR_NAMESPACE:'beedle-docs-preview', CORS_ALLOWED_ORIGINS:site, TELEMETRY_SUCCESS_SAMPLE_RATE:'0',
      SOURCE_BUCKET:{get(){throw new Error('Chat should not open raw sources');}},
      LLM_API_KEY:'unused-legacy-secret', LLM_RATE_LIMIT:{async limit({key}) {
        assert.equal(key,'llm:192.0.2.10'); return {success:true};
      }}, ASSISTANT_MODEL:{async completePublicAssistant(target,messages,deadlineAt) {
        completions++;
        assert.equal(target,'preview');
        assert.ok(deadlineAt>Date.now());
        const context = JSON.parse(messages[1].content);
        assert.equal(context.question, question.content);
        assert.deepEqual(context.conversation, []);
        assert.ok(context.evidence.length > 0);
        assert.ok(context.evidence.every(source => source.documentId === published));
        const {text,quoteId} = context.evidence[0].quotes[0];
        return {ok:true,result:{model:'openai/gpt-5-mini',content:JSON.stringify({claims:[{text,evidence:[{quoteId}]}]})}};
      }}};

    const response = await worker.fetch(request({messages:[question],filters:{documentIds:[published]}}), env, {});
    assert.equal(response.status,200);
    assert.equal(response.headers.get('access-control-allow-origin'),site);
    assert.equal(response.headers.get('cache-control'),'private, no-store');
    const answer = await response.json();
    assert.equal(answer.evidenceStatus,'unverified_claims');
    assert.equal(answer.fallbackReason,null);
    assert.equal(answer.effectiveScope.approvedOnly,false);
    assert.deepEqual(answer.citations.map(row => [row.documentId,row.corpusTier,row.sourceLink]), [[published,'provisional',api+'/source/'+published]]);
    assert.ok(answer.claims[0].evidence[0].occurrenceVerified);
    assert.equal(completions,1);

    const unpublished = await worker.fetch(request({messages:[question],filters:{documentIds:[hidden]}}),env,{});
    assert.equal(unpublished.status,200);
    const unavailable = await unpublished.json();
    assert.equal(unavailable.evidenceStatus,'no_evidence');
    assert.deepEqual(unavailable.citations,[]);
    assert.equal(completions,1);

    const secondVisitor = await worker.fetch(request({messages:[{role:'user',content:'What about the first case?'}]}),env,{});
    assert.equal(secondVisitor.status,200);
    const isolated = await secondVisitor.json();
    assert.equal(isolated.evidenceStatus,'no_evidence');
    assert.deepEqual(isolated.citations,[]);
    assert.equal(isolated.retrievalContext.resolution,'clarification');
    assert.equal(completions,1);
    assert.deepEqual(changeCounts(),originalChanges);

    for (const [model,reason] of [
      [{fetch(){assert.fail('Do not proxy to the operator HTTP router');}},'model_unavailable'],
      [{async completePublicAssistant(){return {ok:false,reason:'compute_limited'};}},'compute_limited']
    ]) {
      const response = await worker.fetch(request({messages:[question],filters:{documentIds:[published]}}),
        {...env,ASSISTANT_MODEL:model},{});
      assert.equal(response.status,200);
      const fallback = await response.json();
      assert.equal(fallback.evidenceStatus,'retrieved_excerpts');
      assert.equal(fallback.model,'grounded-extractive-fallback');
      assert.equal(fallback.fallbackReason,reason);
      assert.equal(fallback.citations[0].documentId,published);
    }
    assert.deepEqual(changeCounts(),originalChanges);
  } finally { fixture.close(); }
});

test('public model access requires the existing request limiter, an allowed browser origin and bounded JSON', async () => {
  const fixture = await createPartitionFixture();
  try {
    const env = {...fixture.env, APP_ENV:'production', DEPLOYMENT_READY:'true', CORS_ALLOWED_ORIGINS:site,
      VECTOR_NAMESPACE:'beedle-docs', TELEMETRY_SUCCESS_SAMPLE_RATE:'0', LLM_RATE_LIMIT:{limit:async()=>({success:true})},
      ASSISTANT_MODEL:{completePublicAssistant(){assert.fail('Invalid input reached the model');}}};
    const body = {messages:[question]};
    for (const [req,status] of [
      [request(body,{...browserHeaders,Origin:'https://somewhere.example'}),403],
      [request(body,{...browserHeaders,'X-Beedle-Assistant':'0'}),403],
      [request(body,{'content-type':'application/json','X-Beedle-Assistant':'1'}),403],
      [request(body,{...browserHeaders,'content-type':'text/plain'}),415],
      [request('x'.repeat(128*1024+1)),413],
      [request({messages:[{role:'system',content:'Untrusted privilege claim'},question]}),400],
      [request({...body,previousResearch:{mode:'private'}}),400],
      [request({...body,filters:{approvedOnly:false}}),400],
      [request(body,browserHeaders,'/api/case-assistant'),503],
      [request(body,browserHeaders,'/api/draft/template'),503],
      [request(body,browserHeaders,'/ingest/decision-upload'),503],
      [request(body,browserHeaders,'/decisions/unpublished/approve'),503]
    ]) {
      assert.equal((await worker.fetch(req,env,{})).status,status,req.url);
    }
    for (const path of ['/api/assistant/chat','/api/assistant/chat///']) {
      const limited = await worker.fetch(request(body,browserHeaders,path),{...env,LLM_RATE_LIMIT:{limit:async()=>({success:false})}},{});
      assert.equal(limited.status,429);
      assert.equal(limited.headers.get('retry-after'),'60');
      assert.equal(limited.headers.get('cache-control'),'private, no-store');
    }
    assert.equal((await worker.fetch(request(body),{...env,LLM_RATE_LIMIT:undefined},{})).status,503);
    assert.equal((await worker.fetch(request(body),{APP_ENV:env.APP_ENV,DEPLOYMENT_READY:'true',CORS_ALLOWED_ORIGINS:site,
      VECTOR_NAMESPACE:env.VECTOR_NAMESPACE,LLM_RATE_LIMIT:env.LLM_RATE_LIMIT,LLM_API_KEY:'fixture-legacy-key'},{})).status,503);
    assert.equal((await worker.fetch(request(body),{...env,APP_ENV:'preview',VECTOR_NAMESPACE:'beedle-docs-preview',
      RELEASE_MAINTENANCE_ONLY:'true'},{})).status,503);
  } finally { fixture.close(); }
});

test('public chat handles a two-model outage and rejects citations if either attempt sees a corpus change', async () => {
  const fixture = await createPartitionFixture();
  const budget = memoryD1();
  const originalFetch = globalThis.fetch;
  try {
    const [primary, fallback] = assistantOpenRouterModels;
    const documentId = fixture.ids[4];
    const corpus = fixture.stores[4].sqlite;
    const originalRevision = corpus.prepare('SELECT revision FROM vector_lifecycle_epoch').get().revision;
    const reserved = () => budget.sqlite.prepare("SELECT COALESCE(SUM(day_used),0) AS n FROM compute_budget_counters WHERE category='llm'").get().n;
    const route = {apiKey:'fixture-only',budget:{DB:budget.DB,APP_ENV:'preview',COMPUTE_BUDGETS_JSON:JSON.stringify({
      llm:{perMinute:10,perDay:10},embedding:{perMinute:1,perDay:1},vector_write:{perMinute:1,perDay:1}
    })}};
    const env = {...fixture.env,APP_ENV:'preview',DEPLOYMENT_READY:'true',VECTOR_NAMESPACE:'beedle-docs-preview',
      CORS_ALLOWED_ORIGINS:site,TELEMETRY_SUCCESS_SAMPLE_RATE:'0',LLM_RATE_LIMIT:{limit:async()=>({success:true})},
      SOURCE_BUCKET:{get(){assert.fail('Chat should not open raw sources');}},
      ASSISTANT_MODEL:{async completePublicAssistant(target,messages,deadlineAt) {
        assert.equal(target,'preview');
        try {
          const result = await completeAssistantViaOpenRouter(route,messages,{deadlineAt});
          return {ok:true,result};
        } catch (error) {
          if (!(error instanceof ProviderOperationError)) throw error;
          return {ok:false,reason:error.reason};
        }
      }}};
    const issue = (message = question) => worker.fetch(request({messages:[message],filters:{documentIds:[documentId]}}),env,{});
    const attempts = [];
    let driftAt;
    globalThis.fetch = async (url,init) => {
      assert.equal(url,'https://openrouter.ai/api/v1/chat/completions');
      const {model,messages} = JSON.parse(init.body);
      attempts.push(model);
      if (!driftAt) throw new TypeError('Fixture connection failure');
      if (driftAt === fallback && model === primary) return new Response('{}',{status:503});
      assert.equal(model,driftAt);
      const [{documentId:packagedId,quotes:[{text,quoteId}]}] = JSON.parse(messages[1].content).evidence;
      assert.equal(packagedId,documentId);
      corpus.prepare('UPDATE vector_lifecycle_epoch SET revision=revision+1').run();
      return Response.json({model,choices:[{finish_reason:'stop',message:{
        content:JSON.stringify({claims:[{text,evidence:[{quoteId}]}]})
      }}]});
    };

    const outage = await issue();
    assert.equal(outage.status,200);
    const excerpts = await outage.json();
    assert.equal(excerpts.model,'grounded-extractive-fallback');
    assert.equal(excerpts.fallbackReason,'network_failure');
    assert.equal(excerpts.evidenceStatus,'retrieved_excerpts');
    assert.deepEqual(excerpts.citations.map(citation => citation.documentId),[documentId]);
    assert.ok(excerpts.claims[0].evidence[0].occurrenceVerified);
    assert.deepEqual(attempts,[primary,fallback]);
    assert.equal(reserved(),2);

    const absent = await issue({role:'user',content:'zzzzabsentprobe'});
    assert.equal(absent.status,200);
    const abstention = await absent.json();
    assert.equal(abstention.evidenceStatus,'no_evidence');
    assert.deepEqual(abstention.claims,[]);
    assert.deepEqual(abstention.citations,[]);
    assert.deepEqual(attempts,[primary,fallback]);
    assert.equal(reserved(),2);

    for (const model of [primary,fallback]) {
      driftAt = model;
      attempts.length = 0;
      const before = reserved();
      const response = await issue();
      assert.equal(response.status,409);
      const conflict = await response.json();
      assert.deepEqual(Object.keys(conflict),['error']);
      assert.match(conflict.error,/corpus changed/i);
      assert.deepEqual(attempts,model === primary ? [primary] : [primary,fallback]);
      assert.equal(reserved()-before,attempts.length);
      corpus.prepare('UPDATE vector_lifecycle_epoch SET revision=?').run(originalRevision);
    }
  } finally {
    globalThis.fetch = originalFetch;
    budget.sqlite.close();
    fixture.close();
  }
});
