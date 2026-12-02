import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {readFileSync} from 'node:fs';

const require=createRequire(import.meta.url);
const pinned=createRequire(require.resolve('wrangler/package.json'));
const {Miniflare}=pinned('miniflare');
const {build}=pinned('esbuild');

test('the protected portal can pass a bounded model callback over a real Workers service binding',async()=>{
  const bundled=await build({stdin:{contents:`
    import {createAssistantPortal} from './src/assistant-portal';
    const portal=createAssistantPortal({});
    export default {fetch(request,env){
      // Supply a test Access context directly. The deployed portal uses ctx.access from Cloudflare.
      const access={aud:'fixture',getIdentity:async()=>({email:'operator@example.test'})};
      return portal.fetch(request,{...env,CORPUS_UPLOAD_INTAKE:{},ASSISTANT_BUDGET_DB:{
        prepare(){return {async first(){return {partitionIndex:17,resourceId:'budget'};},bind(){return this;},async run(){return {meta:{changes:1}};}};}}},
        {access});
    }};
  `,resolveDir:process.cwd(),sourcefile:'portal-fixture.ts'},bundle:true,format:'esm',platform:'browser',write:false,external:['cloudflare:workers']});
  const origin='https://beedle-upload-operator.clifton23.workers.dev';
  const common={modules:true,compatibilityDate:'2025-02-15',compatibilityFlags:['nodejs_compat']};
  let calls=0;
  const mf=new Miniflare({workers:[
    {...common,name:'portal',script:bundled.outputFiles[0].text,
      bindings:{UPLOAD_ORIGIN:origin,UPLOAD_ACCESS_AUD:'fixture',UPLOAD_OPERATOR_EMAIL:'operator@example.test',ASSISTANT_OPENROUTER_KEY:'fixture-only',ASSISTANT_BUDGET_ID:'budget'},
      serviceBindings:{ASSISTANT_RESEARCH:{name:'research',entrypoint:'AssistantResearch'}},
      outboundService:async(req)=>{assert.equal(new URL(req.url).origin,'https://openrouter.ai');calls++;
        return Response.json({choices:[{message:{content:'{"claims":[]}'},finish_reason:'stop'}]});}},
    {...common,name:'research',script:`import {WorkerEntrypoint} from 'cloudflare:workers';
      export class AssistantResearch extends WorkerEntrypoint {
        async chat(target,input,complete) {
          const packed=JSON.stringify({question:input.messages[0].content,
            evidence:[{quotes:[{quoteId:'S1.1',text:'The decision granted the requested repairs.'}]}]});
          const result=await complete([{role:'system',content:'fixture'},{role:'user',content:packed}],Date.now()+10000);
          return Response.json({target,model:result.model});
        }
      }
      export default {fetch(){return new Response(null,{status:404});}};`}
  ]});
  try{
    const response=await mf.dispatchFetch(origin+'/ingest/assistant/chat',{method:'POST',
      headers:{Origin:origin,'Sec-Fetch-Site':'same-origin','X-Beedle-Assistant':'1','Content-Type':'application/json'},
      body:JSON.stringify({messages:[{role:'user',content:'A fixture question about the decision'}]})});
    assert.equal(response.status,200);
    assert.deepEqual(await response.json(),{target:'production',model:'openai/gpt-5-mini'});
    assert.equal(calls,1);
  }finally{await mf.dispose();}
});

test('the default operator binding brokers bounded public completions without granting HTTP operator access',async()=>{
  const bundled=await build({stdin:{contents:`
    import {createAssistantOperator} from './src/assistant-operator-worker';
    export default createAssistantOperator({});
  `,resolveDir:process.cwd(),sourcefile:'operator-fixture.ts'},bundle:true,format:'esm',platform:'browser',write:false,external:['cloudflare:workers']});
  const origin='https://beedle-upload-operator.clifton23.workers.dev';
  const previewOrigin='https://beedle-upload-staging.clifton23.workers.dev';
  const common={modules:true,compatibilityDate:'2025-02-15',compatibilityFlags:['nodejs_compat']};
  const resourceId='00000000-0000-4000-8000-000000000017';
  const prompt=[{role:'system',content:'Use only provided evidence'},{role:'user',content:JSON.stringify({
    question:'Fixture question',evidence:[{quotes:[{quoteId:'S1.1',text:'The decision granted the requested repairs.'}]}]
  })}];
  let outbound=0;
  let transientFailure=false;
  const operator=(name, uploadOrigin)=>({
    ...common,name,script:bundled.outputFiles[0].text,
    serviceBindings:{CORPUS_UPLOAD_INTAKE:'intake',ASSISTANT_RESEARCH:{name:'api',entrypoint:'AssistantResearch'}},
    bindings:{UPLOAD_ORIGIN:uploadOrigin,UPLOAD_ACCESS_AUD:'fixture',UPLOAD_OPERATOR_EMAIL:'operator@example.test',
      UPLOADS_ENABLED:'true',ASSISTANT_OPENROUTER_KEY:'fixture-only',ASSISTANT_BUDGET_ID:resourceId},
    d1Databases:{ASSISTANT_BUDGET_DB:'fixture-budget'},outboundService:async(request)=>{
      assert.equal(new URL(request.url).origin,'https://openrouter.ai');
      const payload=await request.json();
      assert.deepEqual(payload.response_format.json_schema.schema.properties.claims.items.properties.evidence.items.properties.quoteId.enum,['S1.1']);
      outbound++;
      if(transientFailure){transientFailure=false;return new Response(null,{status:503});}
      return Response.json({choices:[{message:{content:'{"claims":[]}'},finish_reason:'stop'}]});
    }
  });
  const mf=new Miniflare({workers:[
    {...common,name:'api',serviceBindings:{OPERATOR:'operator',PREVIEW_OPERATOR:'preview-operator'},script:`import {WorkerEntrypoint} from 'cloudflare:workers';
    export class AssistantResearch extends WorkerEntrypoint {}
    export default {async fetch(request,env) {
      const path=new URL(request.url).pathname;
      if(path!=='/completion' && path!=='/preview-completion')return env.OPERATOR.fetch(request);
      const binding=path==='/preview-completion'?env.PREVIEW_OPERATOR:env.OPERATOR;
      const input=await request.json();
      return Response.json(await binding.completePublicAssistant(input.target,input.messages,Date.now()+10000));
    }};`},
    operator('operator',origin),
    operator('preview-operator',previewOrigin),
    {...common,name:'intake',script:`export default {fetch(){throw new Error('Unexpected access to intake');}};`}
  ]});
  const complete=async(target='production',messages=prompt,path='/completion')=>(await mf.dispatchFetch(origin+path,{
    method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({target,messages})
  })).json();
  try {
    const budget=await mf.getD1Database('ASSISTANT_BUDGET_DB','operator');
    await budget.prepare(readFileSync(new URL('../../migrations/0020_compute_budgets.sql',import.meta.url),'utf8')).run();
    await budget.prepare('CREATE TABLE corpus_upload_target(singleton INTEGER, partition_index INTEGER, resource_id TEXT)').run();
    assert.deepEqual(await complete(),{ok:false,reason:'budget_unavailable'});
    await budget.prepare('INSERT INTO corpus_upload_target VALUES(1,17,?)').bind(resourceId).run();
    assert.deepEqual(await complete('preview'),{ok:false,reason:'unconfigured'});
    assert.deepEqual(await complete('production',[...prompt,{role:'assistant',content:'Extra role'}]),{ok:false,reason:'unconfigured'});
    assert.deepEqual(await complete('production',[prompt[0],{role:'user',content:'A question without an evidence catalog'}]),{ok:false,reason:'unconfigured'});
    assert.equal(outbound,0);

    const replied=await complete();
    assert.deepEqual(replied,{ok:true,result:{model:'openai/gpt-5-mini',content:'{"claims":[]}'}});
    assert.equal(outbound,1);
    const counters=()=>budget.prepare('SELECT scope,minute_used,day_used FROM compute_budget_counters ORDER BY scope').all();
    assert.deepEqual((await counters()).results,[{scope:'production',minute_used:1,day_used:1}]);

    for(const path of ['/ingest/decision-upload','/ingest/assistant/chat','/case-assistant']) {
      const response=await mf.dispatchFetch(origin+path,{method:path==='/case-assistant'?'GET':'POST',headers:{
        Origin:origin,'Sec-Fetch-Site':'same-origin','X-Beedle-Assistant':'1','X-Beedle-Upload':'1',
        'cf-access-authenticated-user-email':'operator@example.test','cf-access-jwt-assertion':'unauthenticated-fixture'
      }});
      assert.equal(response.status,403,path);
    }
    assert.equal(outbound,1);

    const limited={ok:false,reason:'compute_limited'};
    const expireMinute=scope=>budget.prepare('UPDATE compute_budget_counters SET minute_bucket=minute_bucket-1 WHERE scope=?').bind(scope).run();
    transientFailure=true;
    assert.deepEqual(await complete(),{ok:true,result:{...replied.result,model:'google/gemini-3.5-flash'}});
    assert.equal(outbound,3);
    assert.deepEqual((await counters()).results,[{scope:'production',minute_used:3,day_used:3}]);

    // The primary and fallback each reserve a slot. Simultaneous requests
    // share the remaining capacity across callers to the public binding.
    const burst=await Promise.all(Array.from({length:12},()=>complete()));
    assert.equal(burst.filter(result=>result.ok).length,9);
    for(const result of burst.filter(result=>!result.ok))assert.deepEqual(result,limited);
    assert.equal(outbound,12);

    for(let minute=0;minute<3;minute++){
      await expireMinute('production');
      const calls=await Promise.all(Array.from({length:12},()=>complete()));
      for(const result of calls)assert.deepEqual(result,replied);
    }
    await expireMinute('production');
    assert.deepEqual(await complete(),limited);
    assert.equal(outbound,48);
    assert.deepEqual((await counters()).results,[{scope:'production',minute_used:12,day_used:48}]);

    const preview=()=>complete('preview',prompt,'/preview-completion');
    // The production window stays exhausted while the independent preview
    // policy permits six attempts per minute and twenty-four per day.
    for(let minute=0;minute<4;minute++){
      if(minute)await expireMinute('preview');
      const calls=await Promise.all(Array.from({length:6},preview));
      for(const result of calls)assert.deepEqual(result,replied);
      assert.deepEqual(await preview(),limited);
    }
    await expireMinute('preview');
    assert.deepEqual(await preview(),limited);
    assert.equal(outbound,72);
    assert.deepEqual((await counters()).results,[
      {scope:'preview',minute_used:6,day_used:24},
      {scope:'production',minute_used:12,day_used:48}
    ]);
  } finally { await mf.dispose(); }
});
