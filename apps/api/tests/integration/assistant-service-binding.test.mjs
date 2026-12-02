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
          const result=await complete([{role:'system',content:'fixture'},{role:'user',content:input.messages[0].content}],Date.now()+10000);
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
  const common={modules:true,compatibilityDate:'2025-02-15',compatibilityFlags:['nodejs_compat']};
  const resourceId='00000000-0000-4000-8000-000000000017';
  const prompt=[{role:'system',content:'Use only provided evidence'},{role:'user',content:'Fixture question'}];
  let outbound=0;
  let transientFailure=false;
  const mf=new Miniflare({workers:[
    {...common,name:'api',serviceBindings:{OPERATOR:'operator'},script:`import {WorkerEntrypoint} from 'cloudflare:workers';
    export class AssistantResearch extends WorkerEntrypoint {}
    export default {async fetch(request,env) {
      if(new URL(request.url).pathname!=='/completion')return env.OPERATOR.fetch(request);
      const input=await request.json();
      return Response.json(await env.OPERATOR.completePublicAssistant(input.target,input.messages,Date.now()+10000));
    }};`},
    {...common,name:'operator',script:bundled.outputFiles[0].text,
      serviceBindings:{CORPUS_UPLOAD_INTAKE:'intake',ASSISTANT_RESEARCH:{name:'api',entrypoint:'AssistantResearch'}},
      bindings:{UPLOAD_ORIGIN:origin,UPLOAD_ACCESS_AUD:'fixture',UPLOAD_OPERATOR_EMAIL:'operator@example.test',
        UPLOADS_ENABLED:'true',ASSISTANT_OPENROUTER_KEY:'fixture-only',ASSISTANT_BUDGET_ID:resourceId},
      d1Databases:['ASSISTANT_BUDGET_DB'], outboundService:async(request)=>{
        assert.equal(new URL(request.url).origin,'https://openrouter.ai');
        outbound++;
        if(transientFailure){transientFailure=false;return new Response(null,{status:503});}
        return Response.json({choices:[{message:{content:'{"claims":[]}'},finish_reason:'stop'}]});
      }},
    {...common,name:'intake',script:`export default {fetch(){throw new Error('Unexpected access to intake');}};`}
  ]});
  const complete=async(target='production',messages=prompt)=>(await mf.dispatchFetch(origin+'/completion',{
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

    // Five successful public calls can use the same daily budget as the protected portal.
    for(let i=0;i<4;i++)assert.deepEqual(await complete(),replied);
    transientFailure=true;
    // The failed primary attempt consumes the sixth slot. Its retry must reserve another.
    assert.deepEqual(await complete(),{ok:false,reason:'compute_limited'});
    assert.equal(outbound,6);
    assert.deepEqual((await counters()).results,[{scope:'production',minute_used:6,day_used:6}]);

    const expireMinute=()=>budget.prepare('UPDATE compute_budget_counters SET minute_bucket=minute_bucket-1').run();
    for(let minute=0;minute<3;minute++){
      await expireMinute();
      for(let attempt=0;attempt<6;attempt++)assert.deepEqual(await complete(),replied);
    }
    await expireMinute();
    assert.deepEqual(await complete(),{ok:false,reason:'compute_limited'});
    assert.equal(outbound,24);
    assert.deepEqual((await counters()).results,[{scope:'production',minute_used:6,day_used:24}]);
  } finally { await mf.dispose(); }
});
