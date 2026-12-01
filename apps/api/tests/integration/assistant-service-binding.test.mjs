import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';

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
