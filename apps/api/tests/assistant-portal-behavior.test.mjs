import test from 'node:test';
import assert from 'node:assert/strict';
import {loadTs} from './helpers/load-ts.mjs';
import {createPartitionFixture} from './helpers/corpus-partitions.mjs';

const {createAssistantPortal}=loadTs('src/assistant-portal.ts');
const {runAssistantChat}=loadTs('src/services/assistant-chat.ts');
const {readOnlyResearchEnvironment}=loadTs('src/services/assistant-read-only.ts');
const origin='https://beedle-upload-operator.clifton23.workers.dev';
const headers={Origin:origin,'Sec-Fetch-Site':'same-origin','X-Beedle-Assistant':'1','Content-Type':'application/json'};
const input={messages:[{role:'user',content:'What did the decision say?'}]};
const request=(extra={})=>new Request(origin+'/ingest/assistant/chat',{method:'POST',headers,body:JSON.stringify(input),...extra});
const operator={access:{aud:'test-audience',async getIdentity(){return {email:'test@example.test'};}}};

test('the operator gates model RPC, original downloads and HTML on a matching Access identity',async()=>{
  let chats=0,readers=0;
  const env={UPLOAD_ORIGIN:origin,UPLOAD_ACCESS_AUD:'test-audience',UPLOAD_OPERATOR_EMAIL:'test@example.test',
    CORPUS_UPLOAD_INTAKE:{fetch(){throw Error('unexpected intake');}},ASSISTANT_OPENROUTER_KEY:'fixture-only',
    ASSISTANT_BUDGET_DB:{},ASSISTANT_BUDGET_ID:'fixture',
    ASSISTANT_RESEARCH:{chat(target,payload){assert.equal(target,'production');assert.equal(payload.messages[0].content,input.messages[0].content);
      chats++;return Response.json({ok:true});},decision(target,id,original){assert.equal(target,'production');assert.equal(id,'fixture');assert.equal(original,true);readers++;return new Response('fixture');}}};
  const portal=createAssistantPortal({});
  const reader=new Request(origin+'/ingest/assistant/decisions/fixture/original');
  for(const req of [request(),reader,new Request(origin+'/case-assistant')])
    assert.equal((await portal.fetch(req,env,{access:{aud:'wrong'}})).status,403);
  assert.equal((await portal.fetch(request({headers:{...headers,Origin:'https://example.invalid'}}),env,operator)).status,403);
  assert.equal((await portal.fetch(request({headers:{...headers,'Sec-Fetch-Site':'cross-site'}}),env,operator)).status,403);
  assert.deepEqual([chats,readers],[0,0]);
  const response=await portal.fetch(request(),env,operator);
  assert.equal(response.status,200);
  assert.equal(response.headers.get('Cache-Control'),'private, no-store');
  assert.equal((await portal.fetch(reader,env,operator)).status,200);
  assert.deepEqual([chats,readers],[1,1]);
});

test('the authenticated operator redirects upload aliases and the corresponding public research links',async()=>{
  const portal=createAssistantPortal({});
  for(const [host,site] of [
    [origin,'https://beedle-ai.pages.dev'],
    ['https://beedle-upload-staging.clifton23.workers.dev','https://codex-audit-remediation.beedle-ai.pages.dev']
  ]){
    const env={UPLOAD_ORIGIN:host,UPLOAD_ACCESS_AUD:'test-audience',UPLOAD_OPERATOR_EMAIL:'test@example.test',
      CORPUS_UPLOAD_INTAKE:{fetch(){assert.fail('Navigation should not call intake');}}};
    for(const [path,location] of [['/uploads','/ingest/upload'],['/add-decision','/ingest/upload'],
      ['/dashboard',site+'/dashboard'],['/search',site+'/search']]){
      const link=new Request(host+path);
      assert.equal((await portal.fetch(link,env,{access:{aud:'wrong'}})).status,403);
      const response=await portal.fetch(link,env,operator);
      assert.equal(response.status,302);
      assert.equal(response.headers.get('location'),location);
    }
  }
});

test('the partitioned research facade supports real search and ordinal follow-up and denies writes',async()=>{
  const fixture=await createPartitionFixture();
  try {
    const env=readOnlyResearchEnvironment({...fixture.env,SOURCE_BUCKET:{get:async()=>null}});
    assert.throws(()=>env.DB.prepare('DELETE FROM documents'));
    assert.throws(()=>env.CORPUS_DB_17.exec('SELECT 1'));
    assert.throws(()=>env.SOURCE_BUCKET.put('example','example'));
    const question={role:'user',content:'disputed notice'};
    const first=await runAssistantChat(env,{messages:[question],filters:{documentIds:[fixture.ids[4],fixture.ids[17]]}},
      {corpusMode:'trusted_plus_provisional'});
    assert.equal(first.citations.length,2);
    const follow=await runAssistantChat(env,{messages:[question,{role:'user',content:'What did the second case say about possession?'}],
      previousResearch:first.referenceContext,filters:{documentIds:[fixture.ids[4],fixture.ids[17]]}},
      {corpusMode:'trusted_plus_provisional'});
    assert.equal(follow.retrievalContext.resolution,'ordinal');
    assert.equal(follow.citations[0].documentId,first.referenceContext.referenceDocumentIds[1]);
  }finally{fixture.close();}
});
