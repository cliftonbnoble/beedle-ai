import assert from 'node:assert/strict';
import test from 'node:test';
import {loadTs} from '../../api/tests/helpers/load-ts.mjs';

const origin='https://beedle-upload-staging.clifton23.workers.dev';
process.env.NEXT_PUBLIC_APP_ENV='preview';
process.env.NEXT_PUBLIC_API_BASE_URL=origin;
process.env.NEXT_PUBLIC_PROTECTED_ASSISTANT_PREVIEW='enabled';
const {runAssistantChat}=loadTs('../web/src/lib/api.ts');
const {acceptedChatTurns}=loadTs('../web/src/components/assistant-thread-store.ts');
const question={messages:[{role:'user',content:'What did the first case say?'}]};
const refused=()=>Response.json({error:'Operator access required'},{status:403});
const ok=()=>Response.json({answer:'Fixture',scopeLabel:'Test',model:'fixture',retrievedCount:0,citations:[]});

test('a pre-model refusal permits one resubmission only after a fresh 204 from the operator endpoint',async t=>{
 const calls=[],results=[refused(),new Response(null,{status:204}),ok()];
 t.mock.method(globalThis,'fetch',async(url,init)=>{calls.push([url,init]);return results.shift();});
 assert.equal((await runAssistantChat(question)).answer,'Fixture');
 assert.deepEqual(calls.map(([u])=>u),['/ingest/assistant/chat','/ingest/session','/ingest/assistant/chat'].map(p=>origin+p));
 assert.ok(calls.every(([,init])=>init.credentials==='include' && init.redirect==='manual'));
 assert.equal(calls[1][1].cache,'no-store');
 assert.equal(calls[1][1].body,undefined);
 assert.equal(calls[2][1].body,calls[0][1].body);
});

test('a refused session, another refusal, a redirect or uncertain completion cannot trigger further sends',async t=>{
 const fetch=t.mock.method(globalThis,'fetch');
 for(const [responses,expected] of [
  [[refused(),refused()],2],
  [[refused(),new Response(null,{status:302})],2],
  [[refused(),new Response(null,{status:204}),refused()],3],
  [[Response.json({error:'Other refusal'},{status:403})],1],
  [[new Response(null,{status:503})],1]
 ]){
  fetch.mock.resetCalls();
  fetch.mock.mockImplementation(async()=>responses.shift());
  await assert.rejects(runAssistantChat(question));
  assert.equal(fetch.mock.callCount(),expected);
 }
});

test('a failed exchange stays in local history and leaves the preceding research context usable',()=>{
 const lead={id:'a',role:'assistant',content:'Finding',referenceContext:{documents:['L190256']}};
 const prompt={role:'user',content:'What did the first decision say?'};
 for(const refusal of [
  {role:'assistant',content:'Sign in again.',fallbackReason:'operator_access_required'},
  {role:'assistant',content:"I couldn't complete that chat request yet. Operator access required"},
  {role:'assistant',content:"Please try again.",fallbackReason:'request_failed'},
  {role:'assistant',content:"I couldn't complete that chat request yet. The service hit a temporary problem."}
 ]){
  const saved=[lead,prompt,refusal];
  assert.deepEqual(acceptedChatTurns(saved),[lead]);
  assert.equal(saved.length,3);
 }
 const abstained={role:'assistant',content:'No evidence.',model:'grounded-extractive-fallback',fallbackReason:'no_evidence'};
 assert.deepEqual(acceptedChatTurns([lead,prompt,abstained]),[lead,prompt,abstained]);
});
