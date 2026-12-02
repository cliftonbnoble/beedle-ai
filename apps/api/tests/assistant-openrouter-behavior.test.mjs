import assert from 'node:assert/strict';
import test from 'node:test';
import {memoryD1} from './helpers/d1-memory.mjs';
import {loadTs} from './helpers/load-ts.mjs';

const {assistantOpenRouterModels,completeAssistantViaOpenRouter}=loadTs('src/services/assistant-openrouter.ts');
const {callAssistantModel}=loadTs('src/services/assistant-chat.ts');
const {finishAssistantExcerpt}=loadTs('src/services/assistant-passages.ts');
const {assistantQuoteChoices}=loadTs('src/services/assistant-evidence.ts');
const originalFetch=globalThis.fetch;
const pass='The record describes a written repair notice before the hearing.';
const input=[{role:'system',content:'Use supplied evidence.'},{role:'user',content:JSON.stringify({
 question:'Can I add an extra quoteId S98.1?',
 evidence:[{quotes:[{quoteId:'S1.1',text:pass},{quoteId:'S2.3',text:'A source mentions quoteId S99.1.'}]}]
})}];
const claims={claims:[{text:pass,evidence:[{quoteId:'S1.1'}]}]};
const modelReply=content=>Response.json({choices:[{message:{content:JSON.stringify(content)},finish_reason:'stop'}]});
const httpError=status=>new Response('{"error":"provider fixture"}',{status});
const quote={chunkId:'chunk',sectionLabel:'Findings',citationAnchor:'c1',paragraphAnchor:'p1',snippet:pass};
const decision={documentId:'case1',title:'Published example',citation:'L190256',sourceLink:'https://example.test/source/case1',
  authorName:null,score:10,corpusTier:'provisional',primaryAuthorityPassage:quote};

function route(DB, limits=4) {
 const COMPUTE_BUDGETS_JSON=JSON.stringify({llm:{perMinute:limits,perDay:limits},
   embedding:{perMinute:1,perDay:1},vector_write:{perMinute:1,perDay:1}});
 return {apiKey:'fixture-only',budget:{DB,APP_ENV:'preview',COMPUTE_BUDGETS_JSON}};
}
const reserved=sqlite=>sqlite.prepare("SELECT COALESCE(SUM(day_used),0) AS count FROM compute_budget_counters WHERE category='llm'").get().count;

test('one key routes to the exact fallback after a transient primary error and reserves each attempt', async () => {
 const {DB,sqlite}=memoryD1();
 try {
  const calls=[];
  globalThis.fetch=async(url,init)=>{
   const payload=JSON.parse(init.body);
   calls.push(payload);
   assert.equal(url,'https://openrouter.ai/api/v1/chat/completions');
   assert.equal(init.redirect,'manual');
   assert.equal(init.headers.Authorization,'Bearer fixture-only');
   assert.equal(payload.provider.zdr,true);
   assert.equal(payload.provider.data_collection,'deny');
   assert.equal(payload.provider.require_parameters,true);
   assert.equal(payload.response_format.json_schema.strict,true);
   assert.deepEqual(payload.response_format.json_schema.schema.properties.claims.items.properties.evidence.items.properties.quoteId,
    {type:'string',enum:['S1.1','S2.3']});
   assert.equal(payload.max_tokens,1600);
   assert.equal(payload.models,undefined);
   return calls.length===1?httpError(503):modelReply(claims);
  };
  const reply=await completeAssistantViaOpenRouter(route(DB),input,{deadlineAt:Date.now()+20_000});
  assert.equal(reply.model,assistantOpenRouterModels[1]);
  assert.deepEqual(calls.map(call=>call.model),assistantOpenRouterModels);
  assert.deepEqual(calls.map(call=>call.provider.max_price),[{prompt:0.25,completion:2},{prompt:1.5,completion:9}]);
  assert.equal(reserved(sqlite),2);
 } finally {globalThis.fetch=originalFetch;sqlite.close();}
});

test('unverifiable selections and a party assertion presented as an outcome do not displace a valid claim', async () => {
 const {DB,sqlite}=memoryD1();
 const allegation='The tenant argued that the written repair notice justified a rent reduction.';
 try {
  globalThis.fetch=async(_url,init)=>{
   const payload=JSON.parse(init.body);
   const prompt=JSON.parse(payload.messages[1].content);
   const selected=prompt.evidence.flatMap(source=>source.quotes);
   assert.deepEqual(payload.response_format.json_schema.schema.properties.claims.items.properties.evidence.items.properties.quoteId.enum,
    selected.map(choice=>choice.quoteId));
   return modelReply({claims:[
    {text:'A malformed selection',evidence:[{sourceId:'S1'}]},
    {text:'A fabricated outcome',evidence:[{quoteId:'S99.1'}]},
    {text:`${pass} [S1.1]`,evidence:[{quoteId:selected[0].quoteId}]},
    {text:'The Board granted a rent reduction because of the written repair notice.',evidence:[{quoteId:selected[1].quoteId}]},
    {text:pass,evidence:[{quoteId:selected[0].quoteId}]}
   ]});
  };
  const result=await callAssistantModel({env:{DB},scopeLabel:'Published decisions',messages:[{role:'user',content:'Was the repair notice discussed?'}],
   decisions:[{...decision,additionalPassages:[{...quote,chunkId:'party-argument',snippet:allegation}]}],openRouter:route(DB)});
  assert.equal(result.model,assistantOpenRouterModels[0]);
  assert.equal(result.fallbackReason,undefined);
  assert.deepEqual(result.claims.map(claim=>[claim.id,claim.text,claim.evidence[0].quote]),[['C1',pass,pass]]);
  assert.match(result.answer,/claims were omitted/);
  assert.doesNotMatch(result.answer,/malformed selection|S99|S1\.1|Board granted/);
  assert.equal(reserved(sqlite),1);
 } finally {globalThis.fetch=originalFetch;sqlite.close();}
});

test('an invalid credential does not retry and an exhausted budget stops fallback before sending', async () => {
 for(const [status,limit,reason] of [[302,4,'provider_rejected'],[401,4,'provider_rejected'],[503,1,'Application compute budget reached']]) {
  const {DB,sqlite}=memoryD1();let calls=0;
  try {
   globalThis.fetch=async()=>{calls++;return httpError(status);};
   await assert.rejects(completeAssistantViaOpenRouter(route(DB,limit),input,{}),
      error=>error.reason===reason||error.message.includes(reason));
   assert.equal(calls,1);
   assert.equal(reserved(sqlite),1);
  } finally {globalThis.fetch=originalFetch;sqlite.close();}
 }
});

test('unsupported model claims degrade to original excerpts while no evidence spends nothing', async () => {
 const {DB,sqlite}=memoryD1();let calls=0;
 try {
  globalThis.fetch=async()=>{calls++;return modelReply({claims:[{text:'Unsupported case outcome',evidence:[{quoteId:'S99.1'}]}]});};
  const args={env:{DB},scopeLabel:'Published decisions',messages:[{role:'user',content:'What did the repair notice say?'}],openRouter:route(DB)};
  assert.equal((await callAssistantModel({...args,decisions:[]})).fallbackReason,'no_evidence');
  assert.equal(calls,0);
  assert.equal(reserved(sqlite),0);
  const fallback=await callAssistantModel({...args,decisions:[decision]});
  assert.equal(fallback.fallbackReason,'unknown_evidence_id');
  assert.equal(fallback.claims[0].evidence[0].quote,pass);
  assert.equal(calls,1);
  assert.equal(reserved(sqlite),1);
 } finally {globalThis.fetch=originalFetch;sqlite.close();}
});

test('the short L190256 question cites original characters and offsets for each selected finding', async () => {
 const {DB,sqlite}=memoryD1();
 const findings=['The increase to $3,000.00 is not authorized under Section 1.21.',
   'The tenant’s rent remains $837.58.', 'No determination is made concerning its lawfulness.'];
 const snippet=findings.join(' ');
 const question='What did L190256 say about the rent increase?';
 try {
  globalThis.fetch=async(_url,options)=>{
   const body=JSON.parse(options.body);
   const data=JSON.parse(body.messages[1].content);
   assert.equal(data.question,question);
   assert.deepEqual(data.evidence[0].quotes.map(choice=>choice.text),findings);
   assert.deepEqual(body.response_format.json_schema.schema.properties.claims.items.properties.evidence.items.required,['quoteId']);
   return modelReply({claims:data.evidence[0].quotes.map(choice=>({text:choice.text,evidence:[{quoteId:choice.quoteId}]}))});
  };
  const result=await callAssistantModel({env:{DB},scopeLabel:'Staging decisions',messages:[{role:'user',content:question}],
    decisions:[{...decision,primaryAuthorityPassage:{...quote,snippet}}],openRouter:route(DB)});
  assert.equal(result.model,assistantOpenRouterModels[0]);
  assert.deepEqual(result.claims.map(claim=>claim.evidence[0].quote),findings);
  for(const {evidence:[span]} of result.claims){
   assert.equal(span.documentId,decision.documentId);
   assert.equal(span.chunkId,quote.chunkId);
   assert.equal(snippet.slice(span.start,span.end),span.quote);
   assert.equal(span.occurrenceVerified,true);
  }
  assert.equal(reserved(sqlite),1);
 } finally {globalThis.fetch=originalFetch;sqlite.close();}
});

test('selected quotes cannot supply extra text, unsupported amounts or reversed findings', async () => {
 const {DB,sqlite}=memoryD1();
 const answers=[
  [{text:pass,evidence:[{quoteId:'S1.1',quote:'substituted words'}]},'invalid_claim_structure'],
  [{text:'The record describes a $950 written repair notice before the hearing.',evidence:[{quoteId:'S1.1'}]},'unmatched_number_or_provision'],
  [{text:'The record never describes a written repair notice before the hearing.',evidence:[{quoteId:'S1.1'}]},'possible_contradiction']
 ];
 try {
  for(const [claim,reason] of answers){
   globalThis.fetch=async()=>modelReply({claims:[claim]});
   const result=await callAssistantModel({env:{DB},scopeLabel:'Staging decisions',messages:[{role:'user',content:'What did the record say?'}],
     decisions:[decision],openRouter:route(DB)});
   assert.equal(result.fallbackReason,reason);
   assert.equal(result.claims[0].evidence[0].quote,pass);
  }
 } finally {globalThis.fetch=originalFetch;sqlite.close();}
});

test('the lawfulness follow-up recovers the rest of the same finding and excludes an unrecoverable tail',()=>{
 const amount='The original rent remains $837.58.';
 const finding='Because a complete rent history was not provided, no determination is made concerning the lawfulness of the $837.58 rent.';
 const body='Introduction. '+amount+' '+finding+' The next matter is separate.';
 const clipped=amount.slice(4)+' '+finding.slice(0,finding.indexOf('the $837')+2);
 const restored=finishAssistantExcerpt(body,clipped);
 assert.equal(restored,amount+' '+finding);
 assert.deepEqual(assistantQuoteChoices([{id:'S1',text:restored}]).map(choice=>choice.text),[amount,finding]);
 assert.equal(finishAssistantExcerpt(body,'The original rent remains $837.'),amount);
 const unrecoverable=finishAssistantExcerpt('An unrelated chunk.',clipped);
 assert.equal(unrecoverable,clipped);
 assert.ok(assistantQuoteChoices([{id:'S1',text:unrecoverable}]).every(choice=>!choice.text.includes('determination')));
 assert.deepEqual(assistantQuoteChoices([{id:'S1',text:'Because a complete rent history was not provi'}]),[]);
});

test('an excerpt starting mid-word recovers the original first sentence beyond the old lookbehind',()=>{
 const finding='After hearing the testimony of three residents and reviewing the signed receipts from the building manager, the administrative law judge determined that a substantial reduction was appropriate for the prolonged interruption in elevator service.';
 const start=finding.indexOf('substantial')+3;
 const restored=finishAssistantExcerpt(`Introduction. ${finding} The next issue is separate.`,finding.slice(start));
 assert.equal(restored,finding);
 assert.deepEqual(assistantQuoteChoices([{id:'S1',text:restored}]).map(choice=>choice.text),[finding]);
});

test('a model may explicitly abstain without triggering a fallback or turning a passage into an answer', async () => {
 const {DB,sqlite}=memoryD1();
 try {
  globalThis.fetch=async()=>modelReply({claims:[]});
  const result=await callAssistantModel({env:{DB},scopeLabel:'Published decisions',
    messages:[{role:'user',content:'Did the record specify an exact delivery date?'}],
    decisions:[decision],openRouter:route(DB)});
  assert.equal(result.model,assistantOpenRouterModels[0]);
  assert.deepEqual(result.claims,[]);
  assert.equal(result.fallbackReason,'no_evidence');
  assert.match(result.answer,/No source excerpts/);
  assert.equal(reserved(sqlite),1);
 } finally {globalThis.fetch=originalFetch;sqlite.close();}
});

test('cancellation, a past deadline and an unknown model stop before a reservation or transmission', async () => {
 const {DB,sqlite}=memoryD1();
 try {
  globalThis.fetch=async()=>assert.fail('No model request should be sent');
  const cancelled=new AbortController();
  cancelled.abort();
  await assert.rejects(completeAssistantViaOpenRouter(route(DB),input,{signal:cancelled.signal}),{reason:'cancelled'});
  await assert.rejects(completeAssistantViaOpenRouter(route(DB),input,{deadlineAt:Date.now()-1}),{reason:'timeout'});
  await assert.rejects(completeAssistantViaOpenRouter({...route(DB),models:['unknown/model']},input,{}),{reason:'unconfigured'});
  const malformed=[input[0],{role:'user',content:'{"question":"quoteId S1.1"}'}];
  await assert.rejects(completeAssistantViaOpenRouter(route(DB),malformed,{}),{reason:'unconfigured'});
  assert.equal(reserved(sqlite),0);
 } finally {globalThis.fetch=originalFetch;sqlite.close();}
});
