import test from 'node:test';
import assert from 'node:assert/strict';
import {loadTs} from './helpers/load-ts.mjs';
import {memoryD1} from './helpers/d1-memory.mjs';
import {createPartitionFixture} from './helpers/corpus-partitions.mjs';
const {assistantChatRequestSchema,searchRequestSchema}=loadTs('../../packages/shared/src/index.ts');
const {prepareAssistantFilters,assistantScopeKey,resolveAssistantRetrieval}=loadTs('src/services/assistant-retrieval-plan.ts');
const {runAssistantChat}=loadTs('src/services/assistant-chat.ts');
const {handleAssistantChat}=loadTs('src/routes/assistant-chat.ts');
const {buildDocumentTextArtifactStatements}=loadTs('src/services/ingest.ts');
const {buildSearchScope}=loadTs('src/services/search-query-analysis.ts');
const {addAssistantPassages,eligibleAssistantCases}=loadTs('src/services/assistant-passages.ts');
const {searchBudgetEnvironment,SearchWorkBudget}=loadTs('src/services/search-work-budget.ts');
const {search}=loadTs('src/services/search.ts');
const {RequestQuotaError}=loadTs('src/lib/http.ts');
const question='What happened concerning repair notice?';
const request=(content,extra={})=>assistantChatRequestSchema.parse({messages:[{role:'user',content}],...extra});
const filters=()=>prepareAssistantFilters(request(question));
const context=async(active=['a','b'])=>({version:'reference-context-1',scopeKey:await assistantScopeKey(filters()),subjectQuery:'repair notice',referenceDocumentIds:['a','b','c'],activeDocumentIds:active});

async function doc(env,id,{judge='Erin E. Katayama',trusted=true,title='Willow tenant repairs',citation='T-1',date='2024-01-15',sections=[
  {canonicalKey:'conclusions_of_law',heading:'Conclusions of Law',order:0,paragraphs:[{anchor:'p1',order:0,text:'The board reviewed the tenant repair notice before the proceeding.'}]},
  {canonicalKey:'findings_of_fact',heading:'Findings of Fact',order:1,paragraphs:[{anchor:'p2',order:0,text:'The delivery receipt was returned undelivered; the hearing considered the envelope.'}]}
 ]}={}){
 await env.DB.prepare(`INSERT INTO documents(id,file_type,jurisdiction,title,citation,source_r2_key,source_link,created_at,updated_at,ingestion_state,expected_chunk_count,index_codes_json,rules_sections_json,ordinance_sections_json) VALUES (?,'decision_docx','Test',?,?,'source','https://example.invalid','now','now','preparing',?,'["100"]','["1.2"]','["37.8"]')`).bind(id,title,citation,sections.reduce((count,section)=>count+section.paragraphs.length,0)).run();
 await env.DB.batch(buildDocumentTextArtifactStatements(env,{documentId:id,citation,sections}).statements);
 await env.DB.prepare("UPDATE documents SET author_name=?,decision_date=?,ingestion_state='ready',ingestion_completed_at='now' WHERE id=?").bind(judge,date,id).run();
 await env.DB.prepare("UPDATE documents SET reference_catalog_version=(SELECT active_version FROM legal_catalog_state WHERE singleton=1) WHERE id=?").bind(id).run();
 await env.DB.prepare("UPDATE documents SET qc_required_confirmed=? WHERE id=?").bind(trusted?1:0,id).run();
 await env.DB.prepare("UPDATE documents SET searchable_at='now',published_revision=document_revision WHERE id=?").bind(id).run();
 if(trusted)await env.DB.prepare("UPDATE documents SET approved_at='now',approved_revision=document_revision,approval_policy_version='reviewer-policy-1' WHERE id=?").bind(id).run();
}

test('ordinal and pronoun resolution retains the original reference order across narrowed follow-ups',async()=>{
 const previous=await context();const key=previous.scopeKey;
 const second=resolveAssistantRetrieval('What about the second case?',filters(),key,previous);
 assert.equal(second.resolution,'ordinal');assert.deepEqual(second.filters.documentIds,['b']);assert.match(second.query,/repair notice/);assert.equal(second.preserveReferences,true);
 assert.deepEqual(resolveAssistantRetrieval('What about the second?',filters(),key,previous).filters.documentIds,['b']);
 assert.equal(resolveAssistantRetrieval('Compare the first case with case 2',filters(),key,previous).resolution,'clarification');
 assert.equal(resolveAssistantRetrieval('Compare both cases',filters(),key,{...previous,activeDocumentIds:['a','b','c']}).resolution,'clarification');
 const next={...previous,activeDocumentIds:['b']};
 assert.deepEqual(resolveAssistantRetrieval('Why did it matter?',filters(),key,next).filters.documentIds,['b']);
 assert.deepEqual(resolveAssistantRetrieval('What happened in the last case?',filters(),key,next).filters.documentIds,['c']);
 assert.equal(resolveAssistantRetrieval('Compare the first and second cases',filters(),key,next).resolution,'clarification');
 assert.equal(resolveAssistantRetrieval('Compare case 1 and case 2',filters(),key,next).resolution,'clarification');
 assert.deepEqual(resolveAssistantRetrieval('Explain the evidence in this decision concerning the delivery receipt and the complete sequence of events before the hearing',filters(),key,next).filters.documentIds,['b']);
 assert.equal(resolveAssistantRetrieval('What about the eighth case?',filters(),key,next).resolution,'clarification');
 const reset=resolveAssistantRetrieval('Explain the roof replacement dispute',filters(),key,next);
 assert.equal(reset.resolution,'standalone');assert.equal(reset.preserveReferences,false);assert.equal(reset.query,'Explain the roof replacement dispute');assert.equal(reset.filters.documentIds,undefined);
});

test('ambiguous, absent, conflicting and changed-scope references clarify rather than widen',async()=>{
 const previous=await context();const key=previous.scopeKey;
 for(const [content,scope,prior] of [
  ['What did it hold?',filters(),previous],['What about the second case?',filters(),undefined],
  ['What about the second case?',{...filters(),documentIds:['a']},previous],
  ['What about the second case?',{...filters(),judgeNames:['Andrew Yick']},previous],
  ['Show other cases',{...filters(),documentIds:['a']},previous]
 ]){
  assert.equal(resolveAssistantRetrieval(content,scope,await assistantScopeKey(scope),prior).resolution,'clarification');
 }
 const selected={...filters(),documentIds:['b']};
 assert.deepEqual(resolveAssistantRetrieval('Why did it matter?',selected,await assistantScopeKey(selected),previous).filters.documentIds,['b']);
 assert.deepEqual(resolveAssistantRetrieval('Compare both cases',filters(),key,previous).filters.documentIds,['a','b']);
 assert.equal(resolveAssistantRetrieval('Find more cases',filters(),key,previous).resolution,'more_cases');
 assert.equal(resolveAssistantRetrieval('Is it legal to increase rent?',filters(),key).resolution,'standalone');
 assert.equal(resolveAssistantRetrieval('What did it hold?',filters(),key,undefined,'Earlier issue').resolution,'clarification');
});

test('strict scope, legacy conflicts and malformed reference pointers reject before database work',async()=>{
 let calls=0;const env={APP_ENV:'local',DB:{prepare(){calls++;throw new Error('No database work expected');}}};
 const invalid=[{filters:{fileType:'rules_pdf'}},{filters:{approvedOnly:false}},{filters:{chunkType:'Findings'}},{filters:{unknown:true}},
  {unknown:true},{judgeNames:['Katayama'],filters:{judgeNames:['Yick']}},{indexCodes:['100'],filters:{indexCodes:['200']}},
  {filters:{documentId:'a',documentIds:['b']}},{filters:{fromDate:'2025-01-01',toDate:'2024-01-01'}},
  {previousResearch:{...await context(),activeDocumentIds:['outside']}}];
 for(const extra of invalid){const response=await handleAssistantChat(new Request('https://example.invalid/api/assistant/chat',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({messages:[{role:'user',content:question}],...extra})}),env);assert.equal(response.status,400);}
 assert.equal(calls,0);
 assert.equal(prepareAssistantFilters(request(question,{judgeNames:['Katayama'],filters:{judgeNames:['Erin E. Katayama']}})).judgeNames[0],'Erin E. Katayama');
});

test('all accepted search constraints intersect selected cases and judges in actual SQL',async()=>{
 const {DB,sqlite}=memoryD1();try{
  const env={DB};await doc(env,'a');await doc(env,'b',{judge:'Andrew Yick'});await doc(env,'c',{trusted:false});
  const chosen=prepareAssistantFilters(request(question,{judgeNames:['Katayama'],filters:{documentIds:['a','b','c'],jurisdiction:'Test',indexCodes:['100'],rulesSection:'1.2',ordinanceSection:'37.8',partyName:'Willow',decisionSeries:'T',fromDate:'2024-01-01',toDate:'2024-12-31'}}));
  const parsed=searchRequestSchema.parse({query:'repair notice',filters:chosen});
  assert.deepEqual((await eligibleAssistantCases(env,parsed,['a','b','c'])).map(row=>[row.id,row.citation]),[['a','T-1']]);
  const response=await search(env,parsed,{session:false});assert.ok(response.results.length);assert.deepEqual([...new Set(response.results.map(row=>row.documentId))],['a']);
  for(const override of [{jurisdiction:'Other'},{judgeNames:['Yick'],documentIds:['a']},{indexCodes:['200']},{rulesSection:'9.9'},{ordinanceSection:'37.99'},{partyName:'Unknown'},{decisionSeries:'L'},{fromDate:'2025-01-01',toDate:'2025-12-31'},{fromDate:'2023-01-01',toDate:'2023-12-31'}]){
   const scoped=searchRequestSchema.parse({...parsed,filters:{...chosen,...override}});assert.deepEqual(await eligibleAssistantCases(env,scoped,['a']),[]);
  }
  const scope=buildSearchScope(searchRequestSchema.parse({query:'notice',filters:{documentId:'a',documentIds:['b']}}),'trusted_only');
  assert.deepEqual((await DB.prepare(`SELECT d.id FROM documents d ${scope.where}`).bind(...scope.params).all()).results,[]);
 }finally{sqlite.close();}
});

test('complementary passages find follow-up evidence beyond the first passage within a shared budget',async()=>{
 const {DB,sqlite}=memoryD1();try{
  const env=searchBudgetEnvironment({DB});await doc({DB},'a');await doc({DB},'outside');
  const initial=sqlite.prepare("SELECT id FROM document_chunks WHERE document_id='a' AND paragraph_anchor='p1'").get();
  const rows=[{documentId:'a',primaryAuthorityPassage:{chunkId:initial.id},score:1}];
  const request=searchRequestSchema.parse({query:'repair notice undelivered',filters:{approvedOnly:true,documentIds:['a']}});
  const enriched=await addAssistantPassages(env,request,'Was the receipt undelivered?',rows);
  assert.equal(enriched[0].additionalPassages.length,1);assert.match(enriched[0].additionalPassages[0].snippet,/undelivered/);
  assert.equal(enriched[0].additionalPassages[0].paragraphAnchor,'p2');assert.ok(env.SEARCH_WORK_BUDGET.snapshot().statements<=2);
  const exhausted=new SearchWorkBudget(undefined,{statements:0});
  await assert.rejects(addAssistantPassages({...env,DB:exhausted.wrap(DB),SEARCH_WORK_BUDGET:exhausted},request,'undelivered',rows),error=>error.reason==='statements');
 }finally{sqlite.close();}
});

test('chat revalidates focus, preserves case 2 and keeps unavailable cases out of generation',async()=>{
 const {DB,sqlite}=memoryD1();const original=globalThis.fetch;try{
  const env={DB,LLM_API_KEY:'synthetic',LLM_MODEL:'synthetic',LLM_BASE_URL:'https://example.invalid'};
  await doc(env,'a');await doc(env,'b');let providerCalls=0;let data;
  globalThis.fetch=async(_url,init)=>{providerCalls++;data=JSON.parse(JSON.parse(init.body).messages[1].content);const source=data.evidence[0];return Response.json({choices:[{message:{content:JSON.stringify({claims:[{text:source.text,evidence:[{sourceId:source.id,quote:source.text}]}]})},finish_reason:'stop'}]});};
  const previous=await context(['b']);const result=await runAssistantChat(env,{messages:[{role:'user',content:'Was the second case about an undelivered receipt?'}],previousResearch:previous});
  assert.deepEqual(result.retrievedSources.map(row=>row.documentId),['b']);assert.equal(result.retrievedSources[0].referenceNumber,2);assert.deepEqual(result.referenceContext.referenceDocumentIds,['a','b','c']);
  assert.ok(data.evidence.every(row=>row.documentId==='b' && row.referenceNumber===2));assert.equal(data.resolvedRequest.resolution,'ordinal');
  const limited=await runAssistantChat(env,{messages:[{role:'user',content:'repair notice'}],filters:{documentIds:['a','b']},limit:1});
  assert.equal(limited.retrievalContext.unrepresentedDocumentIds.length,1);assert.match(limited.answer,/not represented/);
  sqlite.prepare("UPDATE documents SET rejected_at='now' WHERE id='b'").run();const before=providerCalls;
  const missing=await runAssistantChat(env,{messages:[{role:'user',content:'Why did it matter?'}],previousResearch:result.referenceContext});
  assert.equal(missing.retrievalContext.resolution,'clarification');assert.equal(missing.retrievedCount,0);assert.equal(providerCalls,before);
  const ambiguous=await runAssistantChat(env,{messages:[{role:'user',content:'What did it hold?'}],previousResearch:await context()});
  assert.equal(ambiguous.retrievalContext.resolution,'clarification');assert.equal(providerCalls,before);
 }finally{globalThis.fetch=original;sqlite.close();}
});


test('partitioned Assistant cites provisional documents only in the server-selected published scope', async () => {
 const fixture=await createPartitionFixture();
 try {
  const chosen=[fixture.ids[4],fixture.ids[17]];
  const question={role:'user',content:'disputed notice'};
  const input={messages:[question],filters:{documentIds:chosen}};
  const trusted=await runAssistantChat(fixture.env,input);
  assert.equal(trusted.evidenceStatus,'no_evidence');
  assert.deepEqual(trusted.citations,[]);
  const published={corpusMode:'trusted_plus_provisional'};
  const narrowed=await runAssistantChat(fixture.env,{...input,trustedOnly:true},published);
  assert.equal(narrowed.evidenceStatus,'no_evidence');
  assert.deepEqual(narrowed.citations,[]);
  await assert.rejects(runAssistantChat(fixture.env,{...input,trustedOnly:false},published));
  const result=await runAssistantChat(fixture.env,input,published);
  assert.equal(result.evidenceStatus,'retrieved_excerpts');
  assert.deepEqual(new Set(result.citations.map(row=>row.documentId)),new Set(chosen));
  assert.ok(result.citations.every(row=>row.corpusTier==='provisional'));
  const second=result.referenceContext.referenceDocumentIds[1];
  const follow=await runAssistantChat(fixture.env,{
   ...input,messages:[question,{role:'user',content:'What did the second case say about possession?'}],
   previousResearch:result.referenceContext
  },published);
  assert.equal(follow.retrievalContext.resolution,'ordinal');
  assert.deepEqual(follow.citations.map(row=>row.documentId),[second]);
  const absent=await runAssistantChat(fixture.env,{
   messages:[{role:'user',content:'"zirconium telemetry spectrometer"'}]
  },published);
  assert.equal(absent.evidenceStatus,'no_evidence');
  assert.deepEqual(absent.citations,[]);
 } finally {fixture.close();}
});

test('named citations scope chat to the exact published decision and abstain when it is absent', async () => {
 const {DB,sqlite}=memoryD1();
 try {
  const env={DB};
  await doc(env,'target',{citation:'L190256',trusted:false});
  await doc(env,'nearby',{citation:'L190257',trusted:false});
  const published={corpusMode:'trusted_plus_provisional'};
  const found=await runAssistantChat(env,{messages:[{role:'user',content:'What did case L190256 say about the repair notice?'}]},published);
  assert.equal(found.retrievalContext.resolution,'selected_case');
  assert.deepEqual(found.citations.map(row=>({id:row.documentId,tier:row.corpusTier})),[{id:'target',tier:'provisional'}]);
  const missing=await runAssistantChat(env,{messages:[{role:'user',content:'What did case L999999 say about the repair notice?'}]},published);
  assert.equal(missing.evidenceStatus,'no_evidence');
  assert.deepEqual(missing.citations,[]);
  assert.match(missing.answer,/could not identify every named decision/);
 } finally {sqlite.close();}
});

test('a shared place name and an exact case identifier cannot make an unrelated excerpt evidence', async () => {
 const {DB,sqlite}=memoryD1();
 const original=globalThis.fetch;
 try {
  const env={DB,LLM_API_KEY:'fixture-only',LLM_MODEL:'fixture',LLM_BASE_URL:'https://example.invalid'};
  await doc(env,'target',{citation:'L190256',title:'Tenant repairs at Ocean Avenue'});
  globalThis.fetch=async()=>assert.fail('Unrelated candidates must stop before generation');
  const broadSearch=(db,input,options)=>search(db,{...input,query:'ocean repair notice'},options);
  assert.ok((await broadSearch(env,searchRequestSchema.parse({query:'ocean',filters:{approvedOnly:true}}),
    {session:false})).results.length);
  for(const prompt of ['How do whales navigate deep ocean migrations?',
      'Did L190256 explain deep ocean migration by whales?']) {
   const result=await runAssistantChat(env,{messages:[{role:'user',content:prompt}]},{},broadSearch);
   assert.equal(result.evidenceStatus,'no_evidence');
   assert.deepEqual(result.citations,[]);
   assert.deepEqual(result.retrievedSources,[]);
   assert.match(result.answer,/No source excerpts/);
  }
 } finally {globalThis.fetch=original;sqlite.close();}
});

test('a bare case number selects the full corrected decision over the earlier decision and technical correction', async () => {
 const {DB,sqlite}=memoryD1();
 try {
  const env={DB};
  await doc(env,'corrected',{citation:'T170945-CORRECTED-DECISION',title:'T170945 Corrected Decision',trusted:false,sections:[
   {canonicalKey:'findings_of_fact',heading:'Findings of Fact',order:0,paragraphs:[
    {anchor:'p1',order:0,text:'The landlord announced a rent increase from $500.00 to $2,450.00.'}
   ]},
   {canonicalKey:'order',heading:'ORDER',order:1,paragraphs:[
    {anchor:'p2',order:0,text:'The rent increase from $500.00 to $2,450.00 is not lawful and the rent remains $500.00 per month.'},
    {anchor:'p3',order:1,text:'Within fifteen days of the mailing of this Decision, the landlord shall refund any amounts paid in excess of $500.00.'}
   ]}
  ]});
  await doc(env,'original',{citation:'T170945-DECISION',title:'T170945 Decision',trusted:false});
  await doc(env,'technical',{citation:'T170945',title:'T170945 Decision Tech. Corr',trusted:false});
  await doc(env,'notice',{citation:'T170945-NOTICE',trusted:false});
  const context={corpusMode:'trusted_plus_provisional'};
  const user={role:'user',content:'What did T170945 decide about the rent increase from $500 to $2,450?'};
  const first=await runAssistantChat(env,{messages:[user]},context);
  assert.equal(first.retrievalContext.resolution,'selected_case');
  assert.deepEqual(first.citations.map(({documentId,citation})=>[documentId,citation]),[['corrected','T170945-CORRECTED-DECISION']]);
  assert.match(first.answer,/not lawful/);
  const ruling=await runAssistantChat(env,{messages:[{role:'user',content:'What was the ruling in T170945?'}]},
   {...context,openRouter:async()=>{throw new RequestQuotaError('Test quota reached.',60);}});
  assert.equal(ruling.fallbackReason,'compute_limited');
  assert.deepEqual(ruling.citations.map(row=>row.documentId),['corrected']);
  const bare=await runAssistantChat(env,{messages:[{role:'user',content:'T170945'}]},context);
  assert.equal(bare.model,'deterministic-named-order');
  assert.deepEqual(bare.citations.map(row=>row.documentId),['corrected']);
  assert.match(bare.answer,/not lawful/);
  for (const content of ['What happened in T170945?', 'Summarize case T170945.', 'Could you summarize T170945?']) {
   const summary=await runAssistantChat(env,{messages:[{role:'user',content}]},context);
   assert.deepEqual(summary.citations.map(row=>row.documentId),['corrected']);
   assert.match(summary.claims[0].evidence[0].quote,/refund|not lawful/);
  }
  const follow=await runAssistantChat(env,{messages:[user,{role:'user',content:'What did the first case order the landlord to refund, and by when?'}],
   previousResearch:first.referenceContext},context);
  assert.equal(follow.retrievalContext.resolution,'ordinal');
  assert.deepEqual(follow.citations.map(row=>row.documentId),['corrected']);
  assert.match(follow.answer,/fifteen days.*refund/);

  const trusted=await runAssistantChat(env,{messages:[user]});
  assert.deepEqual(trusted.citations,[]);
  await doc(env,'other',{citation:'T170945-DECISION',trusted:false});
  const ambiguous=await runAssistantChat(env,{messages:[user]},context);
  assert.equal(ambiguous.retrievalContext.resolution,'clarification');
  assert.deepEqual(ambiguous.citations,[]);
  const exact=await runAssistantChat(env,{messages:[{...user,content:'What did T170945-CORRECTED-DECISION decide about the rent increase?'}]},context);
  assert.deepEqual(exact.citations.map(row=>row.documentId),['corrected']);
 } finally {sqlite.close();}
});

test('a scoped unit date quotes its complete schedule entry from the order and ignores a separate passthrough', async () => {
 const {DB,sqlite}=memoryD1();
 try {
  const env={DB};
  const clause='May 1, 2015 for unit #107';
  const order='The landlord may increase rent for operating and maintenance expenses. The rent increase notices are effective as follows: April 1, 2015 for units #102 and #404; May 2, 2015 for unit #107B; '+clause+'; June 1, 2015 for units #105 and #111.';
  await doc(env,'a-post-hearing-order',{citation:'L150393',title:'L150393 Post-Hearing Order'});
  await doc(env,'b-post-hearing-order',{citation:'L150393',title:'L150393 Post-Hearing Order'});
  await doc(env,'decision',{citation:'L150393',title:'L150393 Decision',sections:[
   {canonicalKey:'findings_of_fact',heading:'FINDINGS OF FACT',order:0,paragraphs:[
    {anchor:'p1',order:0,text:'In the prior decision, the capital improvement passthrough was effective August 1, 2015 for the tenants of unit #107.'}
   ]},
   {canonicalKey:'order',heading:'1. Petition L150393 is granted as modified by this Decision.',order:1,paragraphs:[
    {anchor:'p2',order:0,text:order}
   ]}
  ]});
  const user={role:'user',content:'What did L150393 authorize for operating and maintenance expenses?'};
  const first=await runAssistantChat(env,{messages:[user]});
  assert.deepEqual(first.citations.map(row=>row.documentId),['decision']);
  assert.match(first.claims[0].evidence[0].quote,/landlord may increase rent for operating and maintenance expenses/);
  const summary=await runAssistantChat(env,{messages:[{role:'user',content:'Summarize case L150393.'}]});
  assert.deepEqual(summary.citations.map(row=>row.documentId),['decision']);
  assert.match(summary.claims[0].evidence[0].quote,/landlord may increase rent for operating and maintenance expenses/);
  const checked=await runAssistantChat(env,{
   messages:[user,{role:'user',content:'In that decision, when did the rent increase notice for unit #107 take effect?'}],
   previousResearch:first.referenceContext
  },{openRouter:async()=>assert.fail('A directly supported schedule date does not require generation')});
  assert.equal(checked.retrievalContext.resolution,'pronoun');
  assert.deepEqual(checked.citations.map(row=>row.documentId),['decision']);
  assert.equal(checked.claims[0].evidence[0].quote,clause);
  assert.equal(checked.claims[0].evidence[0].paragraphAnchor,'p2');
  assert.doesNotMatch(checked.answer,/August 1|May 2/);
  const implicit={role:'user',content:'When did the rent increase for unit #107 take effect?'};
  const scoped=await runAssistantChat(env,{messages:[user,implicit],previousResearch:first.referenceContext},
   {openRouter:async()=>assert.fail('An original schedule entry does not require generation')});
  assert.equal(scoped.retrievalContext.resolution,'pronoun');
  assert.deepEqual(scoped.citations.map(row=>row.documentId),['decision']);
  assert.equal(scoped.claims[0].evidence[0].quote,clause);
  const ambiguous=await runAssistantChat(env,{messages:[user,implicit],previousResearch:{...first.referenceContext,
   referenceDocumentIds:['decision','a-post-hearing-order']}});
  assert.equal(ambiguous.retrievalContext.resolution,'clarification');
  assert.deepEqual(ambiguous.citations,[]);
  const newTopic=await runAssistantChat(env,{messages:[user,{role:'user',content:'Can you find decisions about window replacements?'}],previousResearch:first.referenceContext});
  assert.equal(newTopic.retrievalContext.resolution,'standalone');
  assert.deepEqual(newTopic.retrievalContext.resolvedDocumentIds,[]);
  const absent=await runAssistantChat(env,{messages:[user,{role:'user',content:'In that decision, when did the rent increase notice for unit #999 take effect?'}],
   previousResearch:first.referenceContext});
  assert.equal(absent.evidenceStatus,'no_evidence');
  assert.deepEqual(absent.citations,[]);
 } finally {sqlite.close();}
});

test('the ordinary answer links a quote to its exact starting paragraph without expanding hydration',async()=>{
 const {DB,sqlite}=memoryD1();try{
  const prior='The parties appeared in a hearing to discuss the repair notice.';
  const quote='The board found that the tenant delivered a written repair notice.';
  await doc({DB},'a',{sections:[{canonicalKey:'findings_of_fact',heading:'Findings of Fact',order:0,paragraphs:[
    {anchor:'sec1-p0',order:0,text:prior},{anchor:'sec1-p1',order:1,text:quote}
  ]}]});
  const input={messages:[{role:'user',content:'What happened to the repair notice?'}],filters:{documentIds:['a']}};
  const result=await runAssistantChat({DB},input,{openRouter:async messages=>{
    const evidence=JSON.parse(messages[1].content).evidence;
    const offered=evidence.flatMap(source=>source.quotes).find(choice=>choice.text===quote);
    assert.ok(offered);
    assert.ok(evidence.every(source=>!('quoteSource' in source)));
    return {model:'fixture-only',content:JSON.stringify({claims:[{text:quote,evidence:[{quoteId:offered.quoteId}]}]})};
  }});
  assert.equal(result.model,'fixture-only');
  const span=result.claims[0].evidence[0];
  assert.equal(span.quote,quote);
  assert.equal(span.paragraphAnchor,'sec1-p1');
  assert.match(span.citationAnchor,/#sec1-p0$/);
  assert.ok(result.retrievedSources.every(source=>!('quoteSource' in (source.primaryAuthorityPassage??{}))));
 }finally{sqlite.close();}
});


test('the named amount quotes its own operative order rather than a prior case with the same amount',async()=>{
 const {DB,sqlite}=memoryD1();
 try {
  const own='The rent increase from $742.00 to $1,800.00 effective May 1, 2018 is not lawful and the base rent remains $742.00.';
  await doc({DB},'current',{citation:'L180231',sections:[
   {canonicalKey:'decision',heading:'DECISION',order:0,paragraphs:[{
    anchor:'sec1-p0',order:0,text:'In the Decision in Case No. T170241, the Board ruled the rent increase from $742.00 to $1,800.00 effective March 1, 2018 was unlawfully imposed.'
   }]},
   {canonicalKey:'order',heading:'ORDER',order:1,paragraphs:[{anchor:'sec2-p0',order:0,text:own}]}
  ]});
  let modelCalls=0;
  const result=await runAssistantChat({DB},{messages:[{role:'user',content:'What was the rent increase in L180231?'}]},
   {openRouter:async()=>{modelCalls++;throw Error('unexpected model call');}});
  assert.equal(modelCalls,0);
  assert.equal(result.model,'deterministic-named-order');
  assert.deepEqual(result.citations.map(row=>row.documentId),['current']);
  const span=result.claims[0].evidence[0];
  assert.equal(span.quote,own);
  assert.equal(span.excerpt.slice(span.start,span.end),own);
  assert.equal(span.paragraphAnchor,'sec2-p0');
  assert.doesNotMatch(result.answer,/March 1|T170241/);
 } finally {sqlite.close();}
});

test('a named sibling cannot borrow an operative ruling from another sibling',async()=>{
 const {DB,sqlite}=memoryD1();
 try {
  await doc({DB},'sibling-a',{citation:'L200001-A',sections:[
   {canonicalKey:'order',heading:'ORDER',order:0,paragraphs:[{
    anchor:'sec1-p0',order:0,text:'In Decision L200001-B, the rent increase from $740.00 to $1,800.00 was not lawful.'
   }]}
  ]});
  const result=await runAssistantChat({DB},{messages:[{role:'user',content:'What was the rent increase in L200001-A?'}]});
  assert.deepEqual(result.retrievalContext.resolvedDocumentIds,['sibling-a']);
  assert.equal(result.evidenceStatus,'no_evidence');
  assert.deepEqual(result.citations,[]);
  assert.doesNotMatch(result.answer,/L200001-B|1,800/);
 } finally {sqlite.close();}
});

test('a nearby refund amount cannot answer a named rent increase question',async()=>{
 const {DB,sqlite}=memoryD1();
 try {
  await doc({DB},'mixed-order',{citation:'L200101',sections:[
   {canonicalKey:'order',heading:'ORDER',order:0,paragraphs:[{
    anchor:'sec1-p0',order:0,text:'The Board denied the petition for a rent increase. The landlord shall refund $400.00 for water damage.'
   }]}
  ]});
  const result=await runAssistantChat({DB},{messages:[{role:'user',content:'What was the rent increase in L200101?'}]});
  assert.deepEqual(result.retrievalContext.resolvedDocumentIds,['mixed-order']);
  assert.equal(result.evidenceStatus,'no_evidence');
  assert.deepEqual(result.citations,[]);
  assert.doesNotMatch(result.answer,/400|water damage/);
 } finally {sqlite.close();}
});
