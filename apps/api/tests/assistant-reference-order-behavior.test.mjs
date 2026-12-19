import assert from 'node:assert/strict';
import test from 'node:test';
import { memoryD1 } from './helpers/d1-memory.mjs';
import { loadTs } from './helpers/load-ts.mjs';

const { runAssistantChat } = loadTs('src/services/assistant-chat.ts');
const { buildDocumentTextArtifactStatements } = loadTs('src/services/ingest.ts');
const { search } = loadTs('src/services/search.ts');

async function addDecision(DB, id, citation, amount, ruling, condition) {
  await DB.prepare(`INSERT INTO documents(id,file_type,jurisdiction,title,citation,source_r2_key,source_link,
      created_at,updated_at,ingestion_state,expected_chunk_count)
    VALUES(?,'decision_docx','Test',?,?,'source','https://example.invalid','now','now','preparing',1)`)
    .bind(id,`Repair notice decision ${citation}`,citation).run();
  await DB.batch(buildDocumentTextArtifactStatements({ DB }, {
    documentId:id, citation,
    sections:[{canonicalKey:'order',heading:'Order',order:0,paragraphs:[{
      anchor:'p1',order:0,text:ruling ?? `The Board ordered the landlord to refund $${amount} after finding the landlord ignored the tenant's repair notice.`
    }]},...(condition?[{canonicalKey:'findings_of_fact',heading:'Housing services',order:1,paragraphs:[
      {anchor:'remedy-p2',order:1,text:condition}]}]:[])]
  }).statements);
  await DB.prepare(`UPDATE documents SET ingestion_state='ready',ingestion_completed_at='now',
      searchable_at='now',published_revision=document_revision WHERE id=?`).bind(id).run();
}

test('focused order returns both exact excerpts when the condition is in a separate section',async t=>{
  const { DB, sqlite }=memoryD1();
  t.after(()=>sqlite.close());
  const outcome='The monthly base rent is reduced by $45.00 due to the unrepaired windows.';
  const end='The tenants’ base rent shall continue to be reduced by $45.00 per month until the broken windows are repaired.';
  await addDecision(DB,'two-sections','T-715',0,outcome,end);
  let calls=0;
  for(const content of [
    'What did the final order require, and were there any conditions?',
    'What did the order require? Any conditions?',
    'Please explain the order and its conditions.',
    'Were there any conditions on the final order?',
    'Summarize this order and the conditions.',
    'What were the conditions of this order?'
  ]){
    const response=await runAssistantChat({DB},{messages:[{role:'user',content}],
      filters:{documentIds:['two-sections']}},{corpusMode:'trusted_plus_provisional',async openRouter(){calls++;throw Error('no generation needed');}});
    assert.equal(calls,0);
    assert.deepEqual(response.claims.map(claim=>claim.evidence[0].quote),[outcome,end],content+' '+response.answer);
    assert.deepEqual(response.claims.map(claim=>claim.evidence[0].paragraphAnchor),['p1','remedy-p2']);
    assert.deepEqual(response.citations.map(row=>row.documentId),['two-sections']);
    assert.equal(response.evidenceStatus,'retrieved_excerpts');
  }
});

test('different issues in the same case never pair solely because the amounts match',()=>{
  const {pairedOrderEvidence,relevantAssistantPassages}=loadTs('src/services/assistant-passages.ts');
  const question='What did the final order require, and were there any conditions?';
  const award={documentId:'same',chunkId:'one',sectionLabel:'Order',text:'The monthly rent is reduced by $80 for loss of heat.'};
  const condition={documentId:'same',chunkId:'two',sectionLabel:'Housing services',text:'Rent shall be reduced by $80 per month until the bathroom window is replaced.'};
  assert.deepEqual(pairedOrderEvidence([award,condition]),[]);
  const p=row=>({...row,snippet:row.text,quoteSource:{chunkText:row.text}});
  const review=rows=>relevantAssistantPassages(question,question,true,[{
    documentId:'same',citation:'T-715',primaryAuthorityPassage:p(award),additionalPassages:rows.map(p)
  }])[0];
  assert.deepEqual(review([condition]).additionalPassages,[]);
  for(const subject of ['heat and the bathroom window','services','the window']){
    const ambiguous={...award,text:award.text.replace('heat',subject)};
    const noSubject={...condition,text:condition.text.replace('the bathroom window','the service')};
    assert.deepEqual(pairedOrderEvidence([ambiguous,subject==='the window'?noSubject:condition]),[]);
  }
  const correct={...condition,text:condition.text.replace('the bathroom window is replaced','heat is restored')};
  assert.deepEqual(pairedOrderEvidence([award,correct]),[award,correct]);
  assert.deepEqual(review([correct]).additionalPassages,[p(correct)]);
  assert.deepEqual(pairedOrderEvidence([award,{...award,chunkId:'three'},correct]),[]);
  assert.deepEqual(review([{...award,chunkId:'three'},correct]).additionalPassages.map(r=>r.chunkId),['three']);
  assert.deepEqual(review([{...award,chunkId:'three',text:award.text.replace('loss of heat','loss of parking')},correct]).additionalPassages.map(r=>r.chunkId),['three']);
});

test('a monthly reduction keeps its explicit end condition with the matching order only',()=>{
  const {relevantAssistantPassages}=loadTs('src/services/assistant-passages.ts');
  const question='What did the final order require, and were there any conditions?';
  const order={sectionLabel:'Order',snippet:'The monthly base rent is reduced by $45.00 due to unrepaired windows.'};
  const provision='The tenants’ base rent shall continue to be reduced by $45.00 per month until the windows have been repaired.';
  const condition={sectionLabel:'Housing services',snippet:provision,quoteSource:{chunkText:provision}};
  const review=(candidate,query=question)=>relevantAssistantPassages(query,query,true,[{
    documentId:'fixture',citation:'T-712',primaryAuthorityPassage:order,additionalPassages:[candidate]
  }])[0];
  assert.deepEqual(review(condition).additionalPassages,[condition]);
  assert.equal(review(condition).primaryAuthorityPassage,order);
  for(const snippet of [provision.replace('$45.00','$145.00'), 'The tenant requested that '+provision,
      'The tenant testified that '+provision, 'In a prior decision, '+provision, provision.replace('per month','per year')]) {
    assert.deepEqual(review({...condition,snippet,quoteSource:{chunkText:snippet}}).additionalPassages,[]);
  }
  assert.deepEqual(review(condition,'What did the final order require?').additionalPassages,[]);
});

test('Explain the order finds the focused conditional remedy and does not substitute another issue', async t => {
  const { DB, sqlite } = memoryD1();
  t.after(() => sqlite.close());
  await addDecision(DB,'other-case','T-711',800);
  const ruling='The tenants’ base rent shall continue to be reduced by $45.00 per month until the owners have repaired the leaking windows.';
  await addDecision(DB,'window-case','T-712',0,ruling);
  const ask=content=>runAssistantChat({DB},{
    messages:[{role:'user',content:'What repair problems led to rent reductions?'},
      {role:'assistant',content:'The window repairs were outstanding.'},{role:'user',content}],
    filters:{documentIds:['window-case']}
  },{corpusMode:'trusted_plus_provisional',async openRouter(messages){
    const evidence=JSON.parse(messages[1].content).evidence;
    assert.deepEqual(evidence.map(item=>item.documentId),['window-case']);
    const {text,quoteId}=evidence[0].quotes[0];
    return {model:'synthetic-order',content:JSON.stringify({claims:[{text,evidence:[{quoteId}]}]})};
  }});
  const result=await ask('What did the final order require, and were there any conditions?');
  assert.equal(result.retrievalContext.resolution,'selected_case');
  assert.equal(result.retrievalContext.query,'T-712');
  assert.deepEqual(result.citations.map(row=>row.documentId),['window-case']);
  assert.equal(result.claims[0].evidence[0].quote,ruling);
  const parking=await ask('What did the final order require about parking, and were there any conditions?');
  assert.deepEqual(parking.citations,[]);
  assert.equal(parking.evidenceStatus,'no_evidence');
  await DB.prepare("UPDATE documents SET searchable_at=NULL WHERE id='window-case'").run();
  const removed=await ask('What did the final order require, and were there any conditions?');
  assert.deepEqual(removed.citations,[]);
  assert.equal(removed.retrievalContext.resolution,'clarification');
});

test('numbered follow-ups retain the displayed citation order across a restored conversation', async t => {
  const { DB, sqlite } = memoryD1();
  t.after(() => sqlite.close());
  const rank = ['retrieved-first','retrieved-second','retrieved-third'];
  for (const [index,id] of rank.entries()) {
    await addDecision(DB,id,`T-${index + 101}`,100*(index + 1));
  }

  const starter = 'Show cases about repair notice';
  let firstCited = [rank[2],rank[0]];
  const prompts = [];
  const context = { corpusMode:'trusted_plus_provisional',async openRouter(messages) {
    const prompt = JSON.parse(messages[1].content);
    prompts.push(prompt);
    const documentIds = prompt.question === starter ? firstCited : [prompt.evidence[0].documentId];
    const claims = documentIds.map(id => {
      const quote = prompt.evidence.find(source => source.documentId === id && source.quotes.length).quotes[0];
      return {text:quote.text,evidence:[{quoteId:quote.quoteId}]};
    });
    return {model:'synthetic-reference-order',content:JSON.stringify({claims})};
  }};
  const rankedSearch = async (env, request, options) => {
    const response = await search(env,request,options);
    return {...response,results:response.results.map(row => ({...row,score:rank.length-rank.indexOf(row.documentId)}))};
  };
  const ask = (messages, previousResearch, filters) =>
    runAssistantChat({DB},{messages,previousResearch,filters},context,rankedSearch);
  const user = content => ({role:'user',content});
  const firstQuestion = user(starter);
  const first = await ask([firstQuestion]);
  const displayOrder = [rank[2],rank[0],rank[1]];
  assert.equal(first.model,'synthetic-reference-order');
  assert.deepEqual(first.citations.map(row => [row.documentId,row.referenceNumber]),[[rank[2],1],[rank[0],2]]);
  assert.deepEqual(first.retrievedSources.map(row => [row.documentId,row.referenceNumber]),displayOrder.map((id,i) => [id,i+1]));
  assert.deepEqual(first.referenceContext.referenceDocumentIds,displayOrder);
  assert.deepEqual(first.referenceContext.activeDocumentIds,firstCited);
  assert.ok(prompts[0].evidence.every(row => row.referenceNumber === undefined));

  // The restored chat sends its saved answer and reference context verbatim.
  const restored = JSON.parse(JSON.stringify({messages:[firstQuestion,{role:'assistant',content:first.answer}],reference:first.referenceContext}));
  const second = await ask([...restored.messages,user('What did the second decision order?')],restored.reference);
  assert.equal(second.retrievalContext.resolution,'ordinal');
  assert.deepEqual(second.retrievalContext.resolvedDocumentIds,[rank[0]]);
  assert.deepEqual(second.citations.map(row => [row.documentId,row.referenceNumber]),[[rank[0],2]]);
  assert.match(second.answer,/refund \$100/);
  assert.deepEqual(second.referenceContext.referenceDocumentIds,displayOrder);
  assert.ok(prompts[1].evidence.every(row => row.referenceNumber === 2));

  const third = await ask([...restored.messages,user('What did the third decision order?')],second.referenceContext);
  assert.deepEqual(third.citations.map(row => [row.documentId,row.referenceNumber]),[[rank[1],3]]);
  assert.deepEqual(third.referenceContext.referenceDocumentIds,displayOrder);

  const focus = {documentIds:[rank[1]]};
  const focused = await ask([...restored.messages,user('What did this decision order?')],second.referenceContext,focus);
  assert.equal(focused.retrievalContext.resolution,'selected_case');
  assert.deepEqual(focused.citations.map(row => row.documentId),[rank[1]]);
  const focusedAgain = await ask([...restored.messages,user('What did this decision order?')],focused.referenceContext,focus);
  assert.deepEqual(focusedAgain.referenceContext.referenceDocumentIds,focused.referenceContext.referenceDocumentIds);
  assert.deepEqual(focusedAgain.citations.map(row => row.documentId),[rank[1]]);

  const earlierChat = {...first.referenceContext,referenceDocumentIds:rank};
  const earlierSecond = await ask([...restored.messages,user('What did the second decision order?')],earlierChat);
  assert.deepEqual(earlierSecond.citations.map(row => [row.documentId,row.referenceNumber]),[[rank[1],2]]);
  assert.deepEqual(earlierSecond.referenceContext.referenceDocumentIds,rank);

  firstCited = [rank[2]];
  const one = await ask([firstQuestion]);
  assert.deepEqual(one.citations.map(row => [row.documentId,row.referenceNumber]),[[rank[2],1]]);
  assert.deepEqual(one.retrievedSources.map(row => row.documentId),displayOrder);
});
