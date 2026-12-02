import assert from 'node:assert/strict';
import test from 'node:test';
import { memoryD1 } from './helpers/d1-memory.mjs';
import { loadTs } from './helpers/load-ts.mjs';

const { runAssistantChat } = loadTs('src/services/assistant-chat.ts');
const { buildDocumentTextArtifactStatements } = loadTs('src/services/ingest.ts');
const { search } = loadTs('src/services/search.ts');

async function addDecision(DB, id, citation, amount) {
  await DB.prepare(`INSERT INTO documents(id,file_type,jurisdiction,title,citation,source_r2_key,source_link,
      created_at,updated_at,ingestion_state,expected_chunk_count)
    VALUES(?,'decision_docx','Test',?,?,'source','https://example.invalid','now','now','preparing',1)`)
    .bind(id,`Repair notice decision ${citation}`,citation).run();
  await DB.batch(buildDocumentTextArtifactStatements({ DB }, {
    documentId:id, citation,
    sections:[{canonicalKey:'order',heading:'Order',order:0,paragraphs:[{
      anchor:'p1',order:0,text:`The Board ordered the landlord to refund $${amount} after finding the landlord ignored the tenant's repair notice.`
    }]}]
  }).statements);
  await DB.prepare(`UPDATE documents SET ingestion_state='ready',ingestion_completed_at='now',
      searchable_at='now',published_revision=document_revision WHERE id=?`).bind(id).run();
}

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
