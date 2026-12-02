import assert from 'node:assert/strict';
import test from 'node:test';
import { createPartitionFixture } from './helpers/corpus-partitions.mjs';
import { loadTs } from './helpers/load-ts.mjs';

const { default:worker } = loadTs('src/index.ts');
const { buildDocumentTextArtifactStatements } = loadTs('src/services/ingest.ts');
const { corpusPartitionIndex } = loadTs('src/services/corpus-partitions.ts');
const { runAssistantChat } = loadTs('src/services/assistant-chat.ts');
const { search } = loadTs('src/services/search.ts');
const { requestedAssistantDisposition } = loadTs('src/services/assistant-passages.ts');
const { partitionedSearchWorkPolicy } = loadTs('src/services/search-work-budget.ts');

const site = 'https://beedle.example';
const api = 'https://api.example';
const findings = 'The inspector traced the concealed pipe leaks to a broken supply line behind the kitchen wall. The Board granted the tenant a rent reduction after finding the owner had left the concealed pipe leaks unrepaired.';
const issue = 'concealed pipe leaks';
const chatInput = question => ({messages:[{role:'user',content:question}],limit:6});

async function addDecision(fixture, id, {title, text, date = '2025-01-15', isPublished = true, section}) {
  const index = await corpusPartitionIndex(id);
  const { DB, sqlite } = fixture.stores[index];
  sqlite.prepare(`INSERT INTO documents(id,file_type,jurisdiction,title,citation,source_r2_key,source_link,decision_date,
    created_at,updated_at,ingestion_state,ingestion_completed_at,expected_chunk_count,document_revision,published_revision,searchable_at)
    VALUES(?,'decision_docx','Test',?,?,'source','https://example.invalid',?,'now','now','preparing','now',1,1,?,?)`)
    .run(id,title,id,date,isPublished ? 1 : null,isPublished ? 'now' : null);
  const artifacts = buildDocumentTextArtifactStatements({DB},{documentId:id,citation:id,sections:[section ?? {
    canonicalKey:'findings_of_fact',heading:'Findings of Fact',order:0,paragraphs:[{anchor:'p1',order:0,text}]
  }]});
  await DB.batch(artifacts.statements);
  sqlite.prepare("UPDATE documents SET ingestion_state='ready' WHERE id=?").run(id);
}

function refreshFixtureManifest(fixture) {
  const manifest = JSON.parse(fixture.env.CORPUS_PARTITIONS_JSON);
  for (const partition of manifest.partitions) {
    const { sqlite } = fixture.stores[partition.index];
    const counts = sqlite.prepare('SELECT count(*) AS documents, count(published_revision) AS publishedDocuments FROM documents').get();
    Object.assign(partition, counts, sqlite.prepare('SELECT revision FROM vector_lifecycle_epoch').get());
  }
  manifest.documents = manifest.partitions.reduce((count, part) => count + part.documents, 0);
  manifest.publishedDocuments = manifest.partitions.reduce((count, part) => count + part.publishedDocuments, 0);
  fixture.env.CORPUS_PARTITIONS_JSON = JSON.stringify(manifest);
}

function publicChat(fixture, {measure = false, selectQuote = evidence => evidence[0].quotes[0]} = {}) {
  const prompts = [];
  const env = {...fixture.env,APP_ENV:'production',DEPLOYMENT_READY:'true',CORS_ALLOWED_ORIGINS:site,
    VECTOR_NAMESPACE:'beedle-docs',TELEMETRY_SUCCESS_SAMPLE_RATE:measure ? '1' : '0',
    SOURCE_BUCKET:{get(){throw new Error('Chat should not open original files');}},
    LLM_RATE_LIMIT:{async limit(){return {success:true};}},
    ASSISTANT_MODEL:{async completePublicAssistant(target,messages) {
      assert.equal(target,'production');
      const evidence = JSON.parse(messages[1].content).evidence;
      prompts.push(evidence);
      const {text,quoteId} = selectQuote(evidence);
      return {ok:true,result:{model:'openai/gpt-5-mini',content:JSON.stringify({claims:[{text,evidence:[{quoteId}]}]})}};
    }}
  };
  return {prompts,async ask(question, previous) {
    const input=chatInput(question);
    if(previous) {
      input.messages.unshift({role:'user',content:previous.question},{role:'assistant',content:previous.response.answer});
      input.previousResearch=previous.response.referenceContext;
    }
    const response = await worker.fetch(new Request(`${api}/api/assistant/chat`,{method:'POST',headers:{
      Origin:site,'X-Beedle-Assistant':'1','content-type':'application/json','cf-connecting-ip':'192.0.2.10'
    },body:JSON.stringify(input)}),env,{});
    assert.equal(response.status,200);
    return response.json();
  }};
}

test('signed-out topic retrieval admits an older close match ahead of newer single-term distractors', async t => {
  const fixture = await createPartitionFixture();
  t.after(() => fixture.close());
  const published = 'fixture-leak-ruling';
  await addDecision(fixture,published,{title:'Kitchen plumbing and unrepaired leaks',text:findings,date:'2008-10-09'});
  await addDecision(fixture,'fixture-held-leak-ruling',{title:issue,text:findings,isPublished:false});
  for (let index=0; index<208; index++) {
    await addDecision(fixture,`fixture-pipe-${index}`,{title:'Pipe replacement inventory',text:'The Board considered the tenant petition and granted reductions for other building conditions. The owner delivered a pipe listed on the building inventory.'});
  }
  refreshFixtureManifest(fixture);

  const ordinary = await search(fixture.env,{query:issue,limit:24,corpusMode:'trusted_plus_provisional'},{session:false});
  assert.ok(ordinary.results.every(row => row.documentId !== published));

  const telemetry = t.mock.method(console,'info',() => {});
  const guest = publicChat(fixture,{measure:true});
  const result = await guest.ask('Has the Board ever granted any petitions involving concealed pipe leaks?');
  t.diagnostic(`resolution=${result.retrievalContext.resolution}, retrieved=${result.retrievedCount}, status=${result.evidenceStatus}, modelCalls=${guest.prompts.length}`);
  const operation = telemetry.mock.calls.find(call => call.arguments[0]?.route === '/api/assistant/chat')?.arguments[0];
  assert.ok(operation?.searchWork);
  t.diagnostic(`local duration=${operation.durationMs}ms, work=${JSON.stringify(operation.searchWork)}`);
  for (const key of ['statements','returnedRows','returnedBytes','scoringOperations','pipelinePasses']) {
    assert.ok(operation.searchWork[key] <= partitionedSearchWorkPolicy[key],`${key} stays within the shared policy`);
  }
  assert.equal(result.evidenceStatus,'unverified_claims');
  assert.deepEqual(result.citations.map(row => [row.documentId,row.corpusTier,row.sourceLink]),[[published,'provisional',`${api}/source/${published}`]]);
  assert.equal(guest.prompts.length,1);
  assert.ok(guest.prompts[0].every(row => row.documentId === published));
  const span = result.claims[0].evidence[0];
  assert.ok(span.occurrenceVerified);
  assert.equal(span.sectionLabel,'Findings of Fact');
  assert.equal(span.excerpt.slice(span.start,span.end),span.quote);
  assert.ok(findings.includes(span.quote));
});

test('passage screening leaves room for useful evidence below the initial display limit', async t => {
  const fixture = await createPartitionFixture();
  t.after(() => fixture.close());
  const gold = 'fixture-ordinary-leak-passages';
  await addDecision(fixture,gold,{title:issue,text:findings});
  refreshFixtureManifest(fixture);

  const result = await runAssistantChat(fixture.env,chatInput(issue),{corpusMode:'trusted_plus_provisional'},async (env, request, options) => {
    const decoys = await search(env,{...request,query:'disputed notice',limit:6},options);
    const relevant = await search(env,request,options);
    const candidates = [...decoys.results,...relevant.results];
    assert.equal(candidates.findIndex(row => row.documentId === gold),6);
    return {...relevant,results:candidates.map((row,index) => ({...row,score:candidates.length-index}))};
  });
  t.diagnostic(`retrieved=${result.retrievedCount}, status=${result.evidenceStatus}`);
  assert.equal(result.evidenceStatus,'retrieved_excerpts');
  assert.deepEqual(result.citations.map(row => row.documentId),[gold]);
});

test('ordinary questions with it or other cases get a standalone search in a fresh signed-out chat', async t => {
  const fixture = await createPartitionFixture();
  t.after(() => fixture.close());
  const gold = 'fixture-leak-conversation';
  await addDecision(fixture,gold,{title:issue,text:findings});
  await addDecision(fixture,'fixture-separated-words',{title:'Equipment and record handling',text:'The owner concealed a receipt in a box. A pipe near the sidewalk leaks only when the irrigation timer is on.'});
  refreshFixtureManifest(fixture);
  const guest = publicChat(fixture);

  const standalone = ['When is it necessary to repair concealed pipe leaks?', 'Are there any other cases about concealed pipe leaks?'];
  const responses = [];
  for (const question of standalone) {
    const result = await guest.ask(question);
    t.diagnostic(`${question} resolution=${result.retrievalContext.resolution}, retrieved=${result.retrievedCount}`);
    responses.push(result);
  }
  for (const result of responses) {
    assert.equal(result.retrievalContext.resolution,'standalone');
    assert.deepEqual(result.citations.map(row => row.documentId),[gold]);
  }
  for (const question of ['What did it hold?', 'What did this decision say about concealed pipe leaks?']) {
    const unresolved = await guest.ask(question);
    assert.equal(unresolved.retrievalContext.resolution,'clarification');
  }
  const quoted = await guest.ask('Could you show me published decisions involving "concealed pipe leaks"?');
  assert.deepEqual(quoted.retrievedSources.map(row => row.documentId),[gold]);
  const unavailable = await guest.ask('Did the Board consider chromium isotope ratios?');
  assert.equal(unavailable.evidenceStatus,'no_evidence');
  assert.match(unavailable.answer,/bounded search/);
  assert.deepEqual(unavailable.citations,[]);
  assert.equal(guest.prompts.length,3);
});

test('disposition evidence leads with the decision rather than a request or a general provision', async t => {
  const fixture = await createPartitionFixture();
  t.after(() => fixture.close());
  const gold = 'fixture-elevator-order';
  const other = 'fixture-elevator-controller-order';
  const award = 'The Board granted a rent reduction for the elevator shutdown.';
  const repairOrder = 'The base rent shall continue to be reduced by $42 per month until the landlord repairs the damaged elevator controller.';
  const denied = 'The Board denied the requested rent reduction for the elevator shutdown.';
  const request = 'The tenant requested a rent reduction for the elevator shutdown and asked the Board to grant it.';
  const authority = 'The ordinance authorizes the Board to grant a rent reduction for an elevator shutdown.';
  await addDecision(fixture,gold,{title:'Elevator shutdown',text:`${request} ${authority} ${award}`});
  const justification = 'The damaged elevator controller constitutes a substantial decrease in services warranting a reduction in base rent.';
  await addDecision(fixture,other,{title:'Elevator controller',text:`${justification} ${repairOrder}`});
  await addDecision(fixture,'fixture-elevator-denial',{title:'Elevator shutdown',text:denied});
  await addDecision(fixture,'fixture-elevator-mixed',{title:'Elevator shutdown and roof repairs',text:`The Board granted a rent reduction for roof repairs. ${denied}`});
  await addDecision(fixture,'fixture-elevator-request',{title:'Elevator shutdown',text:request});
  await addDecision(fixture,'fixture-elevator-provision',{title:'Elevator shutdown',text:authority});
  refreshFixtureManifest(fixture);

  const guest = publicChat(fixture);
  const starter = 'Which elevator problems led to a rent reduction?';
  const answer = await guest.ask(starter);
  assert.deepEqual(new Set(answer.retrievedSources.map(source => source.documentId)),new Set([gold,other]));
  assert.ok([award,repairOrder].includes(answer.claims[0].evidence[0].quote));
  assert.deepEqual(new Set(guest.prompts[0].flatMap(source => source.quotes.map(quote => quote.text))),new Set([award,repairOrder]));

  const second=answer.referenceContext.referenceDocumentIds[1];
  const followup=await guest.ask('What did the second decision order?',{question:starter,response:answer});
  assert.equal(followup.retrievalContext.resolution,'ordinal');
  assert.deepEqual(followup.citations.map(row => row.documentId),[second]);

  const comparison = await guest.ask('Has the Board granted or denied any petitions involving the elevator shutdown?');
  const evidence = guest.prompts[2].flatMap(source => source.quotes.map(quote => quote.text));
  assert.ok(comparison.retrievedSources.some(source => source.documentId === gold));
  assert.ok(evidence.includes(award));
  assert.ok(evidence.includes(denied));
});

test('a decision date cannot stand in for an undated petition filing', async t => {
  const fixture = await createPartitionFixture();
  t.after(() => fixture.close());
  const dateOnly = 'This decision was issued on September 19, 2023. The tenant filed a petition and the Board reviewed its exhibits. The hearing was held on August 7, 2023.';
  const filing = 'This hearing concerns a landlord petition filed on Apr. 9, 2018, requesting a determination of allowable charges.';
  await addDecision(fixture,'L193842',{title:'Hearing and decision on building services',text:dateOnly});
  await addDecision(fixture,'L193843',{title:'Hearing and decision on building services',text:`${dateOnly} ${filing}`});
  refreshFixtureManifest(fixture);

  const guest = publicChat(fixture);
  const absent = await guest.ask('When was the tenant petition filed in L193842?');
  assert.equal(absent.evidenceStatus,'no_evidence');
  assert.deepEqual(absent.citations,[]);
  assert.equal(guest.prompts.length,0);
  const supported = await guest.ask('On what exact calendar date did the landlord file the petition in L193843?');
  assert.equal(supported.evidenceStatus,'unverified_claims');
  assert.equal(supported.claims[0].evidence[0].quote,filing);
  assert.equal(guest.prompts.length,1);
});

test('a named-case authorization leads with its operative schedule rather than a general table summary', async t => {
  const fixture = await createPartitionFixture();
  t.after(() => fixture.close());
  const authorization = 'The owner is authorized to apply the amounts shown in Schedule F for documented utility and maintenance expenses.';
  const summary = 'The amounts for utility and maintenance expenses are summarized in Schedule F.';
  await addDecision(fixture,'L193844',{title:'Utility and maintenance expense decision',text:`${summary} ${authorization}`});
  const invalid = 'The notice was invalid because the required relocation paperwork was never served.';
  await addDecision(fixture,'fixture-relocation-determination',{title:'Missing relocation paperwork and invalid notice',text:invalid});
  await addDecision(fixture,'fixture-relocation-prospective',{title:'Missing relocation paperwork and invalid notice',text:'If relocation paperwork is missing, the notice is invalid.'});
  refreshFixtureManifest(fixture);

  const guest = publicChat(fixture);
  const result = await guest.ask('What did L193844 authorize for utility and maintenance expenses?');
  assert.equal(result.retrievalContext.resolution,'selected_case');
  assert.equal(result.claims[0].evidence[0].quote,authorization);

  const example = await guest.ask('Give an example where missing relocation paperwork made the notice invalid.');
  assert.deepEqual(example.retrievedSources.map(source => source.documentId),['fixture-relocation-determination']);
  assert.equal(example.claims[0].evidence[0].quote,invalid);
});

test('validity alternatives do not activate adverse-only retrieval', () => {
  assert.equal(requestedAssistantDisposition('Show me cases where the notice was valid or invalid.',false),null);
  assert.equal(requestedAssistantDisposition('Show me examples where the rent increase was unlawful versus lawful.',false),null);
  assert.equal(requestedAssistantDisposition('Show me cases where the notice was not valid.',false),'unfavorable');
});

test('a temporal question appends the adjacent causal ruling and preserves prior quotes and the exact link', async t => {
  const fixture=await createPartitionFixture();
  t.after(() => fixture.close());
  const ruling='The tenant’s request for a filing extension after the deadline is granted because the filing office was closed that day.';
  const context=[
    'The tenant sought to receive a filing extension after the deadline and submitted a public office closure notice.',
    'If a tenant requests a filing extension after the deadline, the filing extension may be denied because the deadline has expired.',
    'The tenant alleged that a filing extension after the deadline was granted because the filing office was inaccessible.'
  ];
  const unrelated='The tenant’s request for a parking permit is denied because the parking lot closed early.';
  for(const [id,last] of [['fixture-causal-filing-ruling',ruling],['fixture-causal-unrelated-ruling',unrelated]]) {
    await addDecision(fixture,id,{title:'Filing extension after the deadline',section:{
      canonicalKey:'order',heading:'Order',order:0,paragraphs:[
        {anchor:'order-p1',order:0,text:context.join(' ')},
        {anchor:'order-p2',order:1,text:last}
      ]
    }});
  }
  refreshFixtureManifest(fixture);

  const guest=publicChat(fixture,{selectQuote:evidence => evidence.flatMap(source=>source.quotes).find(choice=>choice.text===ruling)});
  const response=await guest.ask('May the tenant receive a filing extension after the deadline?');
  const quotesFor=id=>guest.prompts[0].find(source=>source.documentId===id).quotes.map(choice=>choice.text);
  assert.deepEqual(quotesFor('fixture-causal-filing-ruling'),[...context,ruling]);
  assert.deepEqual(quotesFor('fixture-causal-unrelated-ruling'),context);
  assert.equal(response.evidenceStatus,'unverified_claims');
  const span=response.claims[0].evidence[0];
  assert.equal(span.quote,ruling);
  assert.equal(span.paragraphAnchor,'order-p2');
  assert.equal(span.excerpt.slice(span.start,span.end),ruling);
});
