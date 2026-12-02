import assert from 'node:assert/strict';
import test from 'node:test';
import { createPartitionFixture } from './helpers/corpus-partitions.mjs';
import { loadTs } from './helpers/load-ts.mjs';

const { buildDocumentTextArtifactStatements } = loadTs('src/services/ingest.ts');
const { corpusPartitionIndex } = loadTs('src/services/corpus-partitions.ts');
const { search } = loadTs('src/services/search.ts');
const { runAssistantChat } = loadTs('src/services/assistant-chat.ts');
const { newSearchWorkBudget, partitionedSearchWorkPolicy } = loadTs('src/services/search-work-budget.ts');

const judge = 'Andrew Yick';
const early = 'early-invalidation';
const later = 'later-invalidation';
const outside = 'outside-judge-invalidation';

async function addDecision(fixture, id, { text, date = '2025-05-18', author = judge }) {
  const { DB, sqlite } = fixture.stores[await corpusPartitionIndex(id)];
  sqlite.prepare(`INSERT INTO documents(id,file_type,jurisdiction,title,citation,source_r2_key,source_link,author_name,decision_date,
    created_at,updated_at,ingestion_state,ingestion_completed_at,expected_chunk_count,document_revision,published_revision,searchable_at)
    VALUES(?,'decision_docx','Test','Late fee notice',?,'source','https://example.invalid',?,?,'now','now','preparing','now',1,1,1,'now')`)
    .run(id,id,author,date);
  const { statements } = buildDocumentTextArtifactStatements({DB},{documentId:id,citation:id,sections:[{
    canonicalKey:'order',heading:'Order',order:0,paragraphs:[{anchor:'p1',order:0,text}]
  }]});
  await DB.batch(statements);
  sqlite.prepare("UPDATE documents SET ingestion_state='ready' WHERE id=?").run(id);
}

function refreshManifest(fixture) {
  const manifest = JSON.parse(fixture.env.CORPUS_PARTITIONS_JSON);
  for (const partition of manifest.partitions) {
    const { sqlite } = fixture.stores[partition.index];
    Object.assign(partition,sqlite.prepare('SELECT count(*) AS documents, count(published_revision) AS publishedDocuments FROM documents').get(),
      sqlite.prepare('SELECT revision FROM vector_lifecycle_epoch').get());
  }
  manifest.documents = manifest.partitions.reduce((total, part) => total + part.documents,0);
  manifest.publishedDocuments = manifest.documents;
  fixture.env.CORPUS_PARTITIONS_JSON = JSON.stringify(manifest);
}

test('Assistant discovery prefers actual adverse notice rulings within the requested judge and date bounds', async t => {
  const fixture = await createPartitionFixture();
  t.after(() => fixture.close());
  const original = 'The Board found the late fee notice was invalid because the landlord served the notice after the deadline.';
  const latest = 'The Board found the late fee notice was not lawful because service occurred after the deadline.';
  await addDecision(fixture,early,{text:original,date:'2006-08-13'});
  await addDecision(fixture,later,{text:latest});
  await addDecision(fixture,outside,{text:original,date:'2005-03-11',author:'Erin E. Katayama'});
  await addDecision(fixture,'prospective-rule',{text:'If service occurs after the deadline, a late fee notice is invalid.'});
  await addDecision(fixture,'unrelated-grant',{text:'The late fee notice was served before the deadline. The Board granted an award for damage to the tenant\'s belongings.'});
  await addDecision(fixture,'unrelated-denial',{text:'The late fee notice was timely and listed the correct late fee, but the Board denied a separate claim for damage.'});
  for (let index=0;index<128;index++) {
    await addDecision(fixture,`timely-fee-${index}`,{text:'The landlord served the late fee notice on time. The notice listed the correct late fee amount and the tenant had paid it.'});
  }
  refreshManifest(fixture);

  const request = {query:'late fee notice service deadline',limit:24,corpusMode:'trusted_plus_provisional',
    filters:{approvedOnly:false,judgeNames:[judge]}};
  const env = {...fixture.env,SEARCH_WORK_BUDGET:newSearchWorkBudget(fixture.env)};
  const results = await search(env,request,{session:false,assistantTopic:true,assistantDisposition:'unfavorable'});
  assert.ok(results.results.slice(0,6).some(row => row.documentId===early));
  assert.ok(results.results.slice(0,6).some(row => row.documentId===later));
  assert.ok(results.results.every(row => row.documentId!==outside));
  const work = env.SEARCH_WORK_BUDGET.snapshot();
  for (const key of ['statements','returnedRows','returnedBytes','scoringOperations','pipelinePasses']) {
    assert.ok(work[key]<=partitionedSearchWorkPolicy[key],`${key} stays in budget`);
  }
  t.diagnostic(`unfiltered years, one judge: ${JSON.stringify(work)}`);

  const context = {corpusMode:'trusted_plus_provisional'};
  const first = 'Show me cases where a late fee notice was invalid because it was served after the deadline.';
  const second = 'Could you give me an example where a late fee notice was not lawful because service was late?';
  for (const [question,dateFilter,expected,quote] of [
    [first,{toDate:'2024-12-31'},early,original],
    [second,{fromDate:'2025-01-01'},later,latest]
  ]) {
    const scopedEnv = {...fixture.env,SEARCH_WORK_BUDGET:newSearchWorkBudget(fixture.env)};
    const result = await runAssistantChat(scopedEnv,{messages:[{role:'user',content:question}],filters:{judgeNames:[judge],...dateFilter}},context);
    t.diagnostic(`scoped ${JSON.stringify(dateFilter)}: ${JSON.stringify(scopedEnv.SEARCH_WORK_BUDGET.snapshot())}`);
    assert.deepEqual(result.citations.map(row => row.documentId),[expected]);
    assert.equal(result.claims[0].evidence[0].quote,quote);
    assert.ok(result.retrievedSources.every(row => row.documentId!==outside));
  }
});
