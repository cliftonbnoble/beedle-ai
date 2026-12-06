import assert from 'node:assert/strict';
import test from 'node:test';
import { createPartitionFixture } from './helpers/corpus-partitions.mjs';
import { loadTs } from './helpers/load-ts.mjs';

const { buildDocumentTextArtifactStatements } = loadTs('src/services/ingest.ts');
const { corpusPartitionIndex } = loadTs('src/services/corpus-partitions.ts');
const { search } = loadTs('src/services/search.ts');
const { newSearchWorkBudget } = loadTs('src/services/search-work-budget.ts');

async function addDecision(fixture, id, title, text, date) {
  const index = await corpusPartitionIndex(id);
  const { DB, sqlite } = fixture.stores[index];
  sqlite.prepare(`INSERT INTO documents(id,file_type,jurisdiction,title,citation,source_r2_key,source_link,decision_date,
    created_at,updated_at,ingestion_state,ingestion_completed_at,expected_chunk_count,document_revision,published_revision,searchable_at)
    VALUES(?,'decision_docx','Test',?,?,'source','https://example.invalid',?,'now','now','preparing','now',1,1,1,'now')`)
    .run(id,title,id,date);
  await DB.batch(buildDocumentTextArtifactStatements({DB},{documentId:id,citation:id,sections:[{
    canonicalKey:'findings_of_fact',heading:'Findings of Fact',order:0,paragraphs:[{anchor:'p1',order:0,text}]
  }]}).statements);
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

test('assistant discovery retains a distinctive older ruling amid recent multi-concept matches', async t => {
  const fixture = await createPartitionFixture();
  t.after(() => fixture.close());
  const older = 'older-wiring-relief';
  await addDecision(fixture, older, 'Electrical wiring fire and circuit breaker failure',
    'Faulty electrical wiring sparked a fire when the circuit breaker failed. The circuit breaker and wiring were unsafe. The Board granted a rent reduction for the electrical fire and dangerous wiring.', '2006-08-13');
  const recentText = 'Rent reduction was requested for storage access. The electrical wiring inspection was complete. The breaker was listed on the inventory. A fire escape map was emailed later. The Board denied the petition because it found the storage access still met the lease terms.';
  for (let index = 0; index < 208; index++) {
    await addDecision(fixture, `recent-inventory-${index}`, 'Rent reduction for moving boxes', recentText, '2025-05-18');
  }
  const historicalCompanion = 'earlier-wiring-archive';
  await addDecision(fixture, historicalCompanion, 'Older wiring inspection', 'A rent reduction could be available after the incident. Faulty electrical wiring likely caused a fire. The Board inspector noted that a breaker was missing after fixtures were removed.', '1997-07-12');
  refreshManifest(fixture);
  const request = {query:'electrical wiring breaker fire rent reduction',limit:24,corpusMode:'trusted_plus_provisional',filters:{approvedOnly:false}};
  const standard = await search(fixture.env,request,{session:false});
  assert.equal(standard.results.length,24);
  // With C1 BM25 partitioned discovery, standard search also surfaces the distinctive older ruling.
  assert.ok(standard.results.some(row => row.documentId === older));

  const env = {...fixture.env,SEARCH_WORK_BUDGET:newSearchWorkBudget(fixture.env)};
  const ordinaryQuestion = await search(env,request,{session:false,assistantTopic:true});
  t.diagnostic(`work=${JSON.stringify(env.SEARCH_WORK_BUDGET.snapshot())}`);
  assert.ok(ordinaryQuestion.results.slice(0,6).some(row => row.documentId === older));
  const primaryRank = ordinaryQuestion.results.findIndex(row => row.documentId === older);
  const companionRank = ordinaryQuestion.results.findIndex(row => row.documentId === historicalCompanion);
  assert.ok(companionRank === -1 || primaryRank < companionRank);

  const historical = await search(fixture.env,request,{session:false,assistantTopic:true,assistantPreferOlder:true});
  assert.deepEqual(new Set(historical.results.slice(0,2).map(row => row.documentId)),new Set([older,historicalCompanion]));

  const contingentText = 'Electrical wiring, breaker failure, and fire were listed as hypothetical examples. A rent reduction for electrical wiring, breaker failure, and fire may be granted if a future inspection confirms those conditions.';
  for (let index = 0; index < 16; index++) {
    await addDecision(fixture, `conditional-wiring-${index}`, 'Electrical wiring breaker fire rent reduction', contingentText, '2025-06-08');
  }
  refreshManifest(fixture);
  const granted = await search(fixture.env,request,{session:false,assistantTopic:true,assistantDisposition:'favorable'});
  assert.equal(granted.results[0]?.documentId,older);
  const reductions = await search(fixture.env,request,{session:false,assistantTopic:true,assistantDisposition:'rent_reduction'});
  assert.equal(reductions.results[0]?.documentId,older);
  const denied = await search(fixture.env,request,{session:false,assistantTopic:true,assistantDisposition:'unfavorable'});
  assert.ok(denied.results.length && !denied.results.some(row => row.documentId === older));
});
