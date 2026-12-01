import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync,readdirSync} from 'node:fs';
import {createHash} from 'node:crypto';
import {createPartitionFixture} from './helpers/corpus-partitions.mjs';
import {readyReviewerQueue} from './helpers/reviewer-queue.mjs';
import {loadTs} from './helpers/load-ts.mjs';
import {contract,preflight,targetFingerprint,validatePreviewEvidence} from '../scripts/lib/release-preflight.mjs';
import {fingerprint} from '../scripts/lib/release-contract.mjs';
import {corpusPartitionPolicy,parseCorpusPartitionManifest,partitionProofQuery,partitionIntegrityCommands,partitionResourceClaimQuery,
 assertReviewedDraftRouting,partitionProofProblems,reviewedDraftProofQuery,composeReviewedBatch,partitionReviewedProofQuery,
 assertReviewedBatchInventory} from '../scripts/lib/corpus-partition-contract.mjs';
const {corpusRestorationSql}=loadTs('src/services/corpus-restoration-schema.ts');
const {corpusReviewCacheSql}=loadTs('src/services/corpus-review-cache.ts');
const {inspectReleaseReadiness}=loadTs('src/services/release-readiness.ts');
const config=JSON.parse(readFileSync(new URL('../wrangler.json',import.meta.url),'utf8'));
const hash=x=>createHash('sha256').update(x).digest('hex');
const resourceId=index=>'00000000-0000-4000-8000-'+String(100+index).padStart(12,'0');

async function setup({successor=false,prepareReviewed}={}){
 const f=await createPartitionFixture({reviewed:Boolean(prepareReviewed)});
 let reviewed=[];
 if(successor){
  const parent=JSON.parse(f.env.CORPUS_PARTITIONS_JSON);
  const {sourceManifestSha256,restoreOwnerId,restorePlanSha256}=parent;
  const raw={...parent,version:2,sourceManifestSha256:hash('successor sources'),
   restoreOwnerId:crypto.randomUUID(),restorePlanSha256:hash('successor plan'),
   inheritedSeals:[{sourceManifestSha256,restoreOwnerId,restorePlanSha256}],
   partitions:parent.partitions.map(p=>[p.documents,p.publishedDocuments,p.revision,resourceId(p.index),p.index===0?null:0])};
  if(prepareReviewed)reviewed=await prepareReviewed(f,raw);
  f.env.CORPUS_PARTITIONS_JSON=JSON.stringify(raw);
 }
 const manifest=parseCorpusPartitionManifest(f.env.CORPUS_PARTITIONS_JSON);
 for(const [index,s] of f.stores.entries()){
  await readyReviewerQueue({DB:s.DB});
  s.sqlite.exec('CREATE TABLE d1_migrations(id INTEGER PRIMARY KEY,name TEXT NOT NULL)');
  for(const name of readdirSync(new URL('../migrations/',import.meta.url)).filter(x=>x.endsWith('.sql')).sort())s.sqlite.prepare('INSERT INTO d1_migrations(name) VALUES(?)').run(name);
  for(const sql of corpusRestorationSql)s.sqlite.exec(sql);
  const seal=manifest.partitions[index].inheritedSeal||manifest;
  const document=reviewed.find(row=>row.partitionIndex===index);
  s.sqlite.prepare('INSERT INTO beedle_restore_owner VALUES(1,?,?,?,?,?,32,1,1,?,?,?,?)').run(seal.restoreOwnerId,seal.restorePlanSha256,seal.sourceManifestSha256,manifest.catalogSha256,index,document?'building':'sealed','now','now',null);
  if(document){
   const legacy=manifest.reviewedBatch.legacyPartition===index;
   const filename=legacy?'reviewed-release-draft.sql':'reviewed-release-documents.sql';
   s.sqlite.exec(readFileSync(new URL('../release/'+filename,import.meta.url),'utf8'));
   const fields=[document.documentId,document.documentRevision,document.reviewSha256,document.sourceSha256,document.ownerId,document.planSha256];
   if(legacy)s.sqlite.prepare('INSERT INTO beedle_reviewed_release_draft VALUES(1,?,?,?,?,?,?)').run(...fields);
   else s.sqlite.prepare('INSERT INTO beedle_reviewed_release_documents VALUES(?,?,?,?,?,?)').run(...fields);
   s.sqlite.prepare("UPDATE beedle_restore_owner SET phase='sealed'").run();
  }
  if(successor){
   s.sqlite.exec('CREATE TABLE beedle_restore_resource_claim(singleton INTEGER PRIMARY KEY,owner_id TEXT NOT NULL,partition_index INTEGER NOT NULL,resource_id TEXT NOT NULL)');
   s.sqlite.prepare('INSERT INTO beedle_restore_resource_claim VALUES(1,?,?,?)').run(seal.restoreOwnerId,index,resourceId(index));
  }
  const commands={metadata:"INSERT INTO search_metadata_substrings(search_metadata_substrings,rank) VALUES('integrity-check',1)",body:"INSERT INTO search_body_substrings(search_body_substrings,rank) VALUES('integrity-check',1)",phrase:"INSERT INTO search_chunks_fts(search_chunks_fts,rank) VALUES('integrity-check',1)",physical:'PRAGMA quick_check',foreign_keys:'PRAGMA foreign_key_check'};
  for(const [kind,sql] of Object.entries(commands)){
   const rows=/^PRAGMA/.test(sql)?s.sqlite.prepare(sql).all():(s.sqlite.exec(sql),[]);
   if(kind==='physical')assert.deepEqual(rows.map(x=>Object.values(x)[0]),['ok']);
   if(kind==='foreign_keys')assert.equal(rows.length,0);
   s.sqlite.prepare('INSERT INTO beedle_restore_integrity VALUES(?,?,?,?,?,?,?,?,?,?,?)').run(kind,seal.restoreOwnerId,seal.restorePlanSha256,manifest.partitions[index].revision,crypto.randomUUID(),hash(sql),'passed',1,hash(JSON.stringify(rows)),'now','now');
  }
  s.sqlite.prepare('INSERT INTO beedle_restore_integrity VALUES(?,?,?,?,?,?,?,?,?,?,?)').run('source_sha',seal.restoreOwnerId,seal.restorePlanSha256,manifest.partitions[index].revision,crypto.randomUUID(),partitionIntegrityCommands.source_sha.sha256,'passed',1,hash('fixture-original-sha-checked-in-source-tests'),'now','now');
 }
 const sqlite=f.stores[0].sqlite;for(const sql of corpusReviewCacheSql)sqlite.exec(sql);
 for(const s of f.stores)for(const row of s.sqlite.prepare('SELECT * FROM reviewer_queue_state').all()){
  const columns=Object.keys(row);sqlite.prepare(`INSERT INTO beedle_corpus_review_rows(${columns.join(',')}) VALUES(${columns.map(()=>'?').join(',')})`).run(...columns.map(k=>row[k]));
 }
 sqlite.exec('INSERT INTO beedle_corpus_review_groups SELECT group_key,COUNT(*) FROM beedle_corpus_review_rows GROUP BY group_key');
 sqlite.prepare('INSERT INTO beedle_corpus_review_control VALUES(1,?,?,?,?,?,?,?)').run(manifest.partitions[0].revision,contract.reviewerPolicyVersion,'legacy',hash(f.env.CORPUS_PARTITIONS_JSON),hash('synthetic-review-rows'),'ready',32);
 const selected=structuredClone(config);const target=selected.env.preview;target.vars={...target.vars,DEPLOYMENT_READY:'true',CORPUS_PARTITIONS_JSON:f.env.CORPUS_PARTITIONS_JSON,
  CORPUS_COLLECTION_INVENTORY:JSON.stringify({inventoryDocuments:manifest.documents,
   sourceManifestSha256:manifest.sourceManifestSha256,restorePlanSha256:manifest.restorePlanSha256}),
  CORS_ALLOWED_ORIGINS:'https://preview.example.com',SOURCE_PROXY_BASE_URL:'https://preview-api.example.com'};
 target.d1_databases=manifest.partitions.map((part,index)=>({binding:part.binding,database_name:'synthetic-partition-'+index,database_id:resourceId(index)}));
 delete target.ai;target.vectorize=[];target.queues.consumers=[];target.triggers={crons:[]};
 f.env={...target.vars,...f.env,APP_ENV:'preview',RELEASE_REVISION:'a'.repeat(40),RELEASE_CONFIG_SHA256:'b'.repeat(64)};
 const execute=async(queries,binding='DB')=>{const index=manifest.partitions.findIndex(p=>p.binding===binding);return queries.map(sql=>f.stores[index].sqlite.prepare(sql).all());};
 return{...f,manifest,config:selected,execute};
}

test('runtime and CLI require every complete owned partition and the global cache, without writes',async()=>{
 const f=await setup();try{
  assert.deepEqual(contract.partitionPolicy,corpusPartitionPolicy);
  for(const row of Object.values(partitionIntegrityCommands))assert.equal(hash(row.command),row.sha256);
  const changes=f.stores.map(s=>s.sqlite.prepare('SELECT total_changes() n').get().n);
  const runtime=await inspectReleaseReadiness(f.env);assert.equal(runtime.ready,true,JSON.stringify(runtime));assert.equal(runtime.partitionCount,32);assert.equal(runtime.documents,32);
  const cli=await preflight(f.config,'preview',{execute:f.execute});assert.equal(cli.ready,true);assert.equal(cli.partitionContract,runtime.partitionContract);assert.equal(cli.corpusRevision,runtime.corpusRevision);
  assert.deepEqual(f.stores.map(s=>s.sqlite.prepare('SELECT total_changes() n').get().n),changes);
  f.stores[31].sqlite.exec('DROP TRIGGER documents_substring_insert');
  assert.equal((await inspectReleaseReadiness(f.env)).ready,false);await assert.rejects(preflight(f.config,'preview',{execute:f.execute}),/schema/);
 }finally{f.close();}
});

test('unknown owner, missing acknowledgment, partial count and any unsealed partition refuse promotion',async()=>{
 const f=await setup();try{
  for(const change of [row=>({...row,owner_id:crypto.randomUUID()}),row=>({...row,acknowledged_proofs:5}),row=>({...row,actual_documents:0}),row=>({...row,phase:'verifying'})]){
   const original=f.stores[31].DB.prepare;
   f.stores[31].DB.prepare=sql=>{const prepared=original(sql);if(sql===partitionProofQuery){const first=prepared.first;prepared.first=async()=>change(await first.call(prepared));}return prepared;};
   assert.equal((await inspectReleaseReadiness(f.env)).ready,false);
   f.stores[31].DB.prepare=original;
   await assert.rejects(preflight(f.config,'preview',{execute:async(queries,binding)=>{const rows=await f.execute(queries,binding);return binding==='CORPUS_DB_31'&&queries[0]===partitionProofQuery?[[change(rows[0][0])]]:rows;}}),/restoration_proof/);
  }
  const duplicate=structuredClone(f.config);duplicate.env.preview.d1_databases[31].database_id=duplicate.env.preview.d1_databases[0].database_id;
  await assert.rejects(preflight(duplicate,'preview',{execute:f.execute}),/Aliased/);
  const manifest=structuredClone(f.manifest);manifest.partitions[31].revision++;
  const drift={...f.env,CORPUS_PARTITIONS_JSON:JSON.stringify(manifest)};assert.equal((await inspectReleaseReadiness(drift)).ready,false);
  f.stores[0].sqlite.exec("UPDATE beedle_corpus_review_control SET phase='building'");
  assert.equal((await inspectReleaseReadiness(f.env)).ready,false);await assert.rejects(preflight(f.config,'preview',{execute:f.execute}),/review_cache/);
 }finally{f.close();}
});

test('restoration claims and acknowledged results cannot be rewritten, reset or removed',async()=>{
 const f=await setup();try{
  const s=f.stores[0].sqlite;
  for(const sql of ["UPDATE beedle_restore_owner SET owner_id='different'","DELETE FROM beedle_restore_owner","UPDATE beedle_restore_integrity SET status='claimed' WHERE kind='body'","DELETE FROM beedle_restore_integrity WHERE kind='body'","UPDATE beedle_restore_integrity SET corpus_revision=2 WHERE kind='body'"])
   assert.throws(()=>s.exec(sql),/immutable/);
  const m=JSON.parse(f.env.CORPUS_PARTITIONS_JSON);m.restoreOwnerId='unowned';assert.throws(()=>parseCorpusPartitionManifest(JSON.stringify(m)),/Invalid/);
 }finally{f.close();}
});


test('successor admission preserves inherited seals and verifies the exact physical databases',async()=>{
 const f=await setup({successor:true});try{
  assert.ok(Buffer.byteLength(f.env.CORPUS_PARTITIONS_JSON)<=5_000);
  assert.equal((await inspectReleaseReadiness(f.env)).ready,true);
  assert.equal((await preflight(f.config,'preview',{execute:f.execute})).ready,true);
  const swapped=structuredClone(f.config);
  swapped.env.preview.d1_databases[31].database_id=crypto.randomUUID();
  await assert.rejects(preflight(swapped,'preview',{execute:f.execute}),/resource declaration/);
  await assert.rejects(preflight(f.config,'preview',{execute:async(queries,binding)=>{
   const results=await f.execute(queries,binding);
   if(binding==='CORPUS_DB_31'&&queries.includes(partitionResourceClaimQuery))results[1][0].resource_id=crypto.randomUUID();
   return results;
  }}),/resource_claim/);
  f.stores[31].sqlite.prepare('UPDATE beedle_restore_resource_claim SET resource_id=?').run(crypto.randomUUID());
  assert.ok((await inspectReleaseReadiness(f.env)).problems.includes('partition:31:resource_claim'));
 }finally{f.close();}
});

test('successor declarations reject duplicate resources, invalid seal indices and inherited coordinators',async()=>{
 const f=await setup({successor:true});try{
  for(const tamper of [
   m=>{m.partitions[31][3]=m.partitions[30][3];},
   m=>{m.partitions[31][4]=1;},
   m=>{m.partitions[0][4]=0;},
   m=>{m.inheritedSeals.push({...m.inheritedSeals[0],restorePlanSha256:hash('unused')});},
  ]){
   const m=JSON.parse(f.env.CORPUS_PARTITIONS_JSON);
   tamper(m);
   assert.throws(()=>parseCorpusPartitionManifest(JSON.stringify(m)));
  }
 }finally{f.close();}
});

test('a reviewed successor allows one exact sealed draft and preserves zero approvals on inherited partitions',async()=>{
 const f=await setup({successor:true});try{
  const raw=JSON.parse(f.env.CORPUS_PARTITIONS_JSON);
  let documentId;
  do documentId='doc_'+crypto.randomUUID(); while (Number.parseInt(hash(documentId).slice(0,8),16)%32!==0);
  raw.reviewedDraft={partitionIndex:0,documentId,documentRevision:2,reviewSha256:hash('review'),sourceSha256:hash('source')};
  const manifest=parseCorpusPartitionManifest(JSON.stringify(raw));await assertReviewedDraftRouting(manifest);
  const {sqlite}=f.stores[0];
  const proof={...sqlite.prepare(partitionProofQuery).get(),human_approval_rows:1};
  const claim=sqlite.prepare(partitionResourceClaimQuery).get();
  const draft={...manifest.reviewedDraft,ownerId:manifest.restoreOwnerId,planSha256:manifest.restorePlanSha256};
  assert.deepEqual(partitionProofProblems(manifest,0,proof,claim,draft),[]);
  for(const drift of [{...draft,reviewSha256:hash('another review')},{...draft,sourceSha256:hash('another source')},
   {...draft,documentRevision:3},{...draft,documentId:'doc_'+crypto.randomUUID()},null]){
    assert.deepEqual(partitionProofProblems(manifest,0,proof,claim,drift),['partition:0:reviewed_draft_proof']);
  }
  assert.deepEqual(partitionProofProblems(manifest,0,{...proof,human_approval_rows:2},claim,draft),['partition:0:restoration_proof']);
  assert.deepEqual(partitionProofProblems(f.manifest,0,proof,claim,draft),['partition:0:restoration_proof']);
  const inherited=f.stores[1].sqlite;
  assert.deepEqual(partitionProofProblems(manifest,1,{...inherited.prepare(partitionProofQuery).get(),human_approval_rows:1},
   inherited.prepare(partitionResourceClaimQuery).get()),['partition:1:restoration_proof']);
  const oldDraft={...raw.reviewedDraft,partitionIndex:1};
  assert.throws(()=>parseCorpusPartitionManifest(JSON.stringify({...raw,reviewedDraft:oldDraft})),/reviewed draft/);
  await assert.rejects(assertReviewedDraftRouting({...manifest,reviewedDraft:oldDraft}),/route/);
  sqlite.exec(readFileSync(new URL('../release/reviewed-release-draft.sql',import.meta.url),'utf8'));
  assert.equal(sqlite.prepare(reviewedDraftProofQuery).get(),undefined);
  const preview=f.config.env.preview.vars;
  preview.CORPUS_PARTITIONS_JSON=JSON.stringify(raw);
  f.config.env.production.vars.CORPUS_PARTITIONS_JSON=preview.CORPUS_PARTITIONS_JSON;
  const revision='a'.repeat(40);
  const report={version:1,environment:'preview',passed:true,codeRevision:revision,contractSha256:await fingerprint(contract),
   configSha256:await targetFingerprint(f.config,'preview'),capability:'lexical_only',partitionContract:corpusPartitionPolicy.id,
   partitionCount:32,corpusReadOnly:true,publicationPolicy:'reviewed-draft-v1',reviewedDraftSha256:raw.reviewedDraft.reviewSha256,
   checks:{readiness:true,positive:1,negative:1,filtered:1,source:1,reviewedDraft:true},completedAt:new Date().toISOString()};
  assert.equal(await validatePreviewEvidence(f.config,revision,report),report);
  await assert.rejects(validatePreviewEvidence(f.config,revision,{...report,reviewedDraftSha256:hash('different')}),/preview proof/);
  await assert.rejects(validatePreviewEvidence(f.config,revision,{...report,checks:{...report.checks,reviewedDraft:false}}),/preview proof/);
  f.config.env.production.vars.CORPUS_PARTITIONS_JSON=JSON.stringify({...raw,reviewedDraft:{...raw.reviewedDraft,sourceSha256:hash('different')}});
  await assert.rejects(validatePreviewEvidence(f.config,revision,report),/preview proof/);
 }finally{f.close();}
});

test('batch release preserves sealed review history and verifies each new review in runtime and CLI',async()=>{
 let planned;
 const f=await setup({successor:true,prepareReviewed:async(f,raw)=>{
  raw.partitions[2][4]=null;
  const documents=[0,1,2].map(partitionIndex=>{
   const sqlite=f.stores[partitionIndex].sqlite,documentId=f.ids[partitionIndex],sourceSha256=hash(documentId+' source');
   sqlite.prepare("UPDATE documents SET reference_catalog_version='legacy' WHERE id=?").run(documentId);
   sqlite.prepare("UPDATE documents SET qc_required_confirmed=1 WHERE id=?").run(documentId);
   sqlite.prepare(`UPDATE documents SET approved_at='now',approved_revision=document_revision,
     approval_policy_version='reviewer-policy-1',published_revision=document_revision,searchable_at='now' WHERE id=?`).run(documentId);
   sqlite.prepare('INSERT OR REPLACE INTO source_records VALUES(?,?,1)').run(documentId,documentId);
   sqlite.prepare("INSERT OR REPLACE INTO document_source_revisions VALUES(?,?,1,NULL,?,'verified_upload')").run(documentId,documentId,sourceSha256);
   raw.partitions[partitionIndex][2]=sqlite.prepare('SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1').get().revision;
   const documentRevision=sqlite.prepare('SELECT document_revision FROM documents WHERE id=?').get(documentId).document_revision;
   return{partitionIndex,documentId,documentRevision,sourceSha256,reviewSha256:hash(documentId+' review')};
  });
  const previous=parseCorpusPartitionManifest(JSON.stringify({...raw,...raw.inheritedSeals[0],inheritedSeals:[],
    partitions:raw.partitions.map(part=>[...part.slice(0,4),null]),reviewedDraft:documents[1]}));
  const past={...documents[1],ownerId:previous.restoreOwnerId,planSha256:previous.restorePlanSha256};
  const next=parseCorpusPartitionManifest(JSON.stringify(raw));
  await assert.rejects(composeReviewedBatch(previous,[],next,[documents[0],documents[2]],1),/retained/);
  await assert.rejects(composeReviewedBatch(previous,[past],next,[documents[0],documents[1]],1),/identities/);
  planned=await composeReviewedBatch(previous,[past],next,[documents[0],documents[2]],1);
  raw.reviewedBatch=planned.batch;
  return planned.rows;
 }});
 try{
  assert.equal(f.manifest.reviewedBatch.inventoryCount,3);
  assert.equal(f.manifest.reviewedBatch.count,2);
  assert.ok(Buffer.byteLength(f.env.CORPUS_PARTITIONS_JSON)<=5_000);
  for(const index of [0,1,2]){
   const sqlite=f.stores[index].sqlite;
   const proof=sqlite.prepare(partitionProofQuery).get();
   const observed=sqlite.prepare(partitionReviewedProofQuery(f.manifest,index)).all();
   const problems=partitionProofProblems(f.manifest,index,proof,sqlite.prepare(partitionResourceClaimQuery).get(),null,observed);
   assert.deepEqual(problems,[],JSON.stringify({proof,observed,document:sqlite.prepare('SELECT document_revision,published_revision,approved_revision,searchable_at,ingestion_state,approval_policy_version,qc_required_confirmed,reference_catalog_version FROM documents').get()}));
  }
  const cli=await preflight(f.config,'preview',{execute:f.execute});
  const ready=await inspectReleaseReadiness(f.env);
  assert.equal(ready.ready,true,JSON.stringify(ready));
  assert.equal(ready.reviewedBatchSha256,cli.reviewedBatch.sha256);
  assert.equal(ready.reviewedInventorySha256,cli.reviewedBatch.inventorySha256);
  assert.equal(partitionReviewedProofQuery(f.manifest,1),reviewedDraftProofQuery);
  assert.equal(partitionReviewedProofQuery(f.manifest,31),null);

  const raw=JSON.parse(f.env.CORPUS_PARTITIONS_JSON);
  const publishedInventory={...raw,reviewedBatch:{...raw.reviewedBatch,inventorySha256:hash('separate production inventory')}};
  f.config.env.production.vars.CORPUS_PARTITIONS_JSON=JSON.stringify(publishedInventory);
  const revision='a'.repeat(40);
  const previewReport={version:1,environment:'preview',passed:true,codeRevision:revision,contractSha256:await fingerprint(contract),
   configSha256:await targetFingerprint(f.config,'preview'),capability:'lexical_only',partitionContract:corpusPartitionPolicy.id,
   partitionCount:32,corpusReadOnly:true,publicationPolicy:'reviewed-batch-v1',reviewedBatchSha256:raw.reviewedBatch.sha256,
   reviewedInventorySha256:raw.reviewedBatch.inventorySha256,completedAt:new Date().toISOString(),
   checks:{readiness:true,positive:1,negative:1,filtered:1,source:1,reviewedBatch:2}};
  assert.equal(await validatePreviewEvidence(f.config,revision,previewReport),previewReport);
  await assert.rejects(validatePreviewEvidence(f.config,revision,{...previewReport,checks:{...previewReport.checks,reviewedBatch:1}}),/preview proof/);
  await assert.rejects(validatePreviewEvidence(f.config,revision,{...previewReport,reviewedInventorySha256:publishedInventory.reviewedBatch.inventorySha256}),/preview proof/);
  f.config.env.production.vars.CORPUS_PARTITIONS_JSON=JSON.stringify({...publishedInventory,reviewedBatch:{...publishedInventory.reviewedBatch,sha256:hash('different approvals')}});
  await assert.rejects(validatePreviewEvidence(f.config,revision,previewReport),/preview proof/);
  const next=parseCorpusPartitionManifest(JSON.stringify({...raw,reviewedBatch:undefined,restoreOwnerId:crypto.randomUUID(),
   restorePlanSha256:hash('later plan')}));
  let laterId;
  do laterId='doc_'+crypto.randomUUID(); while(Number.parseInt(hash(laterId).slice(0,8),16)%32!==0);
  const addition={...planned.rows.find(row=>row.partitionIndex===0),documentId:laterId,reviewSha256:hash('later review')};
  const laterRaw={...next,partitions:raw.partitions.map((part,index)=>index===0?[2,2,...part.slice(2)]:part),
   documents:33,publishedDocuments:33};
  const laterManifest=parseCorpusPartitionManifest(JSON.stringify(laterRaw));
  const later=await composeReviewedBatch(f.manifest,planned.rows,laterManifest,[addition],1);
  assert.equal(later.batch.inventoryCount,4);
  assert.equal(later.batch.count,1);
  await assertReviewedBatchInventory({...laterManifest,reviewedBatch:later.batch},later.rows);
  await assert.rejects(composeReviewedBatch(f.manifest,planned.rows.slice(1),laterManifest,[addition],1),/count/);

  const candidate=f.stores[0].sqlite;
  assert.throws(()=>candidate.exec('DELETE FROM beedle_reviewed_release_documents'),/retained/);
  assert.throws(()=>candidate.exec('INSERT OR REPLACE INTO beedle_reviewed_release_documents SELECT * FROM beedle_reviewed_release_documents'),/not_open/);
  candidate.prepare("UPDATE document_source_revisions SET source_sha256=? WHERE document_id=?").run(hash('wrong bytes'),f.ids[0]);
  assert.equal((await inspectReleaseReadiness(f.env)).ready,false);
  await assert.rejects(preflight(f.config,'preview',{execute:f.execute}),/restoration_proof/);
 }finally{f.close();}
});
