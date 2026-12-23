import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { loadTs } from './helpers/load-ts.mjs';
const {corpusPartitionBinding,corpusPartitions,corpusPartitionIndex,documentPartitionEnvironment,assertCorpusPartitionRevisions}=loadTs('src/services/corpus-partitions.ts');

function setup() {
  const revisions=Array.from({length:32},(_,i)=>100+i);
  const databases=revisions.map((_,index)=>({prepare(sql){assert.equal(sql,'SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1');return{async first(column){assert.equal(column,'revision');return revisions[index];}};},async batch(){throw Error('No writes expected');}}));
  const manifest={version:1,partitionCount:32,readOnly:true,restoreOwnerId:'11111111-1111-4111-8111-111111111111',restorePlanSha256:'c'.repeat(64),sourceManifestSha256:'a'.repeat(64),catalogVersion:'legacy',catalogSha256:'b'.repeat(64),documents:64,publishedDocuments:32,partitions:databases.map((_,index)=>({index,binding:corpusPartitionBinding(index),documents:2,publishedDocuments:1,revision:revisions[index]}))};
  const env={DB:databases[0],CORPUS_PARTITIONS_JSON:JSON.stringify(manifest)};
  for(let i=1;i<32;i++)env[corpusPartitionBinding(i)]=databases[i];
  return{env,manifest,databases,revisions};
}

test('document partitioning matches the independently rehearsed SHA256 rule without losing identities',async()=>{
  const seen=new Set();
  for(let i=0;i<1000;i++){const id='synthetic-document-'+i;const expected=parseInt(createHash('sha256').update(id).digest('hex').slice(0,8),16)%32;assert.equal(await corpusPartitionIndex(id),expected);seen.add(expected);}
  assert.equal(seen.size,32);await assert.rejects(corpusPartitionIndex(''));await assert.rejects(corpusPartitionIndex('x'.repeat(513)));
});

test('unconfigured single-database operation preserves the existing environment and does not read partitions',async()=>{
  const env={DB:{prepare(){throw Error('Unexpected SQL');}}};assert.equal(corpusPartitions(env),null);assert.equal(await documentPartitionEnvironment(env,'synthetic'),env);assert.equal(await assertCorpusPartitionRevisions(env),null);
});

test('routing preserves coordinator identity and does not mutate the original request environment',async()=>{
  const {env,databases}=setup();const id='synthetic-route';const index=await corpusPartitionIndex(id);const routed=await documentPartitionEnvironment(env,id);
  assert.equal(routed.DB,databases[index]);assert.equal(routed.CORPUS_COORDINATOR_DB,databases[0]);assert.equal(env.DB,databases[0]);assert.equal(env.CORPUS_LOCAL_PARTITION,undefined);assert.equal(corpusPartitions(routed).partitions[0].database,databases[0]);
});

test('malformed, missing, aliased, reordered or count-inconsistent layouts fail closed',()=>{
  for(const change of [x=>delete x.env.CORPUS_DB_17,x=>x.env.CORPUS_DB_17=x.databases[0],x=>x.manifest.partitions.reverse(),x=>x.manifest.documents++,x=>x.manifest.readOnly=false,x=>x.manifest.partitions[2].publishedDocuments=3,x=>x.manifest.unrecognized=true]){
    const x=setup();change(x);x.env.CORPUS_PARTITIONS_JSON=JSON.stringify(x.manifest);assert.throws(()=>corpusPartitions(x.env),/partition configuration/);
  }
  const {env}=setup();env.CORPUS_PARTITIONS_JSON='{';assert.throws(()=>corpusPartitions(env),/partition configuration/);
  delete env.CORPUS_PARTITIONS_JSON;assert.throws(()=>corpusPartitions(env),/manifest is missing/);
});

test('every partition epoch is checked, including changes invisible to the coordinator epoch',async()=>{
  const {env,revisions}=setup();assert.equal(await assertCorpusPartitionRevisions(env),100);revisions[17]++;await assert.rejects(assertCorpusPartitionRevisions(env),/corpus changed/);revisions[17]--;revisions[31]=null;await assert.rejects(assertCorpusPartitionRevisions(env),/corpus changed/);
});

test('one slow shard does not block the remaining revision checks or exceed the fanout limit', async () => {
  const { env, databases, revisions } = setup();
  const { corpusPartitionPolicy } = await import('../scripts/lib/corpus-partition-contract.mjs');
  const started = new Set();
  const gate = Promise.withResolvers();
  let active = 0;
  let peak = 0;
  for (const [index, db] of databases.entries()) {
    db.prepare = () => ({ async first() {
      started.add(index);
      peak = Math.max(peak, ++active);
      if (index === 0) await gate.promise;
      else await Promise.resolve();
      active--;
      return revisions[index];
    } });
  }
  const checking = assertCorpusPartitionRevisions(env);
  try {
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(started.size, databases.length);
    assert.equal(active, 1);
    assert.equal(peak, corpusPartitionPolicy.fanout);
  } finally {
    gate.resolve();
  }
  assert.equal(await checking, revisions[0]);
});

const {SearchWorkBudget} = loadTs('src/services/search-work-budget.ts');
const {toErrorResponse} = loadTs('src/lib/http.ts');

test('revision recovery never accepts a changed or missing epoch, even after a transient reset', async () => {
  for (const bad of [null, 118]) {
    const {env, databases} = setup();
    let reads = 0;
    databases[17].prepare = () => ({async first() {
      if (++reads === 1) throw new Error('D1_ERROR', {cause: new Error('D1 DB reset because its code was updated.')});
      return bad;
    }});
    await assert.rejects(assertCorpusPartitionRevisions(env, new SearchWorkBudget()), error => toErrorResponse(error).status === 409);
    assert.equal(reads, 2);
  }
});

test('one retry is shared by all revision checks for the request, and never enabled for unbudgeted readers', async () => {
  const {env, databases, revisions} = setup();
  const budget = new SearchWorkBudget();
  let reads = 0;
  databases[0].prepare = () => ({async first() {
    if (++reads === 2) return revisions[0];
    throw new Error('Replica disconnected from primary.');
  }});
  assert.equal(await assertCorpusPartitionRevisions(env, budget), revisions[0]);
  await assert.rejects(assertCorpusPartitionRevisions(env, budget), /revision is unavailable/);
  assert.equal(reads, 3);
  await assert.rejects(assertCorpusPartitionRevisions(env), /revision is unavailable/);
  assert.equal(reads, 4);
});

test('persistent and non-transient revision failures stay closed without disclosing provider details', async () => {
  for (const [message, attempts] of [
    ['D1_ERROR: Network connection lost.', 2],
    ['D1_ERROR: no such table: private_table', 1],
    ['D1 DB is overloaded. Too many requests queued.', 1],
    ['SQLITE_CORRUPT', 1],
    ['unclassified error', 1],
  ]) {
    const {env, databases} = setup();
    let reads = 0;
    databases[3].prepare = () => ({async first() { reads++; throw new Error(message); }});
    await assert.rejects(assertCorpusPartitionRevisions(env, new SearchWorkBudget()), error =>
      toErrorResponse(error).status === 503 && error.message === 'Restored corpus revision is unavailable.');
    assert.equal(reads, attempts);
  }
});

test('cancelled or exhausted search budgets cannot start a retry', async () => {
  for (const reason of ['cancelled', 'statements']) {
    const {env, databases} = setup();
    const controller = new AbortController();
    const budget = new SearchWorkBudget(controller.signal, {statements: 1});
    let reads = 0;
    databases[3].prepare = () => ({async first() {
      reads++;
      budget.consume('statements');
      if (reason === 'cancelled') controller.abort();
      throw new Error('D1_ERROR: Network connection lost.');
    }});
    await assert.rejects(assertCorpusPartitionRevisions(env, budget), error => toErrorResponse(error).status === 503);
    assert.equal(reads, 1);
    assert.equal(budget.snapshot().revisionRetries, 0);
  }
});

test('cancellation during the revision retry delay prevents a second D1 call', async () => {
  const {env, databases} = setup();
  const controller = new AbortController();
  const budget = new SearchWorkBudget(controller.signal);
  let reads = 0;
  databases[3].prepare = () => ({async first() {
    reads++;
    throw new Error('Network connection lost.');
  }});
  const pending = assertCorpusPartitionRevisions(env, budget);
  await Promise.resolve();
  assert.equal(budget.snapshot().revisionRetries, 1);
  controller.abort();
  await assert.rejects(pending, error => error.reason === 'cancelled');
  assert.equal(reads, 1);
});
