import test from "node:test";
import assert from "node:assert/strict";
import { loadTs } from "./helpers/load-ts.mjs";
import { createPartitionFixture } from "./helpers/corpus-partitions.mjs";
import { memoryD1 } from "./helpers/d1-memory.mjs";

const { search } = loadTs("src/services/search.ts");
const { indexedLexicalSearch } = loadTs("src/services/search-indexed-lexical.ts");
const { searchBudgetEnvironment, SearchWorkBudget } = loadTs("src/services/search-work-budget.ts");
const { createSearchSession, readSearchSession, searchCorpusRevision, searchSnapshotPage, searchSessionPolicy } =
  loadTs("src/services/search-sessions.ts");
const { searchRequestSchema } = loadTs("../../packages/shared/src/index.ts");
const { publishedDocumentSql } = loadTs("src/services/publication-policy.ts");
const input = {
  query: "tenant retained possession",
  filters: { approvedOnly: false },
  limit: 7,
  corpusMode: "trusted_plus_provisional"
};

test("a first page shares the opening read across checks, then rechecks all partitions and batches only session writes", async t => {
  const fixture = await createPartitionFixture();
  t.after(() => fixture.close());
  const calls = [];
  const batches = [];
  for (const [index, { DB }] of fixture.stores.entries()) {
    const { prepare, batch } = DB;
    DB.prepare = sql => {
      const statement = prepare(sql);
      const all = statement.all;
      statement.all = function () {
        calls.push({ index, sql });
        return all.call(this);
      };
      return statement;
    };
    DB.batch = statements => {
      batches.push({ index, statements: statements.map(s => s.sql) });
      return batch(statements);
    };
  }
  const env = searchBudgetEnvironment(fixture.env);
  const result = await search(env, input);
  assert.equal(result.total, 32);
  assert.ok(result.nextCursor);
  assert.equal(calls.filter(x => x.sql.includes(" AS schemaObjects")).length, 32);
  assert.deepEqual(calls.filter(x => x.sql.includes(" AS frequencies")).map(x => x.index).sort(), [0,1,2]);
  for (let i = 0; i < 32; i++) {
    const partition = calls.filter(x => x.index === i);
    assert.match(partition[0].sql, / AS schemaObjects/);
    assert.match(partition[0].sql, /FROM vector_lifecycle_epoch/);
    // Only the three vocabulary samples must be fetched before the query
    // is known. All remaining first reads include candidate discovery.
    assert.equal(partition[0].sql.includes("strict_hits"), i >= 3);
    assert.match(partition.at(-1).sql, /SELECT revision FROM vector_lifecycle_epoch/);
    assert.equal(partition.filter(x => x.sql.includes("FROM vector_lifecycle_epoch")).length, 2);
    assert.equal(partition.filter(x => x.sql.includes("SELECT * FROM search_index_build")).length, 0);
  }
  assert.equal(batches.length, 1);
  assert.equal(batches[0].index, 0);
  assert.equal(batches[0].statements.length, 2);
  assert.match(batches[0].statements[0], /^DELETE FROM search_sessions/);
  assert.match(batches[0].statements[1], /^INSERT INTO search_sessions/);
  assert.equal(env.SEARCH_WORK_BUDGET.snapshot().statements, calls.length + 2);
  const next = await search(fixture.env, { ...input, cursor: result.nextCursor });
  const complete = await search(fixture.env, { ...input, limit: 100 }, { session: false });
  // Cursor pages have been serialized already, which omits undefined fields.
  const wire = value => JSON.parse(JSON.stringify(value));
  assert.deepEqual(wire([...result.results, ...next.results]), wire(complete.results.slice(0, 14)));
  assert.equal(batches.length, 1);

  calls.length = 0;
  const short = await search(fixture.env, { ...input, query: "retained possession" }, { session: false });
  assert.equal(short.total, 32);
  const openings = calls.filter(x => x.sql.includes(" AS schemaObjects"));
  assert.equal(openings.length, 32);
  assert.ok(openings.every(x => !x.sql.includes("strict_hits") && !x.sql.includes("AS localCounts")));
  assert.equal(calls.filter(x => x.sql.includes("strict_hits")).length, 32);
});

test("opening checks remain mandatory on an unsampled partition even without a candidate", async t => {
  // The fixture titles all contain “possession”, so use body-only terms.
  const query = "broken kitchen stove";
  const f = await createPartitionFixture({ passageFor: i => i === 17
    ? "An unrelated dispute." : query });
  t.after(() => f.close());
  const { DB, sqlite } = f.stores[17];
  const { prepare } = DB;
  const run = () => search(f.env, { ...input, query }, { session: false });
  let unavailable = false;
  let reads = 0;
  DB.prepare = sql => {
    const stmt = prepare(sql);
    if (!sql.includes("strict_hits")) return stmt;
    assert.ok(sql.includes(" AS schemaObjects"));
    const all = stmt.all;
    stmt.all = function () {
      reads++;
      if (unavailable || sql.includes("AS localCounts")) throw Error("injected read failure");
      return all.call(this);
    };
    return stmt;
  };
  assert.equal((await run()).total, 31);
  assert.equal(reads, 2, "only the optional word counts may be omitted on retry");
  unavailable = true;
  await assert.rejects(run(), /readiness is temporarily unavailable/);
  unavailable = false;
  sqlite.exec("UPDATE search_index_build SET phase='documents'");
  await assert.rejects(run(), /maintenance is incomplete/);
  sqlite.exec("UPDATE search_index_build SET phase='ready'");
  sqlite.exec("UPDATE vector_lifecycle_epoch SET revision=revision+1");
  await assert.rejects(run(), /corpus changed/);
  sqlite.exec("UPDATE vector_lifecycle_epoch SET revision=revision-1");
  sqlite.exec("DROP INDEX idx_document_chunks_doc");
  await assert.rejects(run(), /schema is incomplete/);
});

test("optional word counts can fail without bypassing schema, maintenance, revision or budget checks", async t => {
  const f = await createPartitionFixture();
  t.after(() => f.close());
  const { DB, sqlite } = f.stores[1];
  const { prepare } = DB;
  let failures = 0;
  DB.prepare = sql => {
    if (sql.includes(" AS frequencies")) {
      failures++;
      throw Error("vocabulary unavailable");
    }
    return prepare(sql);
  };
  const equal = await search({ ...f.env, SEARCH_CAPABILITIES: { vocabulary:false } }, input, {session:false});
  const result = await search(f.env, input, {session:false});
  assert.equal(failures, 1);
  assert.deepEqual(result, equal);
  const budget = new SearchWorkBudget(undefined,{statements:1});
  await assert.rejects(search({...f.env,SEARCH_WORK_BUDGET:budget},input),e=>e.reason==="statements");
  assert.throws(()=>budget.assertAvailable(),e=>e.reason==="statements");
  sqlite.exec("UPDATE search_index_build SET phase='documents'");
  await assert.rejects(search(f.env, input), /maintenance is incomplete/);
  sqlite.exec("UPDATE search_index_build SET phase='ready'");
  sqlite.exec("UPDATE vector_lifecycle_epoch SET revision=revision+1");
  await assert.rejects(search(f.env, input), /corpus changed/);
  await assert.rejects(search(f.env, { ...input, filters: {documentIds:[f.ids[0]]} }), /corpus changed/);
  sqlite.exec("UPDATE vector_lifecycle_epoch SET revision=revision-1");
  sqlite.exec("DROP INDEX idx_document_chunks_doc");
  await assert.rejects(search(f.env, input), /schema is incomplete/);
});

test("partition substring lookup distinguishes an empty match from an unready or absent index state", async t => {
  const { DB, sqlite } = memoryD1();
  t.after(() => sqlite.close());
  const lookup = () => indexedLexicalSearch({ DB, CORPUS_LOCAL_PARTITION: 17 },
    "WHERE " + publishedDocumentSql(), [], ["unmatched"], 10);
  assert.deepEqual(await lookup(), []);
  sqlite.exec("UPDATE search_index_build SET phase='documents'");
  await assert.rejects(lookup(), /backfill/);
  sqlite.exec("DELETE FROM search_index_build");
  await assert.rejects(lookup(), /backfill/);
});

test("changes during discovery still invalidate the page even if the coordinator did not change", async t => {
  const f = await createPartitionFixture();
  t.after(() => f.close());
  const { DB, sqlite } = f.stores[17];
  const { prepare } = DB;
  let changed = false;
  DB.prepare = sql => {
    if (!changed && sql.includes("strict_hits")) {
      sqlite.exec("UPDATE vector_lifecycle_epoch SET revision=revision+1");
      changed = true;
    }
    return prepare(sql);
  };
  await assert.rejects(search(f.env, input), /corpus changed/);
  assert.ok(changed);
});

test("a partitioned page can compress below the cap, keep all results, and reuse only expired space", async t => {
  const f = await createPartitionFixture();
  t.after(() => f.close());
  const env = searchBudgetEnvironment(f.env);
  const { sqlite } = f.stores[0];
  const parsed = searchRequestSchema.parse(input);
  const revision = await searchCorpusRevision(env);
  const results = f.ids.map((documentId, rank) => ({
    documentId, rank, corpusTier:"provisional",
    snippet: "The hearing addressed rent and repairs. ".repeat(85) + rank
  }));
  const snapshot = { query:input.query, results };
  const expanded = Buffer.byteLength(JSON.stringify(results));
  assert.ok(expanded > 64 * 1024 && expanded < searchSessionPolicy.maxBytes);
  const expired = JSON.stringify({results:[]});
  for (let i = 0; i < 33; i++) {
    sqlite.prepare("INSERT INTO search_sessions VALUES(?,'secret','hash','scope','rank',1,?,?,1,2)")
      .run("expired-" + i, expired, Buffer.byteLength(expired));
  }
  const row = await createSearchSession(env, parsed, "search", snapshot, revision);
  const capacity = () => sqlite.prepare("SELECT * FROM search_session_capacity").get();
  assert.equal(capacity().reserved_count, 2, "at most 32 expired rows are removed");
  const stored = sqlite.prepare("SELECT payload_bytes,payload_json FROM search_sessions WHERE id=?").get(row.id);
  assert.notEqual(row.scope, searchSessionPolicy.scope);
  assert.equal(stored.payload_bytes,Buffer.byteLength(stored.payload_json));
  assert.ok(stored.payload_bytes < expanded);
  assert.equal(capacity().reserved_bytes, stored.payload_bytes + Buffer.byteLength(expired));
  const first = await searchSnapshotPage(env, parsed, snapshot, 0, revision, row);
  const second = await readSearchSession(env, { ...parsed, cursor:first.nextCursor }, "search");
  assert.deepEqual(second.snapshot.results, results);
  const small = await createSearchSession(env, parsed, "search", { results:results.slice(0, 1) }, revision);
  assert.equal(small.scope, searchSessionPolicy.scope);
  assert.equal(capacity().reserved_count, 2);
  sqlite.prepare("INSERT INTO search_sessions VALUES('expired-rollback','secret','hash','scope','rank',1,?,?,1,2)")
    .run(expired, Buffer.byteLength(expired));
  const before = capacity();
  sqlite.exec("CREATE TRIGGER stop_insert BEFORE INSERT ON search_sessions BEGIN SELECT RAISE(ABORT, 'injected'); END");
  await assert.rejects(createSearchSession(env, parsed, "search", snapshot, revision), /injected/);
  assert.deepEqual(capacity(), before);
  assert.equal(sqlite.prepare("SELECT COUNT(*) AS n FROM search_sessions WHERE id='expired-rollback'").get().n, 1);
});
