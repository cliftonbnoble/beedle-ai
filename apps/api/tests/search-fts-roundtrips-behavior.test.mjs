import assert from "node:assert/strict";
import test from "node:test";
import { createPartitionFixture } from "./helpers/corpus-partitions.mjs";
import { loadTs } from "./helpers/load-ts.mjs";

const { search } = loadTs("src/services/search.ts");
const { SearchWorkBudget, searchBudgetEnvironment } = loadTs("src/services/search-work-budget.ts");
const { ftsSearch, readFtsTiers } = loadTs("src/services/search-fts.ts");
const { localWordCounts } = loadTs("src/services/search-vocabulary.ts");
const { missingRequiredWord, relaxedPhraseFtsQuery } = loadTs("src/services/search-concepts.ts");

test("only an absent, required, single-token group proves an FTS tier empty", () => {
  const counts = localWordCounts(["stove", "working", "months"], '{"working":9,"months":2,"month":3}');
  assert.deepEqual([...counts], [["stove", 0], ["working", 9], ["months", 2]]);
  assert.equal(localWordCounts(["stove"], undefined), undefined);
  for (const invalid of ["null", "[]", "{", '{"stove":-1}', '{"stove":"1"}']) {
    assert.equal(localWordCounts(["stove"], invalid), undefined);
  }
  const groups = [["stove"], ["working"], ["months"]];
  assert.ok(missingRequiredWord(groups, counts, ["stove", "working", "months"]));
  // The phrase can match independently of the concept arm.
  assert.ok(!missingRequiredWord(groups, counts, ["working", "months"]));
  assert.ok(!missingRequiredWord([["stove", "oven"]], counts));
  assert.ok(!missingRequiredWord([["unmeasured"]], counts));
  assert.ok(!missingRequiredWord([["gas-stove"]], new Map([["gas-stove", 0]])));
  assert.ok(!missingRequiredWord(groups, undefined));
  assert.equal(relaxedPhraseFtsQuery("", { normalizedGroups: groups }, 2, counts), '"working" AND "months"');
  assert.equal(relaxedPhraseFtsQuery("", { normalizedGroups: [["stove"], ["two"], ["months"]] }, 2, counts), "");
});

test("one scoped read stops at the first nonempty phrase tier and retains its original limits and rows", async t => {
  const fixture = await createPartitionFixture();
  t.after(() => fixture.close());
  const { DB } = fixture.stores[0];
  const budget = new SearchWorkBudget();
  const env = { DB: budget.wrap(DB), SEARCH_WORK_BUDGET: budget, CORPUS_LOCAL_PARTITION: 0,
    SEARCH_CAPABILITIES: { fts: true, schemaVersion: 28 } };
  const scope = [fixture.ids[0]];
  const match = { ftsQuery: '"retained" AND "possession"', limit: 5 };
  const miss = { ftsQuery: '"broken" AND "stove"', limit: 10 };
  const expected = await ftsSearch(env, "WHERE 1", [], "", match.limit, scope, match);
  assert.equal(expected.length, 1);
  const read = (tiers, ids = scope) => readFtsTiers(env, "WHERE 1", [], tiers, ids);
  // A later malformed MATCH would fail if evaluated even for a single row.
  const invalid = { ftsQuery: "(", limit: 1 };
  assert.deepEqual(await read([match, invalid]), [expected]);
  assert.deepEqual(await read([miss, match, invalid]), [[], expected]);
  assert.deepEqual(await read([miss, { ...match, limit: 0 }, miss, match]), [[], [], [], expected]);
  assert.deepEqual(await read([miss, match], ["outside"]), [[], []]);
  assert.equal(budget.snapshot().statements, 5);

  // A compound read error cannot be interpreted as a miss on the first tier.
  const original = DB.prepare;
  let failure = "temporary query failure";
  DB.prepare = sql => {
    if (sql.includes("AS phraseTier")) throw Error(failure);
    return original(sql);
  };
  assert.deepEqual(await read([match, miss]), [expected]);
  assert.deepEqual(await read([miss, match]), [[]]);
  failure = "no such table: search_chunks_fts";
  await assert.rejects(read([match, miss]), /schema is incomplete/);
  DB.prepare = original;
  const exhausted = new SearchWorkBudget(undefined, { statements: 0 });
  await assert.rejects(readFtsTiers({ ...env, DB: exhausted.wrap(DB), SEARCH_WORK_BUDGET: exhausted },
    "WHERE 1", [], [miss, match], scope));
});

test("partition word counts avoid FTS misses and preserve both the broad fallback and local word ordering", async t => {
  const fixture = await createPartitionFixture({
    passageFor(i) {
      if (i === 0) return "The stove was not working for two months. The tenant reported the kitchen windows.";
      if (i === 1) return "The tenant reported mold in the kitchen windows. The stove failed for two months.";
      if (i % 3 === 0) return "The tenant reported that the oven was working for two months.";
      if (i % 3 === 1) return "The tenant reported mold and mildew near windows.";
      return "The kitchen window was repaired after two months. The stove had failed.";
    }
  });
  t.after(() => fixture.close());
  let mode = "normal";
  let readingPhrase = false;
  let overlapped = false;
  const calls = [];
  for (const [i, { DB }] of fixture.stores.entries()) {
    const prepare = DB.prepare;
    DB.prepare = sql => {
      const statement = prepare(sql);
      const all = statement.all;
      statement.all = async function () {
        calls.push({ i, sql });
        // Leave the three scoring samples intact. Fall back to the original
        // per-tier queries for the other 29 partitions.
        if (mode === "fallback" && sql.includes("AS localCounts")) throw Error("optional count lookup failed");
        if (i === 3 && sql.includes("body AS MATERIALIZED") && readingPhrase) overlapped = true;
        if (i === 3 && sql.includes("search_chunks_fts MATCH") && /as lexicalRank/i.test(sql)) {
          readingPhrase = true;
          try {
            await new Promise(resolve => setImmediate(resolve));
            return await all.call(this);
          } finally {
            readingPhrase = false;
          }
        }
        return all.call(this);
      };
      return statement;
    };
  }
  async function run(query, nextMode) {
    mode = nextMode;
    calls.length = 0;
    overlapped = false;
    const env = searchBudgetEnvironment(fixture.env);
    const result = await search(env, {
      query, limit: 40, filters: { approvedOnly: false }, corpusMode: "trusted_plus_provisional"
    }, { session: false });
    const count = text => calls.filter(c => c.sql.includes(text)).length;
    return {
      result, overlapped, combined: count("AS phraseTier"), optional: count("AS localCounts"), separate: count("SELECT term, doc FROM search_chunks_fts_vocab"),
      phrases: calls.filter(c => c.sql.includes("search_chunks_fts MATCH") && /as lexicalRank/i.test(c.sql)).length,
      revisions: count("FROM vector_lifecycle_epoch"), calls: env.SEARCH_WORK_BUDGET.snapshot().statements
    };
  }
  for (const query of ["mold in the kitchen windows", "stove not working for two months"]) {
    const fast = await run(query, "normal");
    const fallback = await run(query, "fallback");
    assert.ok(fast.result.total > 1);
    assert.deepEqual(fast.result, fallback.result);
    assert.equal(fast.optional, 29);
    assert.equal(fast.separate, 0);
    assert.equal(fast.revisions, 64);
    assert.ok(fallback.separate > 0);
    assert.ok(fast.phrases < fallback.phrases);
    assert.ok(fast.calls < fallback.calls - fallback.optional);
    if (query.startsWith("stove")) {
      assert.ok(fast.combined > 0);
      assert.ok(fast.overlapped, "the relaxed read still overlaps substrings");
    }
  }
  for (const query of ['"kitchen windows"', 'mold "kitchen windows"', "kitchen windows",
    "tenant reports mold kitchen broken stove windows"]) {
    const other = await run(query, "normal");
    assert.equal(other.optional, 0);
    assert.equal(other.combined, 0);
  }
});
