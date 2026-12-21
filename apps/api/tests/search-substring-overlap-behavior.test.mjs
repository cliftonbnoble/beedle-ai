import assert from "node:assert/strict";
import test from "node:test";
import { loadTs } from "./helpers/load-ts.mjs";
import { createPartitionFixture } from "./helpers/corpus-partitions.mjs";

const { search } = loadTs("src/services/search.ts");
const { searchBudgetEnvironment } = loadTs("src/services/search-work-budget.ts");

test("sentence reads overlap, preserve phrase priority and stay separate from mandatory quotes", async t => {
  const fixture = await createPartitionFixture();
  t.after(() => fixture.close());
  const input = { query: "tenant retained possession", filters: { approvedOnly: false },
    corpusMode: "trusted_plus_provisional", limit: 40 };
  const run = (env, query = input.query) => search(env, { ...input, query }, { session: false });
  const original = searchBudgetEnvironment(fixture.env);
  const expected = await run(original);
  assert.equal(expected.total, 32);

  const db = fixture.stores[17].DB;
  const prepare = db.prepare;
  const reads = [];
  let delay = "phrase";
  let fail = false;
  let active = 0;
  let peak = 0;
  db.prepare = sql => {
    const statement = prepare(sql);
    const kind = sql.includes("body AS MATERIALIZED") ? "substring"
      : sql.includes("search_chunks_fts MATCH") && /AS lexicalRank/i.test(sql) ? "phrase" : null;
    if (!kind) return statement;
    const all = statement.all;
    statement.all = async function () {
      reads.push(kind);
      peak = Math.max(peak, ++active);
      try {
        if (delay === kind) await new Promise(resolve => setImmediate(resolve));
        if (fail && kind === "substring") throw Error("injected substring failure");
        return await all.call(this);
      } finally {
        active--;
      }
    };
    return statement;
  };

  for (delay of ["phrase", "substring"]) {
    reads.length = 0;
    peak = 0;
    const measured = searchBudgetEnvironment(fixture.env);
    const result = await run(measured);
    assert.equal(peak, 2);
    assert.deepEqual(reads.sort(), ["phrase", "substring"]);
    assert.deepEqual(result, expected);
    for (const counter of ["statements", "scoringOperations", "returnedRows", "returnedBytes"]) {
      assert.equal(measured.SEARCH_WORK_BUDGET.snapshot()[counter], original.SEARCH_WORK_BUDGET.snapshot()[counter]);
    }
  }
  fail = true;
  for (const query of ['"retained possession"', 'tenant "retained possession"']) {
    reads.length = 0;
    const result = await run(fixture.env, query);
    assert.equal(result.total, 32);
    assert.ok(reads.includes("phrase"));
    assert.ok(!reads.includes("substring"));
  }
  await assert.rejects(run(fixture.env), /injected substring failure/);
});
