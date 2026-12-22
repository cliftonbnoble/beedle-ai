import test from "node:test";
import assert from "node:assert/strict";
import { loadTs } from "./helpers/load-ts.mjs";
import { memoryD1 } from "./helpers/d1-memory.mjs";

const { buildDocumentTextArtifactStatements } = loadTs("src/services/ingest.ts");
const { publishedDocumentSql } = loadTs("src/services/publication-policy.ts");
const { SearchWorkBudget } = loadTs("src/services/search-work-budget.ts");
const { fetchChunksByDocumentIds, fetchAuthorityChunksByDocumentIds, fetchSupportingFactChunksByDocumentIds,
  prefetchDecisionLayerChunks } = loadTs("src/services/search-fts.ts");
const where = "WHERE " + publishedDocumentSql() + " AND d.jurisdiction = ?";
const params = ["Test"];

async function fixture(t, ids, textFor = (_, heading) => "The tenant retained possession. " + heading) {
  const { DB, sqlite } = memoryD1();
  t.after(() => sqlite.close());
  const env = { DB, CORPUS_LOCAL_PARTITION: 0 };
  sqlite.exec("INSERT INTO retrieval_activation_batches VALUES('batch','now',1,1,'digest','rollback')");
  for (const id of ids) {
    sqlite.prepare(`INSERT INTO documents(id,file_type,jurisdiction,title,citation,source_r2_key,source_link,
      created_at,updated_at,ingestion_state,ingestion_completed_at,expected_chunk_count)
      VALUES (?,'decision_docx','Test',?,?,'source','https://example.invalid','now','now','preparing','now',3)`)
      .run(id, "Synthetic " + id, id);
    const sections = ["Findings of Fact", "Conclusions of Law", "Order"].map((heading, order) => ({
      heading, canonicalKey: heading.toLowerCase().replaceAll(" ", "_"), order,
      paragraphs: [{ anchor: "p" + order, order: 0, text: textFor(id, heading) }]
    }));
    await DB.batch(buildDocumentTextArtifactStatements(env, { documentId: id, citation: id, sections }).statements);
    sqlite.prepare("UPDATE documents SET ingestion_state='ready',searchable_at='now',published_revision=document_revision WHERE id=?").run(id);
    for (const [label, active] of [["Testimony",1], ["analysis_reasoning",1], ["Background",0]]) {
      sqlite.prepare(`INSERT INTO retrieval_search_chunks(chunk_id,batch_id,document_id,title,citation,source_file_ref,
        source_link,section_label,paragraph_anchor,citation_anchor,chunk_text,chunk_type,retrieval_priority,active,created_at)
        VALUES (?,'batch',?,'other','other','source','https://example.invalid',?,'r','cr','Additional evidence','test','high',?,'now')`)
        .run(id + label, id, label, active);
    }
  }
  const baseline = await fetchChunksByDocumentIds(env, ids, where, params, true);
  function source(documentId) {
    // Earlier hits have chunk-specific ranks and anchors. None can be inherited.
    return { ...baseline.find(row => row.documentId === documentId), lexicalRank: 42, orderRank: 8,
      searchableAt: "then", paragraphAnchorEnd: "unused", isTrustedTier: 1 };
  }
  return { env, sqlite, baseline, source };
}

test("one scoped read fills both passage lookups with the same ordered rows and no unused sections", async t => {
  const { env, sqlite, baseline, source } = await fixture(t, ["a", "f", "b", "excluded", "unpublished"]);
  sqlite.exec("UPDATE documents SET jurisdiction='Other' WHERE id='excluded'; UPDATE documents SET searchable_at=NULL WHERE id='unpublished'");
  const budget = new SearchWorkBudget();
  const target = { ...env, DB: budget.wrap(env.DB) };
  const cache = new Map();
  await prefetchDecisionLayerChunks(target, [
    { row: source("a"), role: "authority" }, { row: source("f"), role: "facts" }, { row: source("b"), role: "both" },
    { row: source("excluded"), role: "both" }, { row: source("unpublished"), role: "both" }
  ], where, params, cache);
  assert.deepEqual([...cache.values()].map(rows => rows.length), [2, 2, 4, 0, 0]);
  const expected = (id, labels) => baseline.filter(row => row.documentId === id && labels.includes(row.sectionLabel))
    .map(row => ({ ...row }));
  const authority = ["Conclusions of Law", "analysis_reasoning"];
  const facts = ["Findings of Fact", "Testimony"];
  assert.deepEqual(cache.get("b"), expected("b", [...authority, ...facts]));
  assert.deepEqual(await fetchAuthorityChunksByDocumentIds(target, ["b","a","excluded"], where, params, cache),
    [...expected("b", authority), ...expected("a", authority)]);
  const context = { query: "tenant retained possession", retrievalQuery: "tenant retained possession", queryType: "keyword", filters: {} };
  assert.deepEqual(await fetchSupportingFactChunksByDocumentIds(target, ["f","b","unpublished"], where, params, context, cache),
    [...expected("f", facts), ...expected("b", facts)]);
  assert.equal(budget.snapshot().statements, 1);
  assert.equal(budget.snapshot().returnedRows, 8);
});

test("passage reads batch after 30 decisions and enforce work limits and both revision checks", async t => {
  const ids = Array.from({ length: 31 }, (_, i) => "doc-" + i);
  const { env, source } = await fixture(t, ids);
  const requests = ids.map(id => ({ row: source(id), role: "authority" }));
  const fetch = (budget, items, cache = new Map()) => prefetchDecisionLayerChunks(
    { ...env, DB: budget.wrap(env.DB) }, items, where, params, cache);
  const budget = new SearchWorkBudget();
  const cache = new Map();
  await fetch(budget, [], cache);
  assert.equal(budget.snapshot().statements, 0);
  await fetch(budget, requests, cache);
  assert.equal(budget.snapshot().statements, 2);
  assert.equal(budget.snapshot().returnedRows, 62);
  assert.equal(cache.get(ids[30]).length, 2);
  await assert.rejects(fetch(new SearchWorkBudget(undefined, { rowsPerQuery: 1 }), requests), e => e.reason === "rowsPerQuery");
  for (const revision of ["documentRevision", "retrievalRevision"]) {
    const row = source(ids[0]);
    row[revision]++;
    await assert.rejects(fetch(new SearchWorkBudget(), [{ row, role: "facts" }]), /corpus changed/);
  }
});

test("partition sentence ranking combines different missing sections without changing the displayed passages", async t => {
  const { runSearchInternal } = loadTs("src/services/search-pipeline.ts");
  const { buildSentencePlan, sentenceSeeds } = loadTs("src/services/search-sentence.ts");
  const { searchRequestSchema } = loadTs("../../packages/shared/src/index.ts");
  const { env, sqlite } = await fixture(t, ["facts-hit", "authority-hit"], (id, heading) =>
    heading === (id === "facts-hit" ? "Findings of Fact" : "Conclusions of Law")
      ? "The tenant retained possession." : "The petition was considered.");
  sqlite.exec("UPDATE retrieval_search_chunks SET active=0");
  const input = searchRequestSchema.parse({ query: "tenant retained possession", corpusMode: "trusted_plus_provisional",
    filters: { approvedOnly: false, documentIds: ["facts-hit", "authority-hit"] } });
  const sentence = buildSentencePlan(sentenceSeeds(input.query));
  const reads = [];
  const prepare = env.DB.prepare;
  env.DB.prepare = sql => {
    const statement = prepare(sql);
    const all = statement.all;
    statement.all = function () {
      if (sql.includes("FROM json_each(?) AS ids CROSS JOIN documents d")) reads.push(JSON.parse(this.args[0]));
      return all.call(this);
    };
    return statement;
  };
  const run = partition => runSearchInternal({ ...env, CORPUS_LOCAL_PARTITION: partition,
    VECTOR_NAMESPACE: "test", AI_EMBEDDING_MODEL: "test", SEARCH_CAPABILITIES: { fts: true, schemaVersion: 28 } },
    input, "keyword", false, { sentence });
  const legacy = await run(undefined);
  assert.equal(legacy.results.length, 2);
  assert.equal(reads.length, 0);
  const partitioned = await run(17);
  assert.deepEqual(partitioned.results, legacy.results);
  assert.equal(reads.length, 1);
  assert.equal(reads[0]["authority-hit"], "facts");
  assert.ok(["authority", "both"].includes(reads[0]["facts-hit"]));
});

test("a partition skips only the preliminary ordering when every decision fits", async t => {
  const { runSearchInternal } = loadTs("src/services/search-pipeline.ts");
  const { buildSentencePlan, sentenceSeeds } = loadTs("src/services/search-sentence.ts");
  const { searchRequestSchema } = loadTs("../../packages/shared/src/index.ts");
  const analysis = loadTs("src/services/search-query-analysis.ts");
  const candidates = loadTs("src/services/search-candidates.ts");
  const config = analysis.buildAdaptiveRecallConfig;
  const order = t.mock.method(candidates, "orderDecisionFirst");
  // Hold admission to three decisions so a fourth must compete for a place.
  t.mock.method(analysis, "buildAdaptiveRecallConfig", (...args) => ({
    ...config(...args), decisionScopeDocumentLimit: 1
  }));
  const ids = ["a", "b", "c", "d"];
  const { env, sqlite } = await fixture(t, ids);
  sqlite.exec("UPDATE retrieval_search_chunks SET active=0");
  const run = async (count, partition) => {
    order.mock.resetCalls();
    const input = searchRequestSchema.parse({ query: "tenant retained possession", corpusMode: "trusted_plus_provisional",
      filters: { approvedOnly: false, documentIds: ids.slice(0, count) } });
    const sentence = buildSentencePlan(sentenceSeeds(input.query));
    const { results } = await runSearchInternal({ ...env, CORPUS_LOCAL_PARTITION: partition,
      VECTOR_NAMESPACE: "test", AI_EMBEDDING_MODEL: "test", SEARCH_CAPABILITIES: { fts: true, schemaVersion: 28 } },
      input, "keyword", false, { sentence });
    const calls = order.mock.calls;
    assert.ok(calls.at(-1).arguments[2] instanceof Map);
    assert.equal(calls.length, partition === 0 && count === 3 ? 2 : 3);
    assert.equal(results.length, 3);
    return results;
  };
  for (const count of [3, 4]) assert.deepEqual(await run(count, 0), await run(count, undefined));
});
