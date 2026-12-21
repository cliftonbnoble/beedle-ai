import test from "node:test";
import assert from "node:assert/strict";
import { loadTs } from "./helpers/load-ts.mjs";
import { memoryD1 } from "./helpers/d1-memory.mjs";

const { buildDocumentTextArtifactStatements } = loadTs("src/services/ingest.ts");
const { publishedDocumentSql } = loadTs("src/services/publication-policy.ts");
const { indexedLexicalSearch } = loadTs("src/services/search-indexed-lexical.ts");
const { runSearchInternal } = loadTs("src/services/search-pipeline.ts");
const { buildSentencePlan, sentenceSeeds } = loadTs("src/services/search-sentence.ts");
const { searchRequestSchema } = loadTs("../../packages/shared/src/index.ts");
const { compareRankedPassages, comparePassageOrder } = loadTs("src/services/search-passage-order.ts");

async function fixture(t, reverse) {
  const { DB, sqlite } = memoryD1();
  t.after(() => sqlite.close());
  const env = { DB, CORPUS_LOCAL_PARTITION: 0, SEARCH_CAPABILITIES: { fts: true, schemaVersion: 28 } };
  sqlite.exec(`INSERT INTO documents(id,file_type,jurisdiction,title,citation,source_r2_key,source_link,
    created_at,updated_at,ingestion_state,ingestion_completed_at,expected_chunk_count)
    VALUES ('doc','decision_docx','Test','Zoning appeal','T-12345','source','https://example.invalid',
      'now','now','preparing','now',4)`);
  const sections = [
    ["Findings of Fact", "The tenant observed mold in the kitchen windows."],
    ["Findings of Fact", "The tenant observed mold in the kitchen windows."],
    ["Conclusions of Law", "The parties submitted the notice."],
    ["Conclusions of Law", "The parties submitted the record."]
  ].map(([heading, text], order) => ({
    heading, canonicalKey: "section" + order, order, paragraphs: [{ anchor: "p" + order, order: 0, text }]
  }));
  const { statements, chunks } = buildDocumentTextArtifactStatements(env, {
    documentId: "doc", citation: "T-12345", sections
  });
  assert.equal(chunks.length, 4);
  // Change both the ID comparison and the order of insertion across imports.
  const inserts = statements.slice(-chunks.length).map((statement, i) =>
    statement.bind("id-" + (reverse ? 3 - i : i), ...statement.args.slice(1)));
  await DB.batch([...statements.slice(0, -chunks.length), ...(reverse ? inserts.reverse() : inserts)]);
  sqlite.exec("UPDATE documents SET ingestion_state='ready',searchable_at='now',published_revision=document_revision");
  return { env, sqlite };
}

test("reimporting tied findings and conclusions preserves score, evidence and reader anchor", async t => {
  const query = "mold in the kitchen windows";
  const input = searchRequestSchema.parse({ query, corpusMode: "trusted_plus_provisional", filters: { approvedOnly: false, documentIds: ["doc"] } });
  const sentence = buildSentencePlan(sentenceSeeds(query));
  const runs = [];
  for (const reverse of [false, true]) {
    const { env } = await fixture(t, reverse);
    const { results } = await runSearchInternal(env, input, "keyword", false, { sentence });
    assert.equal(results.length, 1);
    const { score, matchedPassage, primaryAuthorityPassage, supportingFactPassage } = results[0];
    runs.push({ score, matched: matchedPassage.paragraphAnchor, authority: primaryAuthorityPassage.paragraphAnchor,
      support: supportingFactPassage.paragraphAnchor });
  }
  assert.deepEqual(runs[0], runs[1]);
  assert.equal(runs[0].matched, "p0");
  assert.equal(runs[0].authority, "p2");
  assert.equal(runs[0].support, "p1");
});

test("metadata picks the first two source positions or only active retrieval passages", async t => {
  const { env, sqlite } = await fixture(t, true);
  const lookup = () => indexedLexicalSearch(env, "WHERE " + publishedDocumentSql(), [], ["zoning"], 10, [], { metadataOnly: true });
  let plan;
  const prepare = env.DB.prepare;
  env.DB.prepare = sql => {
    if (sql.includes("metadata AS MATERIALIZED")) {
      plan = sqlite.prepare("EXPLAIN QUERY PLAN " + sql).all().map(row => row.detail);
    }
    return prepare(sql);
  };
  const rows = await lookup();
  assert.ok(plan.some(step => step.includes("idx_chunks_doc_order")));
  assert.ok(!plan.some(step => /^SCAN m\b/.test(step)), "avoid scanning the full passage map");
  assert.deepEqual(rows.map(row => row.orderRank), [0, 1]);
  sqlite.exec("INSERT INTO retrieval_activation_batches VALUES('batch','now',1,1,'digest','rollback')");
  for (const n of [3, 2, 0, 1]) {
    sqlite.prepare(`INSERT INTO retrieval_search_chunks(chunk_id,batch_id,document_id,title,citation,source_file_ref,
      source_link,section_label,paragraph_anchor,citation_anchor,chunk_text,chunk_type,retrieval_priority,active,created_at)
      VALUES (?,'batch','doc','Other','Other','source','https://example.invalid','Testimony',?,'cr',
        'Evidence','test','high',?,'now')`).run("r" + (4 - n), "f" + n, Number(n !== 0));
  }
  assert.deepEqual((await lookup()).map(row => row.paragraphAnchor), ["f1", "f2"]);
});

test("source order only resolves equal relevance and date, with an anchor fallback", () => {
  const passage = (orderRank, score, date, paragraphAnchor = "p1") => ({
    row: { documentId: "d", decisionDate: date, orderRank, paragraphAnchor },
    diagnostics: { rerankScore: score }
  });
  const first = passage(0, 2, "2020");
  assert.ok(compareRankedPassages(first, passage(1, 3, "2019")) > 0);
  assert.ok(compareRankedPassages(first, passage(1, 2, "2021")) > 0);
  assert.ok(compareRankedPassages(first, passage(1, 2, "2020")) < 0);
  assert.ok(comparePassageOrder(passage(undefined, 1, "", "p2").row, passage(undefined, 1, "", "p3").row) < 0);
});
