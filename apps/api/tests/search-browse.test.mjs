import test from "node:test";
import assert from "node:assert/strict";
import { createPartitionFixture } from "./helpers/corpus-partitions.mjs";
import { loadTs } from "./helpers/load-ts.mjs";

const { corpusPartitionIndex } = loadTs("src/services/corpus-partitions.ts");
const { buildDocumentTextArtifactStatements } = loadTs("src/services/ingest.ts");
const { browseSearch } = loadTs("src/services/search-browse.ts");
const { search } = loadTs("src/services/search.ts");
const request = { query: "eviction", limit: 25, corpusMode: "trusted_plus_provisional", filters: { approvedOnly: false } };

test("browse traverses the full published set with the tested date order and skips discovery on following pages", async () => {
  const fixture = await createPartitionFixture();
  const { env, stores } = fixture;
  try {
    const manifest = JSON.parse(env.CORPUS_PARTITIONS_JSON);
    const expected = [];
    for (let i = 0; i < 222; i++) {
      const id = "browse-decision-" + i;
      const date = i < 2 ? null : i < 6 ? "2026-11-21" : "2024-12-10";
      const part = await corpusPartitionIndex(id);
      const { DB, sqlite } = stores[part];
      sqlite.prepare(`INSERT INTO documents(id,file_type,jurisdiction,title,citation,source_r2_key,source_link,
        created_at,updated_at,ingestion_state,ingestion_completed_at,expected_chunk_count,
        document_revision,published_revision,searchable_at,decision_date)
        VALUES(?,'decision_docx','Test',?,'Test','source','https://example.invalid',
        'now','now','preparing','now',1,1,1,'now',?)`).run(id, "Decision " + i, date);
      await DB.batch(buildDocumentTextArtifactStatements({ DB }, {
        documentId: id, citation: "Test",
        sections: [{ canonicalKey: "conclusions_of_law", heading: "Conclusions", order: 0,
          paragraphs: [{ anchor: "p1", order: 0, text: "The decision addresses eviction under the applicable ordinance." }] }]
      }).statements);
      manifest.partitions[part].documents++;
      manifest.documents++;
      if (i !== 1) {
        sqlite.prepare("UPDATE documents SET ingestion_state='ready' WHERE id=?").run(id);
        manifest.partitions[part].publishedDocuments++;
        manifest.publishedDocuments++;
        expected.push({ id, date });
      }
    }
    for (const [index, store] of stores.entries()) manifest.partitions[index].revision =
      store.sqlite.prepare("SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1").get().revision;
    env.CORPUS_PARTITIONS_JSON = JSON.stringify(manifest);
    expected.sort((a,b)=>(b.date??"").localeCompare(a.date??"") || (a.id < b.id ? -1 : 1));

    let discoveries = 0;
    for (const store of stores) {
      const prepare = store.DB.prepare;
      store.DB.prepare = sql => {
        if (sql.includes("search_body_substrings MATCH")) discoveries++;
        return prepare(sql);
      };
    }
    const first = await browseSearch(env, request);
    assert.equal(first.total, expected.length);
    assert.ok(discoveries >= 32);
    const firstPageDiscoveries = discoveries;
    const all = [...first.results];
    let page = first;
    let pages = 1;
    while (page.nextCursor) {
      page = await browseSearch(env, { ...request, cursor: page.nextCursor });
      assert.equal(page.offset, all.length);
      assert.equal(page.total, first.total);
      all.push(...page.results);
      pages++;
    }
    assert.equal(pages, 9);
    assert.deepEqual(all.map(row => ({ id: row.documentId, date: row.decisionDate })), expected);
    assert.equal(discoveries, firstPageDiscoveries);
    await assert.rejects(browseSearch(env, { ...request, query: "repair", cursor: first.nextCursor }), /does not match/);
    await assert.rejects(search(env, { ...request, cursor: first.nextCursor }), /does not match/);
    await assert.rejects(browseSearch(env, { ...request, offset: 25 }), /browse cursor/);
    const limited = await browseSearch(env, { ...request, filters: { approvedOnly: false, fromDate: "2026-01-01" } });
    assert.equal(limited.total, 4);
    assert.ok(limited.results.every(row => row.corpusTier === "provisional"));

    const count = () => stores[0].sqlite.prepare("SELECT COUNT(*) AS n FROM search_sessions").get().n;
    for (let i=0; i<15; i++) {
      // Populate the remaining reservations without repeating shard reads.
      stores[0].sqlite.prepare(`INSERT INTO search_sessions
        SELECT ?,secret,request_hash,scope,ranking_version,corpus_revision,payload_json,payload_bytes,created_at,expires_at
        FROM search_sessions WHERE id=?`).run("fixture-session-"+i,first.nextCursor.split(".")[1]);
    }
    assert.equal(count(),16);
    await assert.rejects(browseSearch(env, request), /at capacity/);
    const ranked = await search(env, { ...request, limit: 1 });
    assert.equal(ranked.total, 200);
    assert.ok(ranked.nextCursor);
    assert.equal(count(),17);
  } finally {
    fixture.close();
  }
});
