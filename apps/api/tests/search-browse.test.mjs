import test from "node:test";
import assert from "node:assert/strict";
import { createHash, createHmac } from "node:crypto";
import { gzipSync } from "node:zlib";
import { memoryD1 } from "./helpers/d1-memory.mjs";
import { createPartitionFixture } from "./helpers/corpus-partitions.mjs";
import { loadTs } from "./helpers/load-ts.mjs";

const { corpusPartitionIndex } = loadTs("src/services/corpus-partitions.ts");
const { buildDocumentTextArtifactStatements } = loadTs("src/services/ingest.ts");
const { browseSearch } = loadTs("src/services/search-browse.ts");
const { search } = loadTs("src/services/search.ts");
const { createSearchSession, readSearchSession, searchSessionPolicy, searchSnapshotPage } =
  loadTs("src/services/search-sessions.ts");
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
        expected.push({ documentId: id, decisionDate: date, title: "Decision " + i, citation: "Test", corpusTier: "provisional" });
      }
    }
    for (const [index, store] of stores.entries()) manifest.partitions[index].revision =
      store.sqlite.prepare("SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1").get().revision;
    env.CORPUS_PARTITIONS_JSON = JSON.stringify(manifest);
    expected.sort((a, b) => (b.decisionDate ?? "").localeCompare(a.decisionDate ?? "") ||
      (a.documentId < b.documentId ? -1 : 1));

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
    const coordinator = stores[0].sqlite;
    const current = coordinator.prepare("SELECT * FROM search_sessions WHERE id=?").get(first.nextCursor.split(".")[1]);
    assert.equal(current.scope, "public-browse-index-v3");
    assert.deepEqual(JSON.parse(current.payload_json).results, expected.map(({ documentId }) => ({ documentId })));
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
    assert.deepEqual(all, expected);
    assert.equal(discoveries, firstPageDiscoveries);
    await assert.rejects(browseSearch(env, { ...request, query: "repair", cursor: first.nextCursor }), /does not match/);
    await assert.rejects(search(env, { ...request, cursor: first.nextCursor }), /does not match/);
    await assert.rejects(browseSearch(env, { ...request, offset: 25 }), /browse cursor/);
    const limited = await browseSearch(env, { ...request, filters: { approvedOnly: false, fromDate: "2026-01-01" } });
    assert.equal(limited.total, 4);
    assert.ok(limited.results.every(row => row.corpusTier === "provisional"));

    // A signed cursor issued before the upgrade keeps its original ordered results.
    const legacyId = "00000000-0000-4000-8000-000000000001";
    const legacyScope = "public-browse-corpus-v1";
    const legacyPayload = JSON.stringify({ results: expected });
    coordinator.prepare(`INSERT INTO search_sessions
      (id,secret,request_hash,scope,ranking_version,corpus_revision,payload_json,payload_bytes,created_at,expires_at)
      VALUES(?,?,?,?,?,?,?,?,?,?)`).run(
      legacyId, current.secret, current.request_hash, legacyScope, current.ranking_version, current.corpus_revision,
      legacyPayload, Buffer.byteLength(legacyPayload), current.created_at, current.expires_at
    );
    const signature = createHmac("sha256", current.secret).update(
      `${legacyId}|25|${current.request_hash}|${current.corpus_revision}|${current.ranking_version}|${legacyScope}`
    ).digest("hex");
    const legacyPage = await browseSearch(env, { ...request, cursor: `s1.${legacyId}.25.${signature}` });
    assert.deepEqual(legacyPage.results, expected.slice(25, 50));

    const count = () => coordinator.prepare("SELECT COUNT(*) AS n FROM search_sessions").get().n;
    for (let i=0; i<14; i++) {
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
    // C1: stopwords ("for", "the") must be stripped from browse discovery so unrelated docs are not matched.
    coordinator.exec("DELETE FROM search_sessions");
    const withStopwords = await browseSearch(env, { ...request, query: "eviction for the" });
    assert.equal(withStopwords.total, expected.length);
    await assert.rejects(browseSearch(env, { ...request, query: "the and for" }), /Enter a search term/);
  } finally {
    fixture.close();
  }
});

test("a full-corpus browse index fits the existing snapshot limit and round-trips signed offsets", async () => {
  const { DB, sqlite } = memoryD1();
  try {
    const env = { DB };
    const revision = sqlite.prepare("SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1").get().revision;
    const fullResults = Array.from({ length: 13_921 }, (_, index) => {
      const hash = createHash("sha256").update(String(index)).digest("hex");
      const uuid = [hash.slice(0, 8), hash.slice(8, 12), hash.slice(12, 16),
        hash.slice(16, 20), hash.slice(20, 32)].join("-");
      return { documentId: "doc_" + uuid, title: "Decision " + hash.slice(32), citation: "Case " + index,
        decisionDate: "2026-01-01", corpusTier: "provisional" };
    });
    const storedFull = JSON.stringify(gzipSync(JSON.stringify({ results: fullResults })).toString("base64"));
    assert.ok(Buffer.byteLength(storedFull) > searchSessionPolicy.maxBytes);
    const snapshot = { results: fullResults.map(({ documentId }) => ({ documentId })) };
    const row = await createSearchSession(env, request, "browse", snapshot, revision);
    assert.equal(row.scope, "public-browse-index-gzip-v3");
    assert.ok(Buffer.byteLength(row.payload_json) <= searchSessionPolicy.maxBytes);
    const page = await searchSnapshotPage(env, request, snapshot, 9_975, revision, row);
    const saved = await readSearchSession(env, { ...request, cursor: page.nextCursor }, "browse");
    assert.equal(saved.position, 10_000);
    assert.deepEqual(saved.snapshot, snapshot);
  } finally {
    sqlite.close();
  }
});

test("a 557-page browse renews signed idle deadlines through the final page", async t => {
  const { DB, sqlite } = memoryD1();
  let now = Date.parse("2026-11-30T00:00:00Z");
  t.mock.method(Date, "now", () => now);
  try {
    const env = { DB };
    const revision = sqlite.prepare("SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1").get().revision;
    const snapshot = { results: Array.from({ length: 13_914 }, (_, index) => {
      const hash = createHash("sha256").update(String(index)).digest("hex");
      return { documentId: "doc_" + hash.slice(0, 36) };
    }) };
    const row = await createSearchSession(env, request, "browse", snapshot, revision);
    const started = now;
    const saved = [];
    let page = await searchSnapshotPage(env, request, snapshot, 0, revision, row);
    const firstCursor = page.nextCursor;
    let pages = 1;
    while (page.nextCursor) {
      saved.push(...page.results);
      now += 3_000;
      const part = await readSearchSession(env, { ...request, cursor: page.nextCursor }, "browse");
      assert.equal(part.position, saved.length);
      page = await searchSnapshotPage(env, request, part.snapshot, part.position, revision, part.row, part.cursorExpiresAt);
      pages++;
    }
    saved.push(...page.results);
    assert.equal(pages, 557);
    assert.equal(now - started, 1_668_000);
    assert.deepEqual(saved, snapshot.results);
    assert.equal(sqlite.prepare("SELECT COUNT(*) AS n FROM search_sessions").get().n, 1);
    assert.equal(sqlite.prepare("SELECT expires_at FROM search_sessions").get().expires_at, started + 1_800_000);
    await assert.rejects(readSearchSession(env, { ...request, cursor: firstCursor }, "browse"), /has expired/);
  } finally {
    sqlite.close();
  }
});

test("browse idle deadlines are signed and clamped by the hard expiration", async t => {
  const { DB, sqlite } = memoryD1();
  let now = Date.parse("2026-11-30T00:00:00Z");
  t.mock.method(Date, "now", () => now);
  try {
    const env = { DB };
    const revision = sqlite.prepare("SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1").get().revision;
    const snapshot = { results: Array.from({ length: 150 }, (_, index) => ({ documentId: "fixture-" + index })) };
    const row = await createSearchSession(env, request, "browse", snapshot, revision);
    let page = await searchSnapshotPage(env, request, snapshot, 0, revision, row);

    const parts = page.nextCursor.split(".");
    parts[3] = String(Number(parts[3]) + 60_000);
    await assert.rejects(readSearchSession(env, { ...request, cursor: parts.join(".") }, "browse"), /Invalid search cursor/);

    for (let steps = 0; steps < 3; steps++) {
      now += 590_000;
      const prior = await readSearchSession(env, { ...request, cursor: page.nextCursor }, "browse");
      page = await searchSnapshotPage(env, request, prior.snapshot, prior.position, revision, prior.row, prior.cursorExpiresAt);
    }
    assert.equal(Number(page.nextCursor.split(".")[3]), row.expires_at);
    now = row.expires_at;
    await assert.rejects(readSearchSession(env, { ...request, cursor: page.nextCursor }, "browse"), /has expired/);
  } finally {
    sqlite.close();
  }
});
