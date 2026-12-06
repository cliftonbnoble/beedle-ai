import test from "node:test";
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { loadTs } from "./helpers/load-ts.mjs";

const { buildSearchScope, activeStructuredFilterKinds } = loadTs("src/services/search-filter-policy.ts");
const { fetchChunksByIds } = loadTs("src/services/search-fts.ts");
const { judgeSqlMatchValues } = loadTs("src/services/judges.ts");
const { memoryD1 } = await import("./helpers/d1-memory.mjs");
const { searchRequestSchema, canonicalJudgeNames } = loadTs("../../packages/shared/src/index.ts");

test("H7 & Codex P1 #4 / P2 #7: judge filter uses single JSON bind within D1 100-param limit and stays monotonic from 4 to 5+ judges", () => {
  const juarez = judgeSqlMatchValues("René Juárez", { includeHonorifics: true });
  assert.ok(juarez.includes("René Juárez"));
  assert.ok(juarez.includes("Rene Juarez"));
  assert.ok(juarez.includes("Judge René Juárez"));
  assert.ok(juarez.includes("Judge Rene Juarez"));

  // Codex P1 #4 worst-case combined filters + 4 judges (and all 12 judges!) must stay well below 100 binds even when double-bound
  const fourJudges = ["René Juárez", "Deborah K. Lim", "Erin E. Katayama", "Michael J. Berg"];
  const heavy4 = searchRequestSchema.parse({
    query: "rent increase",
    filters: {
      indexCodes: ["J5"],
      rulesSection: "6.10",
      ordinanceSection: "37.9",
      fileType: "decision_docx",
      fromDate: "1990-01-01",
      judgeNames: fourJudges
    }
  });
  const scope4 = buildSearchScope(heavy4, "trusted_only");
  assert.ok(scope4.params.length * 2 + 2 < 100, `4-judge double-bound params (${scope4.params.length * 2 + 2}) must stay under D1's 100-bind limit`);

  const heavyAll = searchRequestSchema.parse({
    query: "rent increase",
    filters: {
      indexCodes: ["J5"],
      rulesSection: "6.10",
      ordinanceSection: "37.9",
      fileType: "decision_docx",
      fromDate: "1990-01-01",
      judgeNames: [...canonicalJudgeNames]
    }
  });
  const scopeAll = buildSearchScope(heavyAll, "trusted_only");
  assert.ok(scopeAll.params.length * 2 + 2 < 100, `12-judge double-bound params (${scopeAll.params.length * 2 + 2}) must stay under D1's 100-bind limit`);

  // Codex P2 #7: adding a 5th judge must preserve "Judge Deborah K. Lim" matches in SQLite
  const db = new DatabaseSync(":memory:");
  try {
    db.exec(`
      CREATE TABLE documents (
        id TEXT PRIMARY KEY,
        author_name TEXT,
        file_type TEXT,
        ingestion_state TEXT,
        ingestion_completed_at TEXT,
        expected_chunk_count INTEGER,
        rejected_at TEXT,
        source_r2_key TEXT,
        searchable_at TEXT,
        published_revision INTEGER,
        document_revision INTEGER,
        approved_at TEXT,
        approved_revision INTEGER,
        qc_required_confirmed INTEGER,
        approval_policy_version TEXT,
        reference_catalog_version TEXT
      );
      CREATE TABLE document_source_revisions (document_id TEXT, record_id TEXT, source_revision INTEGER);
      CREATE TABLE source_records (record_id TEXT, published_source_revision INTEGER);
      CREATE TABLE legal_catalog_state (singleton INTEGER PRIMARY KEY, active_version TEXT);
      INSERT INTO legal_catalog_state VALUES (1, 'v1');
      INSERT INTO documents VALUES
        ('lim-honorific', 'Judge Deborah K. Lim', 'decision_docx', 'ready', 'now', 1, NULL, 'k1', 'now', 1, 1, 'now', 1, 1, 'reviewer-policy-1', 'v1'),
        ('juarez-ascii', 'Rene Juarez', 'decision_docx', 'ready', 'now', 1, NULL, 'k2', 'now', 1, 1, 'now', 1, 1, 'reviewer-policy-1', 'v1'),
        ('yick', 'Andrew Yick', 'decision_docx', 'ready', 'now', 1, NULL, 'k3', 'now', 1, 1, 'now', 1, 1, 'reviewer-policy-1', 'v1');
    `);
    const s4 = buildSearchScope(searchRequestSchema.parse({ query: "mold", filters: { judgeNames: fourJudges } }), "trusted_only");
    const ids4 = db.prepare(`SELECT d.id FROM documents d ${s4.where} ORDER BY d.id`).all(...s4.params).map((r) => r.id);
    assert.deepEqual(ids4, ["juarez-ascii", "lim-honorific"]);

    const s5 = buildSearchScope(
      searchRequestSchema.parse({ query: "mold", filters: { judgeNames: [...fourJudges, "Andrew Yick"] } }),
      "trusted_only"
    );
    const ids5 = db.prepare(`SELECT d.id FROM documents d ${s5.where} ORDER BY d.id`).all(...s5.params).map((r) => r.id);
    assert.deepEqual(ids5, ["juarez-ascii", "lim-honorific", "yick"], "adding 5th judge must preserve honorific Judge Deborah K. Lim");
  } finally {
    db.close();
  }
});

test("M5: decisionSeries filter accepts T200123 and T-190001 titles while rejecting prose titles starting with T or L", () => {
  const db = new DatabaseSync(":memory:");
  try {
    db.exec(`
      CREATE TABLE documents (
        id TEXT PRIMARY KEY,
        citation TEXT,
        case_number TEXT,
        title TEXT,
        file_type TEXT,
        ingestion_state TEXT,
        ingestion_completed_at TEXT,
        expected_chunk_count INTEGER,
        rejected_at TEXT,
        source_r2_key TEXT,
        searchable_at TEXT,
        published_revision INTEGER,
        document_revision INTEGER,
        approved_at TEXT,
        approved_revision INTEGER,
        qc_required_confirmed INTEGER,
        approval_policy_version TEXT,
        reference_catalog_version TEXT
      );
      CREATE TABLE document_source_revisions (document_id TEXT, record_id TEXT, source_revision INTEGER);
      CREATE TABLE source_records (record_id TEXT, published_source_revision INTEGER);
      CREATE TABLE legal_catalog_state (singleton INTEGER PRIMARY KEY, active_version TEXT);
      INSERT INTO legal_catalog_state VALUES (1, 'v1');
      INSERT INTO documents VALUES
        ('t-cit', 'T190001', NULL, 'Mold Claim', 'decision_docx', 'ready', 'now', 1, NULL, 'k1', 'now', 1, 1, 'now', 1, 1, 'reviewer-policy-1', 'v1'),
        ('t-title-case', '', '', 'T200123 Leak Claim', 'decision_docx', 'ready', 'now', 1, NULL, 'k2', 'now', 1, 1, 'now', 1, 1, 'reviewer-policy-1', 'v1'),
        ('t-title-hyphen', '', '', 'T-190001 Mold Claim', 'decision_docx', 'ready', 'now', 1, NULL, 'k5', 'now', 1, 1, 'now', 1, 1, 'reviewer-policy-1', 'v1'),
        ('prose-t', '', '', 'Tenant v. Landlord', 'decision_docx', 'ready', 'now', 1, NULL, 'k3', 'now', 1, 1, 'now', 1, 1, 'reviewer-policy-1', 'v1'),
        ('prose-l', '', '', 'Landlord Petition', 'decision_docx', 'ready', 'now', 1, NULL, 'k4', 'now', 1, 1, 'now', 1, 1, 'reviewer-policy-1', 'v1');
    `);
    const parsedT = searchRequestSchema.parse({ query: "mold", filters: { decisionSeries: "T" } });
    const scopeT = buildSearchScope(parsedT, "trusted_only");
    const idsT = db.prepare(`SELECT d.id FROM documents d ${scopeT.where} ORDER BY d.id`).all(...scopeT.params).map((r) => r.id);
    assert.deepEqual(idsT, ["t-cit", "t-title-case", "t-title-hyphen"]);

    const parsedL = searchRequestSchema.parse({ query: "mold", filters: { decisionSeries: "L" } });
    const scopeL = buildSearchScope(parsedL, "trusted_only");
    const idsL = db.prepare(`SELECT d.id FROM documents d ${scopeL.where} ORDER BY d.id`).all(...scopeL.params).map((r) => r.id);
    assert.deepEqual(idsL, []);
  } finally {
    db.close();
  }
});

test("M7: activeStructuredFilterKinds includes chunk_type when filters.chunkType is set", () => {
  const kinds = activeStructuredFilterKinds({ approvedOnly: true, chunkType: "conclusions_of_law" });
  assert.ok(kinds.includes("chunk_type"));
});

test("Codex re-review P1 #3: fetchChunksByIds binds IDs via json_each within D1 100-bind limit and preserves active retrieval chunks", async () => {
  const { DB, sqlite } = memoryD1();
  try {
    const now = "2024-06-01T00:00:00.000Z";
    const activeCatalog = sqlite.prepare("SELECT active_version FROM legal_catalog_state WHERE singleton = 1").get()?.active_version || "v1";
    sqlite.exec(`
      INSERT INTO documents (
        id, file_type, jurisdiction, title, citation, author_name, decision_date,
        source_r2_key, source_link, index_codes_json, rules_sections_json, ordinance_sections_json,
        ingestion_state, expected_chunk_count, qc_required_confirmed, reference_catalog_version,
        created_at, updated_at
      ) VALUES (
        'doc-j5', 'decision_docx', 'San Francisco', 'Rent Increase J5', 'T240100', 'Judge Deborah K. Lim', '2024-05-01',
        'decision_docx/t240100.docx', 'https://example.invalid/t240100', '["J5"]', '["6.10"]', '["37.9"]',
        'preparing', 1, 1, '${activeCatalog}',
        '${now}', '${now}'
      );
      INSERT INTO document_sections (id, document_id, canonical_key, heading, section_order) VALUES
        ('sec-j5-1', 'doc-j5', 'findings_of_fact', 'Findings of Fact', 0);
      INSERT INTO section_paragraphs (id, section_id, anchor, paragraph_order, text) VALUES
        ('par-j5-1', 'sec-j5-1', 'p1', 0, 'Base rent increase under Rule 6.10.');
      INSERT INTO document_chunks (
        id, document_id, section_id, paragraph_id, paragraph_anchor, citation_anchor, section_label, chunk_order, chunk_text, token_estimate, created_at
      ) VALUES (
        'doc-chunk-1', 'doc-j5', 'sec-j5-1', 'par-j5-1', 'p1', 'T240100#p1', 'Findings of Fact', 0, 'Base rent increase under Rule 6.10.', 10, '${now}'
      );
      INSERT INTO retrieval_activation_batches (
        batch_id, created_at, trusted_document_count, trusted_chunk_count, activation_checksum, rollback_checksum
      ) VALUES (
        'batch-1', '${now}', 1, 1, 'chk-act', 'chk-rb'
      );
      INSERT INTO retrieval_search_chunks (
        chunk_id, batch_id, document_id, title, citation, source_file_ref, source_link,
        section_label, paragraph_anchor, citation_anchor, chunk_text,
        chunk_type, retrieval_priority, has_canonical_reference_alignment, active, created_at
      ) VALUES (
        'ret-only-chunk-1', 'batch-1', 'doc-j5', 'Rent Increase J5', 'T240100', 'decision_docx/t240100.docx', 'https://example.invalid/t240100',
        'Conclusions of Law', 'p2', 'T240100#p2', 'Active retrieval chunk for Rule 6.10 and Ordinance 37.9.',
        'conclusions_of_law', 'high', 1, 1, '${now}'
      );
      UPDATE documents
      SET ingestion_state = 'ready',
          ingestion_completed_at = '${now}',
          searchable_at = '${now}',
          published_revision = document_revision,
          approved_at = '${now}',
          approved_revision = document_revision,
          approval_policy_version = 'reviewer-policy-1'
      WHERE id = 'doc-j5';
    `);

    let maxObservedBinds = 0;
    const strictD1 = {
      prepare(sql) {
        const stmt = DB.prepare(sql);
        return {
          bind(...args) {
            if (args.length > 100) {
              throw new Error(`D1_ERROR: too many SQL variables (${args.length} > 100)`);
            }
            maxObservedBinds = Math.max(maxObservedBinds, args.length);
            return stmt.bind(...args);
          }
        };
      }
    };

    const parsed = searchRequestSchema.parse({
      query: "rent increase",
      filters: {
        indexCodes: ["J5"],
        rulesSection: "6.10",
        ordinanceSection: "37.9",
        fileType: "decision_docx",
        fromDate: "1990-01-01",
        judgeNames: ["René Juárez", "Deborah K. Lim", "Erin E. Katayama", "Michael J. Berg"]
      }
    });
    const scope = buildSearchScope(parsed, "trusted_only");
    const chunkIds = [
      "doc-chunk-1",
      "ret-only-chunk-1",
      ...Array.from({ length: 28 }, (_, i) => `missing-chunk-${i + 1}`)
    ];
    const rows = await fetchChunksByIds({ DB: strictD1 }, chunkIds, scope.where, scope.params);
    assert.ok(maxObservedBinds <= 100, `Expected <= 100 binds, observed ${maxObservedBinds}`);
    assert.equal(maxObservedBinds, scope.params.length * 2 + 2, "Chunk-ID hydration must bind IDs once per arm via json_each");
    const returnedIds = rows.map((row) => row.chunkId).sort();
    assert.deepEqual(returnedIds, ["doc-chunk-1", "ret-only-chunk-1"], "Active retrieval-only chunk must survive at 30 chunk IDs");

    // Also verify the >98-bind split-arm fallback preserves the active retrieval-only chunk without exceeding 100 binds
    const widePredicates = Array.from({ length: 50 }, () => "d.id != ?").join(" AND ");
    const wideParams = Array.from({ length: 50 }, (_, i) => `other-${i}`);
    maxObservedBinds = 0;
    const splitRows = await fetchChunksByIds({ DB: strictD1 }, chunkIds, `WHERE ${widePredicates}`, wideParams);
    assert.ok(maxObservedBinds <= 100, `Split-arm fallback must stay <= 100 binds (observed ${maxObservedBinds})`);
    assert.deepEqual(
      splitRows.map((row) => row.chunkId).sort(),
      ["doc-chunk-1", "ret-only-chunk-1"],
      "Split-arm fallback must return both document_chunks and active retrieval_search_chunks"
    );

    // Codex final-review P2 #2: non-schema retrieval read failures must propagate instead of returning silent partial results
    const failingRetrievalD1 = {
      prepare(sql) {
        if (sql.includes("retrieval_search_chunks")) {
          return {
            bind() {
              return {
                async all() {
                  throw new Error("D1_ERROR: transient retrieval read timeout");
                }
              };
            }
          };
        }
        return DB.prepare(sql);
      }
    };
    await assert.rejects(
      fetchChunksByIds({ DB: failingRetrievalD1 }, chunkIds, scope.where, scope.params),
      /transient retrieval read timeout/,
      "Combined-query retrieval failure must propagate instead of silently dropping active retrieval chunks"
    );
    await assert.rejects(
      fetchChunksByIds({ DB: failingRetrievalD1 }, chunkIds, `WHERE ${widePredicates}`, wideParams),
      /transient retrieval read timeout/,
      "Split-arm retrieval failure must propagate instead of silently dropping active retrieval chunks"
    );

    // Legacy schema without retrieval_search_chunks still falls back to document_chunks cleanly
    const legacyNoRetrievalTableD1 = {
      prepare(sql) {
        if (sql.includes("retrieval_search_chunks")) {
          return {
            bind() {
              return {
                async all() {
                  throw new Error("no such table: retrieval_search_chunks");
                }
              };
            }
          };
        }
        return DB.prepare(sql);
      }
    };
    const legacyRows = await fetchChunksByIds({ DB: legacyNoRetrievalTableD1 }, chunkIds, scope.where, scope.params);
    assert.deepEqual(legacyRows.map((row) => row.chunkId), ["doc-chunk-1"]);

    // Codex Fix 15 P3: prefix-matched table name (retrieval_search_chunks_archive) must NOT trigger legacy fallback
    const prefixTableErrorD1 = {
      prepare(sql) {
        if (sql.includes("retrieval_search_chunks")) {
          return {
            bind() {
              return {
                async all() {
                  throw new Error("no such table: retrieval_search_chunks_archive");
                }
              };
            }
          };
        }
        return DB.prepare(sql);
      }
    };
    await assert.rejects(
      fetchChunksByIds({ DB: prefixTableErrorD1 }, chunkIds, scope.where, scope.params),
      /retrieval_search_chunks_archive/,
      "Combined query must not fall back on a different table sharing the retrieval_search_chunks prefix"
    );
    await assert.rejects(
      fetchChunksByIds({ DB: prefixTableErrorD1 }, chunkIds, `WHERE ${widePredicates}`, wideParams),
      /retrieval_search_chunks_archive/,
      "Split query must not fall back on a different table sharing the retrieval_search_chunks prefix"
    );
  } finally {
    sqlite.close();
  }
});
