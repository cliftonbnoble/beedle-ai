import test from "node:test";
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { loadTs } from "./helpers/load-ts.mjs";

const { buildSearchScope, activeStructuredFilterKinds } = loadTs("src/services/search-filter-policy.ts");
const { judgeSqlMatchValues } = loadTs("src/services/judges.ts");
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
