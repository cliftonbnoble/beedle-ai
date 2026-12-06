import test from "node:test";
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { loadTs } from "./helpers/load-ts.mjs";

const { buildSearchScope, activeStructuredFilterKinds } = loadTs("src/services/search-filter-policy.ts");
const { judgeSqlMatchValues } = loadTs("src/services/judges.ts");
const { searchRequestSchema } = loadTs("../../packages/shared/src/index.ts");

test("H7: judge filter matches canonical, unaccented, middle-initial-less, and honorific forms", () => {
  const juarez = judgeSqlMatchValues("René Juárez", { includeHonorifics: true });
  assert.ok(juarez.includes("René Juárez"));
  assert.ok(juarez.includes("Rene Juarez"));
  assert.ok(juarez.includes("Judge René Juárez"));
  assert.ok(juarez.includes("Judge Rene Juarez"));

  const lim = judgeSqlMatchValues("Deborah K. Lim", { includeHonorifics: true });
  assert.ok(lim.includes("Deborah K. Lim"));
  assert.ok(lim.includes("Deborah Lim"));

  const parsed = searchRequestSchema.parse({ query: "mold", filters: { judgeNames: ["René Juárez"] } });
  const scope = buildSearchScope(parsed, "trusted_only");
  assert.ok(scope.params.includes("René Juárez"));
  assert.ok(scope.params.includes("Rene Juarez"));
});

test("M5: decisionSeries filter does not misclassify prose titles starting with T or L", () => {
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
        ('prose-t', '', '', 'Tenant v. Landlord', 'decision_docx', 'ready', 'now', 1, NULL, 'k3', 'now', 1, 1, 'now', 1, 1, 'reviewer-policy-1', 'v1'),
        ('prose-l', '', '', 'Landlord Petition', 'decision_docx', 'ready', 'now', 1, NULL, 'k4', 'now', 1, 1, 'now', 1, 1, 'reviewer-policy-1', 'v1');
    `);
    const parsedT = searchRequestSchema.parse({ query: "mold", filters: { decisionSeries: "T" } });
    const scopeT = buildSearchScope(parsedT, "trusted_only");
    const idsT = db.prepare(`SELECT d.id FROM documents d ${scopeT.where} ORDER BY d.id`).all(...scopeT.params).map((r) => r.id);
    assert.deepEqual(idsT, ["t-cit", "t-title-case"]);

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
