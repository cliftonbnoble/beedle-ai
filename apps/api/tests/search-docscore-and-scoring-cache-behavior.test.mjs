import test from "node:test";
import assert from "node:assert/strict";
import { loadTs } from "./helpers/load-ts.mjs";

const { buildDecisionScopedCandidates, orderDecisionFirst, applyLowSignalStructuralGuard } = loadTs("src/services/search-candidates.ts");
const { buildQueryDerivedContext } = loadTs("src/services/search-query-analysis.ts");
const { mergePartitionSearchResults } = loadTs("src/services/search-partitions.ts");

function makeRow(id, date, text) {
  return {
    chunkId: `chunk_${id}`,
    documentId: `doc_${id}`,
    title: `Case ${id}`,
    citation: `T-${id}`,
    authorName: "Erin E. Katayama",
    fileType: "decision_docx",
    jurisdiction: "San Francisco",
    decisionDate: date,
    sourceLink: "https://example.invalid",
    corpusTier: "trusted",
    sectionLabel: "Conclusions of Law",
    paragraphAnchor: "p1",
    citationAnchor: "c1",
    chunkText: text,
    indexCodesJson: "[]",
    rulesSectionsJson: "[]",
    ordinanceSectionsJson: "[]"
  };
}

function makeDiagnostics(rerankScore, lexicalScore = 0.6) {
  return {
    lexicalScore,
    vectorScore: 0,
    exactPhraseBoost: 0,
    citationBoost: 0,
    metadataBoost: 0,
    sectionBoost: 0.1,
    partyNameBoost: 0,
    judgeNameBoost: 0,
    rerankScore,
    why: ["test"]
  };
}

test("C5 & M9: orderDecisionFirst preserves documentScore and tie-breaks by newest decisionDate", () => {
  const context = {
    query: "repair notice",
    retrievalQuery: "repair notice",
    vectorQuery: "repair notice",
    queryType: "keyword",
    filters: { approvedOnly: true },
    snippetMaxLength: 300
  };
  context.derived = buildQueryDerivedContext(context);

  const olderDoc = makeRow("a_old", "2020-01-01", "The tenant gave written repair notice to the landlord.");
  const newerDoc = makeRow("z_new", "2025-05-01", "The tenant gave written repair notice to the landlord.");
  const ordered = orderDecisionFirst(
    [
      { row: olderDoc, diagnostics: makeDiagnostics(0.5) },
      { row: newerDoc, diagnostics: makeDiagnostics(0.5) }
    ],
    context
  );

  assert.equal(ordered[0].row.documentId, "doc_z_new");
  assert.ok(typeof ordered[0].documentScore === "number" && ordered[0].documentScore > 0);

  // Partition merge also tie-breaks equal scores by decisionDate DESC
  const merged = mergePartitionSearchResults([
    { results: [{ documentId: "doc_a", score: 0.8, decisionDate: "2021-01-01" }] },
    { results: [{ documentId: "doc_b", score: 0.8, decisionDate: "2025-02-01" }] }
  ]);
  assert.deepEqual(merged.map((r) => r.documentId), ["doc_b", "doc_a"]);
});

test("L1: buildDecisionScopedCandidates reuses pre-scored diagnostics without consuming extra scoringOperations", () => {
  let scoringOps = 0;
  const context = {
    query: "repair notice",
    retrievalQuery: "repair notice",
    vectorQuery: "repair notice",
    queryType: "keyword",
    filters: { approvedOnly: true },
    snippetMaxLength: 300,
    workBudget: {
      consume(key) {
        if (key === "scoringOperations") scoringOps += 1;
      }
    }
  };
  context.derived = buildQueryDerivedContext(context);

  const rowA = makeRow("a", "2024-01-01", "The tenant gave written repair notice to the landlord.");
  const rowOutOfScope = makeRow("b", "2024-01-02", "The tenant gave written repair notice to the landlord.");
  const preScored = new Map([[rowA.chunkId, makeDiagnostics(0.75)]]);

  const result = buildDecisionScopedCandidates(
    [rowA, rowOutOfScope],
    new Map(),
    context,
    [rowA.documentId],
    [],
    { preScoredByChunkId: preScored }
  );

  assert.equal(result.length, 1);
  assert.equal(scoringOps, 0, "Pre-scored in-scope rows and out-of-scope rows must not call scoreRow again");
});

test("Claude B4: emitted documentScore is partition-independent even when another shard has a strong cohort hit", () => {
  const context = {
    query: "security camera privacy",
    retrievalQuery: "security camera privacy",
    vectorQuery: "security camera privacy",
    queryType: "keyword",
    filters: { approvedOnly: true },
    snippetMaxLength: 300
  };
  context.derived = buildQueryDerivedContext(context);

  const sharedRow = makeRow("shared", "2024-02-01", "The tenant raised an invasion of privacy concern about common hallway activity.");
  const strongCameraRow = makeRow("strong", "2024-03-01", "The landlord installed a surveillance security camera aimed directly at the tenant doorway, violating privacy.");

  const alone = orderDecisionFirst([{ row: sharedRow, diagnostics: makeDiagnostics(0.8) }], context);
  const withStrongCohort = orderDecisionFirst(
    [
      { row: strongCameraRow, diagnostics: makeDiagnostics(0.95) },
      { row: sharedRow, diagnostics: makeDiagnostics(0.8) }
    ],
    context
  );
  const sharedInCohort = withStrongCohort.find((item) => item.row.documentId === sharedRow.documentId);
  assert.equal(
    sharedInCohort.documentScore,
    alone[0].documentScore,
    "Identical decisions in different hash partitions must emit the same comparable documentScore"
  );
});

test("Claude H9: applyLowSignalStructuralGuard bounds low-signal caption rows to at most 8 even at limit 200", () => {
  const context = {
    query: "mold repair",
    retrievalQuery: "mold repair",
    vectorQuery: "mold repair",
    queryType: "keyword",
    filters: { approvedOnly: true },
    snippetMaxLength: 300
  };
  context.derived = buildQueryDerivedContext(context);

  const captionRows = Array.from({ length: 15 }, (_, i) => ({
    row: { ...makeRow(`cap_${i}`, "2024-01-01", "Caption text"), sectionLabel: "Caption" },
    diagnostics: makeDiagnostics(0.9 - i * 0.01)
  }));
  const substantiveRows = Array.from({ length: 15 }, (_, i) => ({
    row: { ...makeRow(`sub_${i}`, "2024-01-01", "Conclusions text"), sectionLabel: "Conclusions of Law" },
    diagnostics: makeDiagnostics(0.7 - i * 0.01)
  }));

  const guarded = applyLowSignalStructuralGuard([...captionRows, ...substantiveRows], context, 200);
  const first20Captions = guarded.slice(0, 20).filter((item) => item.row.sectionLabel === "Caption").length;
  assert.equal(first20Captions, 8, "Page 1 must cap low-signal caption rows at 8 rather than 20");
  assert.equal(guarded.length, 30, "All 30 rows remain available across pagination");
});
