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

test("Claude H9 & Codex P2 #2: caption cap holds on short substantive sets and after global shard merge", () => {
  const context = {
    query: "mold repair",
    retrievalQuery: "mold repair",
    vectorQuery: "mold repair",
    queryType: "keyword",
    filters: { approvedOnly: true },
    snippetMaxLength: 300
  };
  context.derived = buildQueryDerivedContext(context);

  const captionRows = Array.from({ length: 30 }, (_, i) => ({
    row: { ...makeRow(`cap_${i}`, "2024-01-01", "Caption text"), sectionLabel: "Caption" },
    diagnostics: makeDiagnostics(0.95 - i * 0.005)
  }));
  const substantiveRows = Array.from({ length: 3 }, (_, i) => ({
    row: { ...makeRow(`sub_${i}`, "2024-01-01", "Conclusions text"), sectionLabel: "Conclusions of Law" },
    diagnostics: makeDiagnostics(0.7 - i * 0.01)
  }));

  // Short substantive set (3 substantive + 30 captions): must cap at 8 captions (11 total), never padding page 1 to 17 captions
  const guarded = applyLowSignalStructuralGuard([...captionRows, ...substantiveRows], context, 200);
  const first20Captions = guarded.slice(0, 20).filter((item) => item.row.sectionLabel === "Caption").length;
  assert.equal(first20Captions, 8, "Page 1 must cap low-signal caption rows at 8 even when substantive matches run out");
  assert.equal(guarded.length, 11, "Short page returns all 3 substantive rows plus at most 8 captions");

  // Multi-shard merge: 2 shards each returning 10 higher-scoring captions + 10 substantive rows must cap merged captions at 8
  const mkResult = (id, score, sectionLabel) => ({
    documentId: id,
    title: id,
    citation: id,
    decisionDate: "2024-01-01",
    score,
    snippet: "text",
    matchedPassage: { sectionLabel }
  });
  const shard1 = {
    results: [
      ...Array.from({ length: 10 }, (_, i) => mkResult(`s1_cap_${i}`, 0.99 - i * 0.001, "Caption")),
      ...Array.from({ length: 10 }, (_, i) => mkResult(`s1_sub_${i}`, 0.7 - i * 0.001, "Conclusions of Law"))
    ]
  };
  const shard2 = {
    results: [
      ...Array.from({ length: 10 }, (_, i) => mkResult(`s2_cap_${i}`, 0.985 - i * 0.001, "Caption")),
      ...Array.from({ length: 10 }, (_, i) => mkResult(`s2_sub_${i}`, 0.69 - i * 0.001, "Findings of Fact"))
    ]
  };
  const merged = mergePartitionSearchResults([shard1, shard2]);
  const mergedPage1Captions = merged.slice(0, 20).filter((row) => row.matchedPassage.sectionLabel === "Caption").length;
  assert.equal(mergedPage1Captions, 8, "Global shard merge must keep page 1 captions capped at 8");
  assert.equal(merged.length, 28, "Merged list keeps all 20 substantive rows plus at most 8 captions");
});
