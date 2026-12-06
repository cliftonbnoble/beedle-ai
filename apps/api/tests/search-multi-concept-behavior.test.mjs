import test from "node:test";
import assert from "node:assert/strict";
import { loadTs } from "./helpers/load-ts.mjs";

const {
  chooseVectorQuery,
  expandQueryForRetrieval,
  shouldSkipVectorSearch
} = loadTs("src/services/search-query-plan.ts");
const { scoreRow } = loadTs("src/services/search-ranking.ts");
const { buildQueryDerivedContext } = loadTs("src/services/search-query-analysis.ts");
const { buildWholeWordLexicalMatchClause } = loadTs("src/services/search-lexical-sql.ts");

function makeRow(id, text, sectionLabel = "Conclusions of Law") {
  return {
    chunkId: `chunk_${id}`,
    documentId: `doc_${id}`,
    title: `Case ${id}`,
    citation: `T-${id}`,
    authorName: "Erin E. Katayama",
    fileType: "decision_docx",
    jurisdiction: "San Francisco",
    decisionDate: "2024-01-15",
    sourceLink: "https://example.invalid",
    corpusTier: "trusted",
    sectionLabel,
    paragraphAnchor: "p1",
    citationAnchor: "c1",
    chunkText: text,
    indexCodesJson: "[]",
    rulesSectionsJson: "[]",
    ordinanceSectionsJson: "[]"
  };
}

test("C4 & H1: multi-concept mold+window+eviction query is not hijacked by broken-window expansion or penalties", () => {
  const query = "mold in the window for an eviction";
  const expanded = expandQueryForRetrieval(query);
  assert.doesNotMatch(expanded, /inoperable windows|window latch|window sash/);

  const vectorQuery = chooseVectorQuery(query);
  assert.equal(vectorQuery, query);

  assert.equal(shouldSkipVectorSearch(query, { approvedOnly: true }, "keyword"), false);

  // Pure broken-window query still gets window-specific expansion & vector query
  assert.match(expandQueryForRetrieval("broken windows"), /inoperable windows/);
  assert.match(chooseVectorQuery("broken windows"), /inoperable windows/);

  const context = {
    query,
    retrievalQuery: expanded,
    vectorQuery,
    queryType: "keyword",
    filters: { approvedOnly: true },
    snippetMaxLength: 300
  };
  context.derived = buildQueryDerivedContext(context);

  const moldEvictionRow = makeRow(
    "1",
    "The landlord served an eviction notice after the tenant reported extensive black mold around the bedroom window."
  );
  const brokenWindowOnlyRow = makeRow(
    "2",
    "The tenant sought a rent reduction for inoperable windows with a broken window sash and defective window latch."
  );

  const moldScore = scoreRow(moldEvictionRow, 0, context);
  const brokenWindowScore = scoreRow(brokenWindowOnlyRow, 0, context);

  assert.ok(
    !moldScore.why.includes("windows_context_missing_penalty"),
    `Expected no windows_context_missing_penalty, got: ${moldScore.why.join(", ")}`
  );
  assert.ok(
    moldScore.rerankScore > brokenWindowScore.rerankScore,
    `Expected mold+window+eviction (${moldScore.rerankScore}) > broken-window-only (${brokenWindowScore.rerankScore})`
  );
});

test("M8: whole-word SQL normalizer strips quotes, question marks, brackets, and tabs", () => {
  const { clause } = buildWholeWordLexicalMatchClause("c.text", "d.citation", "d.title", "d.author", ["mold"]);
  assert.match(clause, /char\(9\)/);
  assert.match(clause, /'"'/);
  assert.match(clause, /'\?'/);
  assert.match(clause, /'\['/);
});
