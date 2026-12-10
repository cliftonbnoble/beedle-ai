import test from "node:test";
import assert from "node:assert/strict";
import { loadTs } from "./helpers/load-ts.mjs";

const { SHORT_SEARCH_DOMAIN_TOKENS: domain, SHORT_SEARCH_FILLER_TOKENS: filler } = loadTs("../../packages/shared/src/index.ts");
const { meaningfulLexicalTokens } = loadTs("src/services/search-text.ts");
const { MAX_LOW_SIGNAL_STRUCTURAL_RESULTS } = loadTs("src/services/search-evidence-policy.ts");
const { applyLowSignalStructuralGuard } = loadTs("src/services/search-candidates.ts");
const { mergePartitionSearchResults } = loadTs("src/services/search-partitions.ts");

test("the hand-kept three-letter term lists are well-formed and do not overlap", () => {
  for (const [name, list] of [["domain", domain], ["filler", filler]]) {
    for (const term of list) assert.match(term, /^[a-z]{3}$/, `${name} term "${term}" is not three lowercase letters`);
    assert.equal(new Set(list).size, list.length, `the ${name} list repeats a term`);
    assert.deepEqual([...list], [...list].sort(), `the ${name} list is kept in alphabetical order`);
  }
  assert.deepEqual(domain.filter((term) => filler.includes(term)), [], "a term cannot be both kept and dropped");

  // Beside a longer word, a domain term is searched, a filler term is not, and any other three-letter word is left out.
  assert.deepEqual(meaningfulLexicalTokens("rat problem"), ["rat", "problem"]);
  assert.deepEqual(meaningfulLexicalTokens("new problem"), ["problem"]);
  assert.deepEqual(meaningfulLexicalTokens("zzz problem"), ["problem"]);
  // Alone, an unlisted three-letter word is still searched and a filler term still is not.
  assert.deepEqual(meaningfulLexicalTokens("zzz"), ["zzz"]);
  assert.deepEqual(meaningfulLexicalTokens("new"), []);
});

test("a partition's list and the merged list hold the same maximum of caption passages", () => {
  const context = { query: "repair notice", retrievalQuery: "repair notice", vectorQuery: "repair notice", queryType: "keyword", filters: { approvedOnly: true }, snippetMaxLength: 300 };
  const captionRows = Array.from({ length: 30 }, (_, index) => ({
    row: { chunkId: `chunk-${index}`, documentId: `document-${index}`, sectionLabel: "Caption", chunkText: "Tenant petitioner v. landlord respondent" },
    diagnostics: { rerankScore: 1 - index / 100 }
  }));
  assert.equal(applyLowSignalStructuralGuard(captionRows, context, 100).length, MAX_LOW_SIGNAL_STRUCTURAL_RESULTS);

  const result = (index) => ({ documentId: `document-${index}`, score: 1 - index / 100, decisionDate: "2020-01-01", matchedPassage: { sectionLabel: "Caption" } });
  const snapshots = [0, 1, 2].map((partition) => ({ results: Array.from({ length: 10 }, (_, index) => result(partition * 10 + index)) }));
  assert.equal(mergePartitionSearchResults(snapshots).length, MAX_LOW_SIGNAL_STRUCTURAL_RESULTS);
});
