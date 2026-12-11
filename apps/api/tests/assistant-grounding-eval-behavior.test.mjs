// Regression gate for the Assistant's grounding checks.
//
// fixtures/assistant-grounding-cases.json holds labeled claims: `ideal` is what a perfect verifier would
// decide, `expect` is what this verifier decides today. A case where the two differ is a known gap. The
// two gate numbers are the share of faithful claims accepted and the share of wrong claims rejected; a
// change to the verifier must not lower either. When a change fixes a known gap, update `expect` in the
// fixture and raise the floor below in the same commit.
import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { loadTs } from "./helpers/load-ts.mjs";
import { groundingRewrites } from "./helpers/assistant-grounding-generators.mjs";

const { assistantEvidence, parseAssistantClaims } = loadTs("src/services/assistant-evidence.ts");
const cases = JSON.parse(readFileSync(new URL("./fixtures/assistant-grounding-cases.json", import.meta.url), "utf8"));

const FAITHFUL_ACCEPTED_FLOOR = 51; // of 54
const WRONG_REJECTED_FLOOR = 54; // of 55
const KNOWN_GAPS = ["A30", "F07", "F47", "F54"];

function decisionRow(id, text, citation) {
  return {
    documentId: id, title: `Decision ${citation}`, citation, authorName: "Synthetic Author", sourceLink: `https://example.invalid/source/${id}`, score: 1,
    primaryAuthorityPassage: {
      chunkId: `${id}-chunk`, snippet: text, sectionLabel: "Conclusions of Law", sectionHeading: "Conclusions of Law",
      citationAnchor: `${citation}#p1`, paragraphAnchor: "p1", chunkType: "conclusions_of_law", score: 1
    }
  };
}

/** Runs one claim, citing every quotation of every source, and reports the verifier's decision. */
function judge(sources, claim) {
  const rows = sources.map((source, index) => decisionRow(`d${index + 1}`, source.quotes.join(" "), source.citation));
  const evidence = assistantEvidence(rows);
  const cited = sources.flatMap((source, index) => source.quotes.map(quote => ({ sourceId: `S${index + 1}`, quote })));
  try {
    parseAssistantClaims(JSON.stringify({ claims: [{ text: claim, evidence: cited }] }), evidence, rows);
    return { verdict: "accept" };
  } catch (error) {
    assert.ok(error.reason, `unexpected failure for "${claim}": ${error.message}`);
    return { verdict: "reject", reason: error.reason };
  }
}

test("every labeled claim gets its recorded verdict", () => {
  assert.equal(new Set(cases.map(item => item.id)).size, cases.length, "case ids are unique");
  for (const item of cases) {
    const result = judge(item.sources, item.claim);
    assert.equal(result.verdict, item.expect, `${item.id} (${item.note}): "${item.claim}"`);
    if (item.reason) assert.equal(result.reason, item.reason, `${item.id} (${item.note}) is rejected for its recorded reason`);
  }
});

test("the gate numbers hold: faithful claims accepted and wrong claims rejected", () => {
  const faithful = cases.filter(item => item.ideal === "accept");
  const wrong = cases.filter(item => item.ideal === "reject");
  const faithfulAccepted = faithful.filter(item => judge(item.sources, item.claim).verdict === "accept").length;
  const wrongRejected = wrong.filter(item => judge(item.sources, item.claim).verdict === "reject").length;
  assert.ok(faithfulAccepted >= FAITHFUL_ACCEPTED_FLOOR, `faithful claims accepted: ${faithfulAccepted}/${faithful.length}, floor ${FAITHFUL_ACCEPTED_FLOOR}`);
  assert.ok(wrongRejected >= WRONG_REJECTED_FLOOR, `wrong claims rejected: ${wrongRejected}/${wrong.length}, floor ${WRONG_REJECTED_FLOOR}`);
  // The fixture records each known gap, so a fixed one cannot go unnoticed and a new one cannot slip in.
  assert.deepEqual(cases.filter(item => item.ideal !== item.expect).map(item => item.id).sort(), KNOWN_GAPS);
});

test("a quoted sentence restated word for word is always accepted, with or without its citation lead", () => {
  const seen = new Set();
  for (const item of cases) {
    for (const source of item.sources) {
      for (const quote of source.quotes) {
        if (seen.has(`${source.citation} ${quote}`)) continue;
        seen.add(`${source.citation} ${quote}`);
        const single = [{ citation: source.citation, quotes: [quote] }];
        for (const rewrite of groundingRewrites(quote, source.citation).filter(candidate => candidate.family === "verbatim" || candidate.family === "cited")) {
          assert.deepEqual(judge(single, rewrite.claim), { verdict: "accept" }, `${rewrite.family}: "${rewrite.claim}"`);
        }
      }
    }
  }
  assert.ok(seen.size >= 50, "the fixture supplies enough distinct source sentences");
});

test("mechanical rewrites of the fixture sentences are judged like the corpus run judges them", () => {
  // The same generators drive the optional corpus-scale run (assistant-grounding-corpus-behavior.test.mjs).
  const outcome = { faithful: { total: 0, accepted: 0 }, wrong: { total: 0, rejected: 0 } };
  const missed = [];
  const seen = new Set();
  for (const item of cases) {
    for (const source of item.sources) {
      for (const quote of source.quotes) {
        if (seen.has(quote)) continue;
        seen.add(quote);
        for (const rewrite of groundingRewrites(quote, source.citation)) {
          const { verdict } = judge([{ citation: source.citation, quotes: [quote] }], rewrite.claim);
          if (rewrite.faithful) {
            outcome.faithful.total += 1;
            if (verdict === "accept") outcome.faithful.accepted += 1;
            else missed.push(`${rewrite.family}: ${rewrite.claim}`);
          } else {
            outcome.wrong.total += 1;
            if (verdict === "reject") outcome.wrong.rejected += 1;
            else missed.push(`${rewrite.family}: ${rewrite.claim}`);
          }
        }
      }
    }
  }
  assert.ok(outcome.faithful.total >= 100 && outcome.wrong.total >= 60, `enough rewrites were generated: ${JSON.stringify(outcome)}`);
  assert.deepEqual(missed, []);
});
