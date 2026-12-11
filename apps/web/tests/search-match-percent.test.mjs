// The match percentage on a search result: a whole percentage of the best decision in the same search.
import test from "node:test";
import assert from "node:assert/strict";
import { loadTs } from "./support/load-ts.mjs";

const { matchPercent, bestDecisionScore } = loadTs("src/app/search/match-percent.ts");

test("the best decision is 100%, ties are 100%, and the rest are rounded shares of the best", () => {
  assert.equal(matchPercent(0.8, 0.8), 100);
  assert.equal(matchPercent(0.736, 0.8), 92);
  assert.equal(matchPercent(0.7964, 0.8), 100);
  assert.equal(matchPercent(0.3, 0.9), 33);
});

test("a tiny positive score still shows 1%, and nothing is ever above 100%", () => {
  assert.equal(matchPercent(0.0001, 10), 1);
  assert.equal(matchPercent(2, 1), 100);
});

test("no number when there is nothing meaningful to compare", () => {
  for (const [score, best] of [[0, 1], [-0.2, 1], [0.5, 0], [0.5, -1], [Number.NaN, 1], [0.5, Number.POSITIVE_INFINITY]]) {
    assert.equal(matchPercent(score, best), null, `${score} of ${best}`);
  }
});

test("the best score is the highest decision score loaded, ignoring missing or invalid ones", () => {
  assert.equal(bestDecisionScore([]), 0);
  assert.equal(bestDecisionScore([{ top: { score: 0.4 } }, { top: { score: 0.9 } }, { top: { score: Number.NaN } }, { top: { score: 0.7 } }]), 0.9);
  assert.equal(bestDecisionScore([{ top: { score: -1 } }]), 0);
});
