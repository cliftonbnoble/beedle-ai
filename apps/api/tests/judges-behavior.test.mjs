import test from "node:test";
import assert from "node:assert/strict";
import { loadTs } from "./helpers/load-ts.mjs";

const {
  canonicalizeJudgeName,
  extractCanonicalJudgeNamesFromText,
  queryReferencesJudge
} = loadTs("src/services/judges.ts");

test("C2: ordinary words containing short judge surnames do not match judges", () => {
  for (const query of [
    "statute of limitations",
    "time limit for appeal",
    "preliminary injunction",
    "climate control",
    "eliminated housing service",
    "tenant name on lease",
    "named respondent",
    "unanimous board ruling",
    "dynamic rent calculation"
  ]) {
    assert.deepEqual(queryReferencesJudge(query), [], `Unexpected judge match for "${query}"`);
    assert.deepEqual(extractCanonicalJudgeNamesFromText(query), [], `Unexpected text match for "${query}"`);
  }

  assert.equal(canonicalizeJudgeName("Limited Partnership"), "Limited Partnership");
  assert.equal(canonicalizeJudgeName("a"), "a");
});

test("C2: explicit whole-word judge references still resolve canonically", () => {
  assert.deepEqual(queryReferencesJudge("Judge Lim rent reduction"), ["Deborah K. Lim"]);
  assert.deepEqual(queryReferencesJudge("Deborah Lim"), ["Deborah K. Lim"]);
  assert.deepEqual(queryReferencesJudge("Harrison Nam eviction"), ["Harrison Nam"]);
  assert.deepEqual(queryReferencesJudge("decisions by Judge Nam"), ["Harrison Nam"]);
  assert.deepEqual(queryReferencesJudge("Rene Juarez"), ["René Juárez"]);
  assert.deepEqual(queryReferencesJudge("René Juárez"), ["René Juárez"]);
  assert.equal(canonicalizeJudgeName("Judge Deborah K. Lim"), "Deborah K. Lim");
  assert.equal(canonicalizeJudgeName("ALJ Harrison Nam"), "Harrison Nam");
  assert.equal(canonicalizeJudgeName("Erin Katayama"), "Erin E. Katayama");
});
