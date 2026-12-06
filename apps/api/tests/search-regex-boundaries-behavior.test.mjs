import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { loadTs } from "./helpers/load-ts.mjs";

const { inferIssueTerms, textContainsIssueSignal } = loadTs("src/services/search-query-analysis.ts");
const servicesDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../src/services");

test("H4: no search service regex places a trailing word boundary inside a non-capturing alternation group", () => {
  const files = fs.readdirSync(servicesDir).filter((name) => name.startsWith("search-") && name.endsWith(".ts"));
  const misplaced = [];
  for (const file of files) {
    const src = fs.readFileSync(path.join(servicesDir, file), "utf8");
    const lines = src.split("\n");
    for (let i = 0; i < lines.length; i += 1) {
      if (/\\b\(\?:[^)]*\\b\)/.test(lines[i])) {
        misplaced.push(`${file}:${i + 1}: ${lines[i].trim()}`);
      }
    }
  }
  assert.deepEqual(misplaced, [], `Found misplaced trailing \\b inside (?:...) groups:\n${misplaced.join("\n")}`);
});

test("H4: infestation, mold, and condition matchers respect word boundaries", () => {
  assert.equal(textContainsIssueSignal("The interest rate was rather low and the rationale was clear.", "infestation"), false);
  assert.equal(textContainsIssueSignal("Tenant reported a rat in the kitchen.", "infestation"), true);
  assert.deepEqual(inferIssueTerms("crown molding"), []);
  assert.deepEqual(inferIssueTerms("conditional approval"), []);
  assert.ok(inferIssueTerms("black mold in window").includes("mold"));
});
