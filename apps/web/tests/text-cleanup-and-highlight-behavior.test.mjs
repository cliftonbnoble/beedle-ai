import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import path from "node:path";
import ts from "typescript";

async function loadTsModule(relPath) {
  const fullPath = path.resolve(process.cwd(), relPath);
  const src = await fs.readFile(fullPath, "utf8");
  const { outputText } = ts.transpileModule(src, {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 }
  });
  const mod = { exports: {} };
  const fn = new Function("exports", "module", outputText);
  fn(mod.exports, mod);
  return mod.exports;
}

test("H10: repairDisplayText never concatenates normal prose while repairing OCR splits", async () => {
  const { repairDisplayText } = await loadTsModule("src/app/search/text-cleanup.ts");

  assert.equal(repairDisplayText("The landlord installed a new roof.", "roof"), "The landlord installed a new roof.");
  assert.equal(repairDisplayText("Tenant reported a leak in the ceiling.", "leak"), "Tenant reported a leak in the ceiling.");
  assert.equal(repairDisplayText("I did not go to the hearing.", "hearing"), "I did not go to the hearing.");
  assert.equal(repairDisplayText("Exhibit B was not seen by the tenant.", "tenant"), "Exhibit B was not seen by the tenant.");
  assert.equal(repairDisplayText("Tenant testified he at least called twice.", "heat"), "Tenant testified he at least called twice.");

  // Genuine OCR letter-splitting still repairs cleanly
  assert.equal(repairDisplayText("Visible m o l d was documented.", "mold"), "Visible mold was documented.");
  assert.equal(repairDisplayText("P etitioner filed on May 1.", "petitioner"), "Petitioner filed on May 1.");
});
