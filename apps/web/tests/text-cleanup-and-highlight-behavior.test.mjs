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

test("Codex P2 #10 & Claude B3: highlighter does not mark habitable for uninhabitable or generic 3-letter filler", async () => {
  const conceptsSrc = await fs.readFile(path.resolve(process.cwd(), "../../packages/shared/src/search-concepts.ts"), "utf8");
  const { outputText } = ts.transpileModule(conceptsSrc, {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 }
  });
  const mod = { exports: {} };
  new Function("exports", "module", outputText)(mod.exports, mod);
  const { searchIrregularTokenVariants, SHORT_SEARCH_DOMAIN_TOKENS, SHORT_SEARCH_FILLER_TOKENS } = mod.exports;

  assert.ok(!searchIrregularTokenVariants.uninhabitable.includes("habitable"));
  assert.ok(!searchIrregularTokenVariants.habitable.includes("uninhabitable"));
  assert.ok(searchIrregularTokenVariants.uninhabitable.includes("habitability"));

  // Codex re-review P2 #3: shared filler denylist and domain allowlist exclude filler-only queries
  for (const filler of ["you", "get", "new", "any", "all", "due"]) {
    assert.ok(SHORT_SEARCH_FILLER_TOKENS.includes(filler), `shared filler list must contain "${filler}"`);
    assert.ok(!SHORT_SEARCH_DOMAIN_TOKENS.includes(filler), `shared domain list must not contain "${filler}"`);
  }

  const highlightSrc = await fs.readFile(path.resolve(process.cwd(), "src/app/search/highlighting.tsx"), "utf8");
  assert.match(highlightSrc, /SHORT_SEARCH_DOMAIN_TOKENS/);
  assert.match(highlightSrc, /SHORT_SEARCH_FILLER_TOKENS/);
  assert.match(highlightSrc, /!SHORT_HIGHLIGHT_FILLER_TOKENS\.has\(term\.toLowerCase\(\)\)/);
});
