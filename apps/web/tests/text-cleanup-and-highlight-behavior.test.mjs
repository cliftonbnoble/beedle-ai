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

test("display cleanup leaves possessives, abbreviations, designators and two-word phrases as the decision wrote them", async () => {
  const { repairDisplayText } = await loadTsModule("src/app/search/text-cleanup.ts");
  // Each of these was glued together before ("landlord’sposition", "PG&Ebill", "Exhibit Bshows", "xapproximately").
  for (const text of [
    "The landlord’s position was that the tenant’s repair request came late.",
    "The landlord's petition and the tenant's base rent are addressed below.",
    "The building’s entryway and the director’s hearing notes were reviewed.",
    "There’s a crack in the wall and it’s a safety issue.",
    "The PG&E bill and the O&M increase are deferred under Proposition H until further notice.",
    "Exhibit B shows the lease, unit C suffered water damage and Schedule C filed with the return was admitted.",
    "The reduction is $600.00 ($50.00 x approximately 12 months).",
    "The decision states that “[n]o apparent leak was found.”",
    "C R Reichel and E A Electric performed the work.",
    "Exhibits A B C D E were admitted.",
    // A dropped letter is not a split word, and guessing would glue two words together.
    "I f the landlord shall b notified, the costs are relevant t o the claim."
  ]) {
    assert.equal(repairDisplayText(text), text);
    assert.equal(repairDisplayText(text, "landlord tenant repair position bill increase shows approximately"), text);
  }

  // A search term never rewrites two real words into one.
  for (const [text, query] of [
    ["The landlord may pass through 100% of the cost.", "capital improvement passthrough"],
    ["As stated in Form II of the petition.", "inform"],
    ["It depends on where in his unit he stood.", "wherein"],
    ["The tenant’s hall closet leaked.", "shall"],
    ["There was a gain of $500.00 and a rise in rent.", "again arise"],
    ["Any one of the tenants may appeal.", "anyone"]
  ]) assert.equal(repairDisplayText(text, query), text);

  // A word that really was extracted in pieces is still rejoined.
  assert.equal(repairDisplayText("The odor was a substantia l decrease in housing services.", "substantial decrease"), "The odor was a substantial decrease in housing services.");
  assert.equal(repairDisplayText("The t e n a n t moved out."), "The tenant moved out.");
  assert.equal(repairDisplayText("It was t h e only unit."), "It was the only unit.");
  assert.equal(repairDisplayText("D E C I S I O N and O R D E R"), "DECISION and ORDER");
  assert.equal(repairDisplayText("T enant testified about the m o ld.", "tenant mold"), "Tenant testified about the mold.");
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
