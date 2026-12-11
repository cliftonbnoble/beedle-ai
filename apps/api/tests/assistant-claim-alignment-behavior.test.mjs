// The word-by-word comparison of a claim sentence with the source sentences it cites.
import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { loadTs } from "./helpers/load-ts.mjs";

const { createClaimAligner, stripClaimLead } = loadTs("src/services/assistant-claim-alignment.ts");
const { completeAssistantSentences } = loadTs("src/services/assistant-evidence.ts");
const cases = JSON.parse(readFileSync(new URL("./fixtures/assistant-grounding-cases.json", import.meta.url), "utf8"));

/** Classifies one claim sentence against the sentences of a single decision. */
const verdict = (claim, quotes, citation = "T990121") => createClaimAligner(quotes.map(text => ({ text, citations: [citation] }))).align(claim);
const anchored = { kind: "anchored" };
const free = { kind: "free" };
const violation = reason => ({ kind: "violation", reason });

const LIABLE = "The landlord respondent is liable to the tenant petitioner in the sum of $2,418.60 for rent overpayments from October 1, 2021, to March 31, 2023.";
const REDUCED = "The tenant’s monthly base rent of $3,150.40 is reduced by $275.00 to $2,875.40 for the loss of storage as described above in Conclusions of Law paragraph no. 17.";
const BREAKDOWN = "The tenant’s monthly rent is reduced by $90.00 per month ($45.00 for loss of on-site storage + $45.00 for loss of access to the rear yard) until these services are restored to the tenants.";

test("a sentence copied from its source is anchored, whatever the source holds", () => {
  const sentences = new Set(cases.flatMap(item => item.sources.flatMap(source => source.quotes)));
  assert.ok(sentences.size >= 50);
  for (const sentence of sentences) {
    // A quotation may hold more than one sentence; the verifier hands them over one at a time.
    for (const part of completeAssistantSentences(sentence)) assert.deepEqual(verdict(part.text, [part.text]), anchored, part.text);
  }
  // Three amounts in one sentence, and the same sentence under its citation lead.
  assert.deepEqual(verdict(REDUCED, [REDUCED]), anchored);
  assert.deepEqual(verdict(`In T990121, ${REDUCED.charAt(0).toLowerCase()}${REDUCED.slice(1)}`, [REDUCED]), anchored);
});

test("edits that keep the meaning stay anchored", () => {
  for (const [claim, quote] of [
    ["In T990121, the landlord was found liable to the tenant in the sum of $2,418.60 for rent overpayments from October 1, 2021, to March 31, 2023.", LIABLE],
    ["In T990121, the landlord owes the tenant $2,418.60 for rent overpayments.", LIABLE],
    ["In T990121, the tenant’s monthly rent is reduced by $90.00 per month until these services are restored to the tenants.", BREAKDOWN],
    ["In T990121, the tenant’s monthly base rent of $3,150.40 is reduced by $275.00 to $2,875.40 for the loss of storage.", REDUCED],
    ["In T990121, the tenant’s monthly base rent is reduced to $2,875.40 for the loss of storage.", REDUCED],
    ["In T990121, the tenant’s petition was granted in part and denied in part.", "The tenant’s petition is granted in part and denied in part."],
    ["In T990121, the tenant testified that the heater was broken for three months.", "The tenant testified that the heater was broken for three months."],
    ["In T990121, the tenant vacated the unit on June 30, 2019.", "Based on the evidence, the Administrative Law Judge finds that the tenant vacated the unit on June 30, 2019."],
    ["In T990121, the landlord must refund the overpayment to the tenant.", "The landlord shall refund the overpayment to the tenant."]
  ]) assert.deepEqual(verdict(claim, [quote]), anchored, claim);
});

test("an edit that changes the meaning is a violation with the reason the Assistant reports", () => {
  for (const [reason, claim, quote] of [
    ["possible_contradiction", "In T990121, the tenant is liable to the landlord in the sum of $2,418.60 for rent overpayments from October 1, 2021, to March 31, 2023.", LIABLE],
    ["possible_contradiction", "In T990121, the landlord respondent is not liable to the tenant petitioner in the sum of $2,418.60 for rent overpayments.", LIABLE],
    ["possible_contradiction", "In T990121, the landlord’s appeal was untimely filed.", "The landlord’s appeal was timely filed."],
    ["possible_contradiction", "In T990121, the landlord informed the tenant of this.", "The tenant informed the landlord of this."],
    ["possible_contradiction", "In T990121, the landlord may refund the overpayment to the tenant.", "The landlord shall refund the overpayment to the tenant."],
    ["possible_contradiction", "In T990121, the landlord’s petition was dismissed with prejudice.", "The landlord’s petition is dismissed without prejudice."],
    ["unmatched_number_or_provision", "In T990121, the tenant’s monthly base rent of $2,875.40 is reduced by $275.00 to $3,150.40 for the loss of storage.", REDUCED],
    ["unmatched_number_or_provision", "In T990121, the tenant’s monthly base rent of $3,150.40 is reduced to $275.00 for the loss of storage.", REDUCED],
    ["unmatched_number_or_provision", "In T990121, the rent is $200.00 per month until the heat is restored.", "The rent is reduced by $200.00 per month until the heat is restored."],
    ["unmatched_number_or_provision", "In T990121, the landlord shall refund $1,250.00 to the tenant within fifteen days.", "The landlord shall refund $1,250.00 to the tenant within thirty days."],
    ["qualifier_not_preserved", "In T990121, the heater was broken for three months.", "The tenant testified that the heater was broken for three months."],
    ["qualifier_not_preserved", "In T990121, the landlord does not refund these amounts within fifteen days.", "If the landlord does not refund these amounts within fifteen days, the tenant may offset the amounts against future rent payments."],
    ["qualifier_not_preserved", "In T990121, the petition is granted.", "The petition is granted except as to the claim for mold."],
    ["qualifier_not_preserved", "In T990121, the landlord is not liable for rent reductions.", "The landlord is not liable for rent reductions before March 2015."]
  ]) assert.deepEqual(verdict(claim, [quote]), violation(reason), claim);
});

test("a real paraphrase is left to the caller's other checks", () => {
  for (const [claim, quote] of [
    ["In T990121, the ALJ valued the decreased housing service at $56.00 per month, for a total of $854.00.",
      "Therefore, the landlord is liable to the tenant for the sum of $854.00 for rent reductions corresponding with this decreased housing service from March 14, 2015 to June 22, 2016 ($56.00 x 15.25 mos. = $854.00)."],
    ["In T990121, the landlord must refund the tenant $1,250.00.", "The landlord shall refund $1,250.00 to the tenant within thirty days."],
    ["In T990121, it was denied.", "The tenant’s petition is denied because the heater was repaired promptly."],
    ["In T990121, the rent is $1,650.00 effective June 1.", "The rent is increased from $1,500.00 to $1,650.00 effective June 1."]
  ]) assert.deepEqual(verdict(claim, [quote]), free, claim);
  // A dropped testimony frame is not a violation when another cited sentence states the same thing as a finding.
  assert.deepEqual(verdict("In T990121, the heater was broken for three months.",
    ["The tenant testified that the heater was broken for three months.", "The heater was broken for three months."]), anchored);
});

test("only a cited decision's own number is set aside as a lead", () => {
  const quote = "The landlord shall refund $1,250.00 to the tenant within thirty days.";
  assert.deepEqual(verdict(`In T990121, ${quote.charAt(0).toLowerCase()}${quote.slice(1)}`, [quote]), anchored);
  // Another case number is compared like any other word, so it cannot ride along with a copied sentence.
  assert.deepEqual(verdict(`In T990999, ${quote.charAt(0).toLowerCase()}${quote.slice(1)}`, [quote]), free);
  assert.equal(stripClaimLead("In T990121, the petition was granted."), "the petition was granted.");
  assert.equal(stripClaimLead("If the landlord refunds the amount, the petition is moot."), "If the landlord refunds the amount, the petition is moot.");
});

test("a sentence is read against the decision it names", () => {
  const refund = "The landlord shall refund $1,250.00 to the tenant within thirty days.";
  const denied = "The tenant’s petition is denied because the heater was repaired promptly.";
  const aligner = createClaimAligner([{ text: refund, citations: ["T990201"] }, { text: denied, citations: ["T990202"] }]);
  assert.deepEqual(aligner.align("In T990201, the landlord shall refund $1,250.00 to the tenant within thirty days."), anchored);
  assert.deepEqual(aligner.align("In T990202, the tenant’s petition is denied because the heater was repaired promptly."), anchored);
  // The other decision's order, copied or reworded, is credited to the wrong case.
  assert.deepEqual(aligner.align("In T990202, the landlord shall refund $1,250.00 to the tenant within thirty days."), violation("claim_not_related_to_quotes"));
  assert.deepEqual(aligner.align("In T990202, the landlord must refund the tenant $1,250.00."), violation("claim_not_related_to_quotes"));
  // Without a lead the sentence may follow either decision.
  assert.deepEqual(aligner.align("The landlord shall refund $1,250.00 to the tenant within thirty days."), anchored);
  // A sentence that names both decisions is cut where the second one is named.
  assert.deepEqual(aligner.split("In T990201, the landlord shall refund $1,250.00 to the tenant within thirty days, while in T990202 the tenant’s petition is denied."),
    ["In T990201, the landlord shall refund $1,250.00 to the tenant within thirty days.", "In T990202, the tenant’s petition is denied."]);
  assert.deepEqual(aligner.split("In T990201, the landlord shall refund $1,250.00, and in June the tenant moved out."),
    ["In T990201, the landlord shall refund $1,250.00, and in June the tenant moved out."]);
  assert.deepEqual(aligner.split("The petition was granted."), ["The petition was granted."]);
});

test("degenerate input is left to the caller rather than judged", () => {
  assert.deepEqual(verdict("Granted.", ["The petition is granted."]), free);
  assert.deepEqual(verdict("In T990121, the petition was granted.", []), free);
  assert.deepEqual(createClaimAligner([{ text: "", citations: [""] }]).align("The petition was granted in full."), free);
  const long = `${Array.from({ length: 400 }, (_, index) => `word${index}`).join(" ")}.`;
  assert.deepEqual(verdict(long, [long]), free);
});
