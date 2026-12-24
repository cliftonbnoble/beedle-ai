import test from "node:test";
import assert from "node:assert/strict";
import { loadTs } from "./helpers/load-ts.mjs";

const { buildSentencePlan, sentenceSeeds } = loadTs("src/services/search-sentence.ts");
const { judicialPassage } = loadTs("src/services/search-judicial-evidence.ts");
const { sentencePreview, evidenceParagraphAnchor } = loadTs("src/services/search-snippets.ts");

function review(query, lead, ruling, options = {}) {
  const context = { query, sentence: buildSentencePlan(sentenceSeeds(query)), snippetMaxLength: 1200,
    requiredPhrases: options.quoted ? [/exact/] : undefined };
  const original = { documentId: "case", fileType: "decision_docx", documentRevision: 3, retrievalRevision: 2,
    chunkId: "facts", sectionLabel: "Findings of Fact", chunkText: lead };
  const other = { ...original, chunkId: "outcome", sectionLabel: "Conclusions of Law", chunkText: ruling,
    paragraphAnchor: "law-p7", paragraphAnchorEnd: "law-p8", ...options.change };
  const selected = judicialPassage(context, original, [{ row: original }, { row: other }]);
  const row = selected?.row ?? original;
  return { notice: selected?.notice, id: row.chunkId,
    short: sentencePreview(context, row, selected?.span)?.short,
    paragraph: selected?.span && evidenceParagraphAnchor(row, selected.span) };
}

const query = "tenant awarded moving expense reimbursement";
const request = "The tenant requests moving expense reimbursement.";
const denial = "The tenant’s request for moving expense reimbursement is denied.";

test("an unsuccessful demand remains discoverable with the deciding paragraph visible", () => {
  const selected = review(query, request, "The record includes receipts. ".repeat(28) + "\n\n" + denial);
  assert.equal(selected.id, "outcome");
  assert.equal(selected.notice, "contrary");
  assert.match(selected.short, /expense reimbursement is denied/);
  assert.equal(selected.paragraph, "law-p8");
  const supported = review("tenant denied moving expense reimbursement", request, denial);
  assert.equal(supported.id, "outcome");
  assert.equal(supported.notice, undefined);
});

test("a split order shows both clauses together, including the adverse part", () => {
  const order = "The petition is granted as to the storage locker and denied as to the bicycle rack.";
  const result = review("storage locker denied while bicycle rack granted",
    "The tenant testified that the bicycle rack and storage locker were removed.",
    "The parties exchanged correspondence. ".repeat(16) + order + " Further details follow.".repeat(22),
    { change: { sectionLabel: "ORDER" } });
  assert.equal(result.notice, "mixed");
  assert.ok(result.short.includes(order));
});

test("a different applicant is visible and a mere request cannot establish a grant", () => {
  const other = review("landlord granted relocation assistance", "The landlord requests relocation assistance.",
    "The tenant’s application for relocation assistance is granted.");
  assert.equal(other.notice, "party");
  assert.match(other.short, /tenant’s application/);
  assert.equal(review(query, request, "No evidence of payment was provided.").notice, "request");
});

test("reported statements, hypothetical rulings and vacated orders cannot displace the lead", () => {
  for (const sentence of [
    "The witness testified that moving expense reimbursement was granted.",
    "If moving expense reimbursement is denied, a refund may be available.",
    "Moving expense reimbursement is granted if the tenant applies in time.",
    "The moving expense reimbursement was granted but later vacated on appeal.",
    "The tenant contends that moving expense reimbursement was granted.",
    "Moving expense reimbursement may be granted in some circumstances. Such is not the case here.",
    "The tenant seeks moving expense reimbursement. The storage charge is denied.",
    "Moving expense reimbursement is granted in part and denied in part."
  ]) assert.equal(review(query, request, sentence).id, "facts", sentence);
  assert.equal(review(query, request, denial, { change: { sectionLabel: "Testimony" } }).notice, "request");
  assert.equal(review(query, "A witness testified about moving expenses.", "").notice, "reported");
});

test("different locations, unrelated rulings, stale text and other decisions stay separate", () => {
  const q = "awarded compensation for kitchen wall damage";
  const lead = "The tenant requests compensation for kitchen wall damage.";
  assert.equal(review(q, lead, "Compensation for garage wall damage is denied.").id, "facts");
  for (const change of [{ documentId: "other" }, { documentRevision: 2 }, { retrievalRevision: 1 }]) {
    assert.equal(review(query, request, denial, { change }).id, "facts");
  }
});

test("quoted search, testimony questions, factual denials and appeal questions retain the original passage", () => {
  for (const q of ["tenant testified moving expense reimbursement was granted", "tenant denied access to moving truck",
    "moving expense reimbursement granted on appeal", "unlawful detainer after moving expenses"]) {
    assert.equal(review(q, request, denial).notice, undefined);
    assert.equal(review(q, request, denial).id, "facts");
  }
  assert.equal(review(query, request, denial, { quoted: true }).id, "facts");
});

test("a failure of proof is visible without relabeling a failed defense as a denial", () => {
  const row = review(query, request,
    "The judge finds that the landlord failed to prove the moving expense defense.");
  assert.equal(row.notice, "proof");
  assert.match(row.short, /landlord failed to prove/);
});

test("other periods and other remedies do not establish the requested outcome", () => {
  const earlier = review("moving expense reimbursement awarded in 2024", request,
    "The request for moving expense reimbursement in 2017 was denied.");
  assert.equal(earlier.id, "facts");
  const unrelated = review("tenant awarded repair delay compensation",
    "The tenant requested repair delay compensation.", "The repair delay costs were not certified.");
  assert.equal(unrelated.id, "facts");
  assert.equal(review("kitchen power outage reimbursement granted", "The tenant seeks relief for an outage.",
    "The judge finds that the tenant failed to prove an elevator outage.").id, "facts");
});

test("access to a service can be denied without an adverse ruling on the petition", () => {
  assert.equal(review("owner denied tenant hallway access", "The tenant said the owner denied access.",
    "The petition for hallway repairs was granted.").id, "facts");
});

test("a ruling on another payment or month cannot displace the remembered amount", () => {
  const q = "relocation allowance of 500 granted in October 2022";
  const lead = "The tenant requested a relocation allowance of $500 in October 2022.";
  const ruling = "The relocation allowance of $500.00 is denied for October 2022.";
  assert.equal(review(q, lead, ruling).notice, "contrary");
  for (const other of [ruling.replace("500", "1,500"), ruling.replace("October", "August"),
    ruling.replace("500.00", "500.75"), ruling.replace("500.00", "5000")]) {
    assert.equal(review(q, lead, other).id, "facts");
  }
});

test("a ruling on just one side of a split request cannot replace a two-part account", () => {
  const lead = "The tenant asked for the storage fee and bicycle rental.";
  const result = review("storage fee granted and bicycle rental denied", lead, "The storage fee is denied.");
  assert.equal(result.id, "facts");
  assert.equal(result.notice, "unconfirmed");
});

function reviewLead(query, text, label = "Conclusions of Law") {
  const context = { query, sentence: buildSentencePlan(sentenceSeeds(query)), snippetMaxLength: 1200 };
  const row = { documentId: "decision", fileType: "decision_docx", documentRevision: 1,
    retrievalRevision: 1, chunkId: "lead", sectionLabel: label, chunkText: text };
  const result = judicialPassage(context, row, [{ row }]);
  if (result) assert.equal(result.row, row);
  return { notice: result?.notice, short: sentencePreview(context, row, result?.span)?.short };
}

test("liability follows the parties named in the finding, including plurals", () => {
  const text = "Therefore, the owners are liable to each tenant for the storage deposits.";
  const result = reviewLead("renters liable to landlord for storage deposits", text);
  assert.equal(result.notice, "direction");
  assert.match(result.short, /owners are liable to each tenant/);
  assert.equal(reviewLead("owner liable to tenants for storage deposits", text).notice, undefined);
  assert.equal(reviewLead("tenant liable to owner for repairs",
    "The renter is liable to the owner for repairs.").notice, undefined);
});

test("unclear evidence cannot establish who owes whom", () => {
  const q = "tenant liable to owner for parking costs";
  for (const text of [
    "The tenant testified that the owner is liable to the tenant for parking costs.",
    "If the landlord is liable to the tenant for parking costs, the fee might be waived.",
    "The owner is liable to the tenant for painting.",
    "The landlord is liable to a tenant's contractor for parking costs.",
    "The owner is liable to the tenant for parking costs. The tenant is liable to the owner for damages."
  ]) assert.equal(reviewLead(q, text).notice, undefined, text);
  assert.equal(reviewLead(q, "Owner is liable to the tenant for parking costs.", "Testimony").notice, undefined);
});

test("a void increase is distinct from a lawful base rent", () => {
  const text = "The increase of $540.00 effective April 3, 2021 is null and void. The lawful base rent remains unchanged.";
  const q = "April 2021 increase of 540 was valid";
  const result = reviewLead(q, text);
  assert.equal(result.notice, "contrary");
  assert.match(result.short, /is null and void/);
  assert.equal(reviewLead(q, text.replace("April", "August")).notice, undefined);
  assert.equal(reviewLead(q, text.replace("540", "1,540")).notice, undefined);
  assert.equal(reviewLead("increase and lawful base rent", text).notice, undefined);
  assert.equal(reviewLead("valid notice of increase", text).notice, undefined);
  assert.equal(reviewLead("storage fee was valid", "The storage fee is unlawful.").notice, "contrary");
  assert.equal(reviewLead("storage fee was valid", "The notice of the fee is invalid.").notice, undefined);
});

test("separate dates distinguish multiple rulings without assuming which was requested", () => {
  const text = "The fee for February 2019 is invalid. The fee for March 2020 is invalid.";
  assert.equal(reviewLead("fee for March 2020 valid", text).notice, "contrary");
  assert.equal(reviewLead("monthly service fee valid", text).notice, undefined);
  assert.equal(reviewLead("fee for March 2019 valid", text).notice, undefined);
  assert.equal(reviewLead("fee for March 2020 valid", "Whether the fee for March 2020 is invalid remains unclear.").notice, undefined);
});

test("an unrelated fee cannot supply a contradictory ruling", () => {
  const q = "parking fee was valid";
  assert.equal(reviewLead(q, "The storage fee was invalid.").notice, undefined);
  assert.equal(reviewLead(q, "The parking fee was invalid.").notice, "contrary");
  assert.equal(reviewLead(q, "A witness claimed that the parking fee was invalid.").notice, undefined);
});

test("a formal finding can establish liability without turning an allegation into a finding", () => {
  const reverse = "tenant liable to owner for excess storage payments";
  const forward = "owner liable to tenant for excess storage payments";
  for (const text of [
    "The owners are therefore liable to the tenants for excess storage payments.",
    "4. The evidence establishes that the owner is liable to each tenant for excess storage payments.",
    "The evidence established that the owners were liable to the tenant for excess storage payments.",
    "The judge finds that the landlord is accordingly liable to the tenant for excess storage payments."
  ]) {
    const result = reviewLead(reverse, text);
    assert.equal(result.notice, "direction", text);
    assert.match(result.short, /liable to/);
    assert.equal(reviewLead(forward, text).notice, undefined);
    assert.equal(reviewLead(reverse, text, "Testimony").notice, undefined);
  }
  for (const lead of ["The tenant alleged that", "No evidence established that", "A witness insists that",
    "The tenant's evidence established that", "It is unlikely that", "If the evidence establishes that",
    "The board rejected the argument that the evidence established that"]) {
    const text = lead + " the owner is therefore liable to the tenant for excess storage payments.";
    assert.equal(reviewLead(reverse, text).notice, undefined, text);
  }
});

test("the same numbers in a different rent change do not establish invalidity", () => {
  const q = "April 2021 rent increase from 1250 to 1680 was valid";
  const ruling = "The April 2, 2021 rent increase from $1,250.00 to $1,680.00 is invalid.";
  assert.equal(reviewLead(q, ruling).notice, "contrary");
  for (const other of ["$1,680 to $1,250", "$1,250 to $1,680.50", "$11,250 to $1,680", "$1,250 plus $1,680"]) {
    assert.equal(reviewLead(q, ruling.replace("$1,250.00 to $1,680.00", other)).notice, undefined, other);
  }
  assert.equal(reviewLead(q, ruling.replace("April", "July")).notice, undefined);
});

test("a percentage may qualify the same increase without restating rent", () => {
  const q = "May 2006 rent increase from 740 to 775";
  const text = "The 4.73% increase from $740.00 to $775.00 on May 1, 2006 is therefore null and void.";
  assert.equal(reviewLead(q + " was valid", text).notice, "contrary");
  const request = review(q + " null and void", "The rent increase was disputed.", text);
  assert.equal(request.id, "outcome");
  assert.equal(request.notice, undefined);
  assert.equal(reviewLead(q + " was valid", text.replace("increase", "parking fee increase")).notice, undefined);
  assert.equal(reviewLead("tenant liable to owner for reduced elevator service",
    "It is therefore determined that the landlord is liable to the tenant for reduced elevator service.").notice, "direction");
});
