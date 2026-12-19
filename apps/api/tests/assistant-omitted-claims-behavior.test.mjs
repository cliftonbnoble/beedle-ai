// Quotations offered to the model are whole sentences, and claims the evidence checks leave out are counted by reason.
// Every case number and amount below is invented.
import assert from "node:assert/strict";
import test from "node:test";
import { loadTs } from "./helpers/load-ts.mjs";

const { assistantEvidence, assistantQuoteChoices, startsMidSentence, validateAssistantQuoteClaims, assistantOmittedClaims } =
  loadTs("src/services/assistant-evidence.ts");
const { assistantChatResponseSchema, assistantOmittedClaimsNote } = loadTs("../../packages/shared/src/index.ts");

function decision(id, text, citation = `T19000${id}`) {
  return {
    documentId: id, title: `Decision ${citation}`, citation, authorName: "Erin E. Katayama", sourceLink: `https://example.invalid/source/${id}`, score: 1,
    primaryAuthorityPassage: { chunkId: `${id}-chunk`, snippet: text, sectionLabel: "Conclusions of Law", sectionHeading: "Conclusions of Law",
      citationAnchor: `${citation}#p1`, paragraphAnchor: "p1", chunkType: "conclusions_of_law", score: 1 }
  };
}

test("an excerpt that starts inside a sentence does not offer that tail as a quotation", () => {
  for (const fragment of ["…that the heater failed in January.", "... that the heater failed.", "the heater failed in January.", ", and the heater failed."])
    assert.equal(startsMidSentence(fragment), true, fragment);
  for (const whole of ["The heater failed.", "4. The heater failed.", "i) Lack of insulation for windows.", "a. The heater failed.", "“The heater failed,” she said."])
    assert.equal(startsMidSentence(whole), false, whole);

  const whole = "The landlord shall refund $120.00 to the tenant within thirty days.";
  const choices = assistantQuoteChoices([{ id: "S1", text: `…repairs in a reasonable and timely manner. ${whole}` }]);
  assert.deepEqual(choices.map(choice => choice.text), [whole]);
  const lower = assistantQuoteChoices([{ id: "S1", text: `of the bedroom window were completed in June. ${whole}` }]);
  assert.deepEqual(lower.map(choice => choice.text), [whole]);
  // An excerpt that starts at a sentence keeps its first sentence.
  const first = "The heater in the unit failed in January and was not repaired until March.";
  assert.deepEqual(assistantQuoteChoices([{ id: "S1", text: `${first} ${whole}` }]).map(choice => choice.text), [first, whole]);
});

test("claims left out by the evidence checks are counted by reason; their text is not returned", () => {
  const quote = "The Board granted a rent reduction of $100.00 per month for the loss of heat.";
  const rows = [decision("1", quote)];
  const evidence = assistantEvidence(rows);
  const choices = assistantQuoteChoices(evidence);
  const quoteId = choices[0].quoteId;
  const result = validateAssistantQuoteClaims(JSON.stringify({ claims: [
    { text: "The Board granted a rent reduction of $100.00 per month for the loss of heat.", evidence: [{ quoteId }] },
    { text: "The Board granted a rent reduction of $900.00 per month for the loss of heat.", evidence: [{ quoteId }] },
    { text: "The Board granted a rent reduction of $700.00 per month for the loss of heat.", evidence: [{ quoteId }] },
    { text: "The tenant received a refund.", evidence: [{ quoteId: "S9.9" }] }
  ] }), choices, evidence, rows);
  assert.equal(result.claims.length, 1);
  assert.equal(result.partial, true);
  assert.deepEqual(result.omittedClaims, [{ reason: "unmatched_number_or_provision", count: 2 }, { reason: "unknown_evidence_id", count: 1 }]);
  assert.ok(!JSON.stringify(result.omittedClaims).includes("$900"), "the rejected claim's text stays out");

  const clean = validateAssistantQuoteClaims(JSON.stringify({ claims: [{ text: quote, evidence: [{ quoteId }] }] }), choices, evidence, rows);
  assert.deepEqual(clean.omittedClaims, []);
  assert.deepEqual(assistantOmittedClaims(["a", "b", "a"]), [{ reason: "a", count: 2 }, { reason: "b", count: 1 }]);
});

test("the chat response carries the counts, defaults to none, and keeps the note's wording in one place", () => {
  const base = { answer: "x", citations: [], scopeLabel: "Published decisions", model: "m", retrievedCount: 0 };
  assert.deepEqual(assistantChatResponseSchema.parse(base).omittedClaims, []);
  assert.deepEqual(assistantChatResponseSchema.parse({ ...base, omittedClaims: [{ reason: "possible_contradiction", count: 1 }] }).omittedClaims,
    [{ reason: "possible_contradiction", count: 1 }]);
  assert.throws(() => assistantChatResponseSchema.parse({ ...base, omittedClaims: [{ reason: "x", count: 0 }] }));
  assert.equal(assistantOmittedClaimsNote, "Some generated claims were omitted after evidence checks.");
});

test("a requested or denied reduction cannot become an order, including passive paraphrases", () => {
  const order = "The Board ordered a rent reduction for loss of heating service.";
  const passive = "A rent reduction was ordered for loss of heating service.";
  const requested = "The tenant requested a rent reduction for loss of heating service.";
  const denied = "The Board denied a rent reduction for loss of heating service.";
  const verify = (text, quote, more = []) => {
    const rows = [decision("1", quote), ...more];
    const evidence = assistantEvidence(rows);
    const choices = assistantQuoteChoices(evidence);
    return validateAssistantQuoteClaims(JSON.stringify({claims:[{text,evidence:choices.map(({quoteId})=>({quoteId}))}]}),
      choices,evidence,rows);
  };
  for (const text of [order, order.replace("ordered","orders"), passive, "In T190001, the Board ordered a rent reduction for loss of heating service."]) {
    for (const quote of [requested, denied, "A rent reduction was requested for loss of heating service.",
      "The tenant claimed the Board ordered a rent reduction for loss of heating service.",
      "If the Board ordered a rent reduction for loss of heating service, the adjustment would be temporary.",
      requested + " The Board ordered an inspection of heating service."]) {
      assert.throws(()=>verify(text,quote), /claim_not_related_to_quotes|qualifier_not_preserved|possible_contradiction/,quote);
    }
  }
  assert.throws(()=>verify("The Board ordered a rent reduction because heating service was not restored.",
    "The tenant requested a rent reduction because heating service was not restored."));
  assert.throws(()=>verify("In T190001, the Board ordered a rent reduction for loss of heating service.",denied,[decision("2",order)]));
  for (const quote of [order,passive]) {
    assert.equal(verify(order,quote).claims.length,1);
    assert.equal(verify(passive,quote).claims.length,1);
  }
  for (const quote of [requested,denied]) assert.equal(verify(quote,quote).claims.length,1);
});

test("when all model claims fail the user gets source text and omission counts only",async()=>{
  const {callAssistantModel} = loadTs("src/services/assistant-chat.ts");
  const quote = "The tenant requested a rent reduction for loss of heating service.";
  const invented = "The Board ordered a rent reduction for loss of heating service.";
  const result = await callAssistantModel({env:{},scopeLabel:"Synthetic",decisions:[decision("1",quote)],
    messages:[{role:"user",content:"Was there a rent reduction?"}],
    openRouter:async()=>({model:"fixture",content:JSON.stringify({claims:[
      {text:invented,evidence:[{quoteId:"S1.1"}]},
      {text:"Untrusted generated text",evidence:[{quoteId:"S9.9"}]}
    ]})})});
  assert.equal(result.claims.length,1);
  assert.equal(result.claims[0].status,"source_excerpt");
  assert.equal(result.claims[0].text,quote);
  assert.deepEqual(result.omittedClaims,[{reason:"claim_not_related_to_quotes",count:1},{reason:"unknown_evidence_id",count:1}]);
  assert.doesNotMatch(JSON.stringify(result),/Board ordered|Untrusted generated/);
});
