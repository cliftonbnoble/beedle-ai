// How an Assistant answer shows its quotations and the claims the evidence checks left out. All content is invented.
import test from "node:test";
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { loadTs } from "./support/load-ts.mjs";

const require = createRequire(import.meta.url);
const React = require("react");
const { renderToStaticMarkup } = require("react-dom/server");
const { AssistantAnswer } = loadTs("src/app/case-assistant/assistant-answer.tsx");
const { omittedClaimReason } = loadTs("src/app/case-assistant/omitted-claims.ts");

const CLAIM = "The Board granted a rent reduction of $100.00 per month for the loss of heat.";
const QUOTE = "A rent reduction of $100.00 per month is granted for the loss of heat from January through March.";
const NOTE = "Some generated claims were omitted after evidence checks.";

function message(extra = {}) {
  return {
    id: "m1", role: "assistant", assessmentVersion: "claims-1", evidenceStatus: "unverified_claims",
    content: ["Generated research notes — unverified. Check each claim against its quoted passage and the original decision.", `${CLAIM} [S1]`, NOTE].join("\n\n"),
    claims: [{ id: "C1", text: CLAIM, status: "unverified", flags: [], evidence: [{ evidenceId: "S1", documentId: "doc_1", chunkId: "c1", sectionLabel: "Conclusions of Law",
      citationAnchor: "T000001#p4", paragraphAnchor: "conclusions_of_law-p4", quote: QUOTE, excerpt: QUOTE, start: 0, end: QUOTE.length,
      offsetBasis: "normalized_retrieved_excerpt", occurrenceVerified: true }] }],
    citations: [{ documentId: "doc_1", referenceNumber: 1, title: "Decision T000001", citation: "T000001", authorName: null,
      sourceLink: "https://example.invalid/source/doc_1", additionalPassages: [] }],
    ...extra
  };
}
const render = props => renderToStaticMarkup(React.createElement(AssistantAnswer, { decisionHref: (id, anchor) => `/search/decision/${id}#${anchor}`, ...props }));

test("each claim shows its quotation open beside it, with links to the passage and the original", () => {
  const html = render({ message: message() });
  assert.doesNotMatch(html, /<details class="assistant-claim-passages"/, "the quotation is not behind a toggle");
  assert.match(html, /<div class="assistant-answer-paragraph has-quote"><div class="assistant-claim-text">The Board granted[^<]*<\/div><div class="assistant-claim-passages">/);
  assert.match(html, /<p class="assistant-claim-passages__label">Quoted passage · Case 1<\/p>/);
  assert.match(html, new RegExp(`<blockquote>${QUOTE.replace(/[.$]/g, "\\$&")}</blockquote>`));
  assert.match(html, /href="\/search\/decision\/doc_1#conclusions_of_law-p4"[^>]*>Read passage in decision/);
  assert.match(html, /href="https:\/\/example.invalid\/source\/doc_1"[^>]*>Open source document/);
});

test("left-out claims are counted with the reason, in place of the general note, and their text is never shown", () => {
  const html = render({ message: message({ omittedClaims: [
    { reason: "possible_contradiction", count: 1 }, { reason: "unknown_evidence_id", count: 1 }, { reason: "quote_not_in_evidence", count: 1 }
  ] }) });
  assert.doesNotMatch(html, new RegExp(NOTE));
  assert.match(html, /<summary>3 generated claims were left out after evidence checks<\/summary>/);
  assert.match(html, /<li>The quotation may say the opposite of the claim, for example denied rather than granted.<\/li>/);
  // Two checks with the same meaning share a line.
  assert.match(html, /<li>2 claims: The claim pointed to a quotation that is not among the retrieved passages.<\/li>/);
  assert.match(render({ message: message({ omittedClaims: [{ reason: "possible_contradiction", count: 1 }] }) }), /1 generated claim was left out/);
  assert.equal(omittedClaimReason("a_new_check"), "The claim failed an evidence check.");
});

test("a saved answer without counts keeps its note as written", () => {
  const html = render({ message: message() });
  assert.match(html, new RegExp(`<div class="assistant-answer-paragraph">${NOTE}</div>`));
  assert.doesNotMatch(html, /left out after evidence checks/);
});
