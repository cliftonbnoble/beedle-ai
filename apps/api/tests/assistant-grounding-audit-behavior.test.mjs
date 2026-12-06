import test from "node:test";
import assert from "node:assert/strict";
import { loadTs } from "./helpers/load-ts.mjs";
import { memoryD1 } from "./helpers/d1-memory.mjs";

const { assistantEvidence, parseAssistantClaims } = loadTs("src/services/assistant-evidence.ts");
const { callAssistantModel, runAssistantChat } = loadTs("src/services/assistant-chat.ts");

function makeDecision(id, text, citation = `T19${id}`) {
  return {
    documentId: id,
    title: `Decision ${citation}`,
    citation,
    authorName: "Erin E. Katayama",
    sourceLink: `https://example.invalid/source/${id}`,
    score: 1,
    primaryAuthorityPassage: {
      chunkId: `${id}-chunk`,
      snippet: text,
      sectionLabel: "Conclusions of Law",
      sectionHeading: "Conclusions of Law",
      citationAnchor: `${citation}#p1`,
      paragraphAnchor: "p1",
      chunkType: "conclusions_of_law",
      score: 1
    }
  };
}

test("H12: Case No. / Unit No. do not falsely trigger negation contradiction and numeric equivalence works", () => {
  const quote = "In Case No. T190001 regarding Unit No. 4, the Board granted a rent reduction of $1,000.00 per month under Ordinance Section 37.9(a)(1).";
  const rows = [makeDecision("1", quote, "T190001")];
  const evidence = assistantEvidence(rows);

  const claims = parseAssistantClaims(
    JSON.stringify({
      claims: [
        {
          text: "In T190001 regarding Unit 4, the Board granted a rent reduction of $1000 per month under Ordinance Section 37.9(a)(1).",
          evidence: [{ sourceId: "S1", quote }]
        }
      ]
    }),
    evidence,
    rows
  );
  assert.equal(claims.length, 1);
  assert.equal(claims[0].evidence[0].occurrenceVerified, true);
});

test("Codex P1 / Claude B1: strict polarity & disposition checks reject neutral-quote reversal and procedural-to-merits conflation", () => {
  // Codex P1 #1: neutral second quote must NOT override a negated refund obligation
  const qNeg = "The landlord was not required to refund the tenant.";
  const qNeutral = "The tenant appeared at the hearing.";
  const combined = `${qNeg} ${qNeutral}`;
  const refundRows = [makeDecision("r1", combined, "T190011")];
  const refundEv = assistantEvidence(refundRows);
  assert.throws(
    () =>
      parseAssistantClaims(
        JSON.stringify({
          claims: [
            {
              text: "The landlord was required to refund the tenant.",
              evidence: [
                { sourceId: "S1", quote: qNeg },
                { sourceId: "S1", quote: qNeutral }
              ]
            }
          ]
        }),
        refundEv,
        refundRows
      ),
    /possible_contradiction/
  );

  // Claude B1: "no habitability violation" vs "habitability violation"
  const habQuote = "The Board found no habitability violation in the rental unit.";
  const habRows = [makeDecision("h1", habQuote, "T190012")];
  assert.throws(
    () =>
      parseAssistantClaims(
        JSON.stringify({
          claims: [{ text: "The Board found a habitability violation in the rental unit.", evidence: [{ sourceId: "S1", quote: habQuote }] }]
        }),
        assistantEvidence(habRows),
        habRows
      ),
    /possible_contradiction/
  );

  // Codex P1 #2 & Claude B1: procedural dismissal without prejudice must NOT pass as denied on the merits
  const dismissQuote = "The Board dismissed the tenant petition without prejudice.";
  const dismissRows = [makeDecision("d1", dismissQuote, "T190013")];
  assert.throws(
    () =>
      parseAssistantClaims(
        JSON.stringify({
          claims: [{ text: "The Board denied the tenant petition on the merits.", evidence: [{ sourceId: "S1", quote: dismissQuote }] }]
        }),
        assistantEvidence(dismissRows),
        dismissRows
      ),
    /possible_contradiction|claim_not_related_to_quotes/
  );

  // Codex P1 #2: authorized to request != awarded
  const authQuote = "The Board authorized the landlord to request a rent adjustment.";
  const authRows = [makeDecision("a1", authQuote, "T190014")];
  assert.throws(
    () =>
      parseAssistantClaims(
        JSON.stringify({
          claims: [{ text: "The Board awarded the landlord a rent adjustment.", evidence: [{ sourceId: "S1", quote: authQuote }] }]
        }),
        assistantEvidence(authRows),
        authRows
      ),
    /claim_not_related_to_quotes/
  );
});

test("Codex P1 #3 / Claude B2: positive rent examples reject off-topic causes & testimony while retaining multiple valid on-topic awards", async () => {
  const { DB, sqlite } = memoryD1();
  const original = globalThis.fetch;
  try {
    // 1. Off-topic elevator award must return no_evidence when asked about mold
    const elevatorQuote = "The Board granted a rent reduction for loss of elevator service.";
    const elevatorRows = [makeDecision("e1", elevatorQuote, "T210010")];
    globalThis.fetch = async () =>
      Response.json({
        choices: [
          {
            message: {
              content: JSON.stringify({
                claims: [{ text: elevatorQuote, evidence: [{ sourceId: "S1", quote: elevatorQuote }] }]
              })
            },
            finish_reason: "stop"
          }
        ]
      });
    const env = { DB, LLM_API_KEY: "synthetic", LLM_BASE_URL: "https://example.invalid", LLM_MODEL: "synthetic" };
    const offTopic = await runAssistantChat(
      env,
      { messages: [{ role: "user", content: "Are there cases where rent was reduced for mold?" }] },
      {},
      async () => ({ results: elevatorRows })
    );
    assert.equal(offTopic.evidenceStatus, "no_evidence");
    assert.deepEqual(offTopic.claims, []);

    // 2. Tenant testimony alone must not pass as an example of granted relief
    const testimonyQuote = "The tenant testified that mold caused a rent reduction to be warranted.";
    const testimonyRows = [makeDecision("t1", testimonyQuote, "T210011")];
    globalThis.fetch = async () =>
      Response.json({
        choices: [
          {
            message: {
              content: JSON.stringify({
                claims: [{ text: "The tenant testified that mold caused a rent reduction to be warranted.", evidence: [{ sourceId: "S1", quote: testimonyQuote }] }]
              })
            },
            finish_reason: "stop"
          }
        ]
      });
    const testimonyResult = await runAssistantChat(
      env,
      { messages: [{ role: "user", content: "Are there cases where rent was reduced for mold?" }] },
      {},
      async () => ({ results: testimonyRows })
    );
    assert.equal(testimonyResult.evidenceStatus, "no_evidence");

    // 3. Multiple genuinely on-topic distinct decisions are all retained
    const q1 = "The Board granted a rent reduction of $125.00 per month for severe mold around the bedroom window.";
    const q2 = "The Board awarded a rent reduction of $200.00 per month due to persistent mold in the bathroom ceiling.";
    const rows = [makeDecision("a", q1, "T210001"), makeDecision("b", q2, "T210002")];
    globalThis.fetch = async () =>
      Response.json({
        choices: [
          {
            message: {
              content: JSON.stringify({
                claims: [
                  { text: "In T210001, the Board granted a rent reduction of $125 per month for severe mold around the bedroom window.", evidence: [{ sourceId: "S1", quote: q1 }] },
                  { text: "In T210002, the Board awarded a rent reduction of $200 per month due to persistent mold in the bathroom ceiling.", evidence: [{ sourceId: "S2", quote: q2 }] }
                ]
              })
            },
            finish_reason: "stop"
          }
        ]
      });
    const validMulti = await runAssistantChat(
      env,
      { messages: [{ role: "user", content: "Are there cases where rent was reduced for mold?" }] },
      {},
      async () => ({ results: rows })
    );
    assert.equal(validMulti.evidenceStatus, "unverified_claims");
    assert.equal(validMulti.claims.length, 2, "must retain both valid on-topic mold rent-reduction examples");
  } finally {
    globalThis.fetch = original;
    sqlite.close();
  }
});

test("M10: reserveComputeBudget quota failure degrades to grounded fallback instead of raw error", async () => {
  const { sqlite } = memoryD1();
  try {
    const env = {
      DB: {
        prepare() {
          throw new Error("D1 unavailable");
        }
      },
      LLM_API_KEY: "synthetic",
      LLM_BASE_URL: "https://example.invalid",
      LLM_MODEL: "synthetic"
    };
    const quote = "The tenant retained possession of the dwelling.";
    const result = await callAssistantModel({
      env,
      scopeLabel: "Trusted decisions",
      messages: [{ role: "user", content: "What happened to possession?" }],
      decisions: [makeDecision("a", quote, "T190010")]
    });
    assert.equal(result.model, "grounded-extractive-fallback");
    assert.equal(result.fallbackReason, "budget_unavailable");
    assert.equal(result.claims.length, 1);
  } finally {
    sqlite.close();
  }
});
