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

test("H12: Case No. / Unit No. do not falsely trigger negation contradiction", () => {
  const quote = "In Case No. T190001 regarding Unit No. 4, the Board granted a rent reduction of $150.00 per month under Ordinance Section 37.9(a)(1).";
  const rows = [makeDecision("1", quote, "T190001")];
  const evidence = assistantEvidence(rows);

  // Affirmative claim citing Case No. + $150 (matching $150.00) + 37.9 (parent of 37.9(a)(1))
  const claims = parseAssistantClaims(
    JSON.stringify({
      claims: [
        {
          text: "In T190001 regarding Unit 4, the Board approved a rent reduction of $150 per month under Ordinance Section 37.9(a)(1).",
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

test("H12: numeric formatting ($1,000.00 vs $1000) and same-polarity outcome synonyms (dismissed vs denied) pass cleanly", () => {
  const quote = "The Board dismissed the tenant petition claiming $1,000.00 in overpayments.";
  const rows = [makeDecision("2", quote, "T190002")];
  const evidence = assistantEvidence(rows);

  const claims = parseAssistantClaims(
    JSON.stringify({
      claims: [
        {
          text: "In T190002, the Board denied the tenant petition claiming $1000 in overpayments.",
          evidence: [{ sourceId: "S1", quote }]
        }
      ]
    }),
    evidence,
    rows
  );
  assert.equal(claims.length, 1);

  // Opposite polarity must still fail
  assert.throws(
    () =>
      parseAssistantClaims(
        JSON.stringify({
          claims: [
            {
              text: "In T190002, the Board granted the tenant petition claiming $1000 in overpayments.",
              evidence: [{ sourceId: "S1", quote }]
            }
          ]
        }),
        evidence,
        rows
      ),
    /possible_contradiction|claim_not_related_to_quotes/
  );
});

test("H13: positiveRentExampleMatcher does not collapse valid multi-claim favorable LLM output", async () => {
  const { DB, sqlite } = memoryD1();
  const original = globalThis.fetch;
  try {
    const q1 = "The Board found severe mold around the bedroom window. The Board granted a rent reduction of $125.00 per month.";
    const q2 = "The Board found persistent mold in the bathroom ceiling. The Board awarded a rent reduction of $200.00 per month.";
    const rows = [makeDecision("a", q1, "T210001"), makeDecision("b", q2, "T210002")];
    globalThis.fetch = async () =>
      Response.json({
        choices: [
          {
            message: {
              content: JSON.stringify({
                claims: [
                  { text: "In T210001, the Board granted a rent reduction of $125 per month after finding severe mold around the bedroom window.", evidence: [{ sourceId: "S1", quote: q1 }] },
                  { text: "In T210002, the Board awarded a rent reduction of $200 per month after finding persistent mold in the bathroom ceiling.", evidence: [{ sourceId: "S2", quote: q2 }] }
                ]
              })
            },
            finish_reason: "stop"
          }
        ]
      });
    const env = { DB, LLM_API_KEY: "synthetic", LLM_BASE_URL: "https://example.invalid", LLM_MODEL: "synthetic" };
    const result = await runAssistantChat(
      env,
      { messages: [{ role: "user", content: "Are there cases where rent was reduced for mold?" }] },
      {},
      async () => ({ results: rows })
    );
    assert.equal(result.evidenceStatus, "unverified_claims");
    assert.equal(result.claims.length, 2, "must retain both valid grounded multi-sentence favorable claims");
  } finally {
    globalThis.fetch = original;
    sqlite.close();
  }
});

test("M10: reserveComputeBudget quota failure degrades to grounded fallback instead of raw error", async () => {
  const { DB, sqlite } = memoryD1();
  try {
    // Exhaust minute budget counter directly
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
