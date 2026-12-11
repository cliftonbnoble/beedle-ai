import test from "node:test";
import assert from "node:assert/strict";
import { loadTs } from "./helpers/load-ts.mjs";
import { memoryD1 } from "./helpers/d1-memory.mjs";

const { assistantEvidence, assistantQuoteChoices, parseAssistantClaims, validateAssistantQuoteClaims } = loadTs(
  "src/services/assistant-evidence.ts"
);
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

test("Codex re-review P1 #1 & #2: legal provisions cannot become currency and unrelated sentence negation cannot flip obligations", () => {
  // P1 #1: Rule 6.10(a)(1) must NEVER authorize a $6.10 or 6.10 dollars award on either parse or quote-selection path
  const ruleQuote = "The Board awarded the tenant a refund under Rule 6.10(a)(1).";
  const ruleRows = [makeDecision("rule1", ruleQuote, "T220001")];
  const ruleEvidence = assistantEvidence(ruleRows);
  const ruleChoices = assistantQuoteChoices(ruleEvidence);
  assert.equal(ruleChoices.length, 1);

  for (const badClaim of [
    "The Board awarded the tenant a refund of $6.10.",
    "The Board awarded the tenant a refund of 6.10 dollars."
  ]) {
    assert.throws(
      () =>
        validateAssistantQuoteClaims(
          JSON.stringify({ claims: [{ text: badClaim, evidence: [{ quoteId: ruleChoices[0].quoteId }] }] }),
          ruleChoices,
          ruleEvidence,
          ruleRows
        ),
      /unmatched_number_or_provision/,
      `quote-selection path must reject "${badClaim}"`
    );
  }

  // P1 #2: An unrelated negative sentence ("The tenant did not attend the hearing.") must NOT flip a positive obligation
  const qRequired = "The landlord was required to refund the tenant.";
  const qAbsent = "The tenant did not attend the hearing.";
  const combinedRows = [makeDecision("pol1", `${qRequired} ${qAbsent}`, "T220002")];
  const combinedEvidence = assistantEvidence(combinedRows);
  const combinedChoices = assistantQuoteChoices(combinedEvidence);
  assert.equal(combinedChoices.length, 2);

  assert.throws(
    () =>
      validateAssistantQuoteClaims(
        JSON.stringify({
          claims: [
            {
              text: "The landlord was not required to refund the tenant.",
              evidence: [{ quoteId: combinedChoices[0].quoteId }, { quoteId: combinedChoices[1].quoteId }]
            }
          ]
        }),
        combinedChoices,
        combinedEvidence,
        combinedRows
      ),
    /possible_contradiction/
  );

  // Single compound sentence with opposing clause polarities must also reject obligation flip
  for (const compoundQuote of [
    "The landlord was required to refund the tenant, and the tenant did not attend the hearing.",
    "The landlord was required to refund the tenant and the tenant did not attend the hearing.",
    "The landlord was required to refund the tenant, but did not."
  ]) {
    const compoundRows = [makeDecision("pol2", compoundQuote, "T220003")];
    const compoundEvidence = assistantEvidence(compoundRows);
    const compoundChoices = assistantQuoteChoices(compoundEvidence);
    assert.throws(
      () =>
        validateAssistantQuoteClaims(
          JSON.stringify({
            claims: [
              {
                text: "The landlord was not required to refund the tenant.",
                evidence: [{ quoteId: compoundChoices[0].quoteId }]
              }
            ]
          }),
          compoundChoices,
          compoundEvidence,
          compoundRows
        ),
      /possible_contradiction/,
      `must reject reversed obligation for "${compoundQuote}"`
    );
  }

  // Codex final-review P1 #2: USD / US$ / leading-decimal $.50 cannot come from provisions/counts; $2.5 <-> $2.50 passes both ways
  const ruleBareQuote = "The Board awarded the tenant a refund under Rule 6.10.";
  const ruleBareRows = [makeDecision("cur1", ruleBareQuote, "T220004")];
  const ruleBareEv = assistantEvidence(ruleBareRows);
  const ruleBareChoices = assistantQuoteChoices(ruleBareEv);
  for (const badCurrencyClaim of [
    "The Board awarded the tenant a refund of USD 6.10.",
    "The Board awarded the tenant a refund of US$ 6.10.",
    "The Board awarded the tenant a refund of 6.10 USD."
  ]) {
    assert.throws(
      () =>
        validateAssistantQuoteClaims(
          JSON.stringify({ claims: [{ text: badCurrencyClaim, evidence: [{ quoteId: ruleBareChoices[0].quoteId }] }] }),
          ruleBareChoices,
          ruleBareEv,
          ruleBareRows
        ),
      /unmatched_number_or_provision/,
      `must reject "${badCurrencyClaim}"`
    );
  }

  const daysQuote = "The Board ordered the landlord to refund the tenant after 50 days.";
  const daysRows = [makeDecision("cur2", daysQuote, "T220005")];
  const daysEv = assistantEvidence(daysRows);
  const daysChoices = assistantQuoteChoices(daysEv);
  for (const badCentsClaim of [
    "The Board ordered the landlord to refund the tenant $.50.",
    "The Board ordered the landlord to refund the tenant 50 cents."
  ]) {
    assert.throws(
      () =>
        validateAssistantQuoteClaims(
          JSON.stringify({ claims: [{ text: badCentsClaim, evidence: [{ quoteId: daysChoices[0].quoteId }] }] }),
          daysChoices,
          daysEv,
          daysRows
        ),
      /unmatched_number_or_provision/,
      `must reject "${badCentsClaim}"`
    );
  }

  // Positive control: $2.5 <-> $2.50 both directions
  for (const [srcAmt, clmAmt] of [
    ["$2.50", "$2.5"],
    ["$2.5", "$2.50"]
  ]) {
    const q = `The Board awarded a daily rent reduction of ${srcAmt}.`;
    const r = [makeDecision("cur3", q, "T220006")];
    const ev = assistantEvidence(r);
    const parsed = parseAssistantClaims(
      JSON.stringify({ claims: [{ text: `The Board awarded a daily rent reduction of ${clmAmt}.`, evidence: [{ sourceId: "S1", quote: q }] }] }),
      ev,
      r
    );
    assert.equal(parsed.length, 1, `${srcAmt} -> ${clmAmt} must pass`);
  }

  // Codex final-review P1 #3: swapped genuine amounts between two remedies must be rejected
  const twoAmtQuote = "The Board ordered a $100 tenant refund and a $500 owner credit.";
  const twoAmtRows = [makeDecision("amt1", twoAmtQuote, "T220007")];
  const twoAmtEv = assistantEvidence(twoAmtRows);
  const twoAmtChoices = assistantQuoteChoices(twoAmtEv);
  for (const swappedClaim of [
    "The Board ordered a $500 tenant refund and a $100 owner credit.",
    "The Board ordered a $500 tenant refund."
  ]) {
    assert.throws(
      () =>
        validateAssistantQuoteClaims(
          JSON.stringify({ claims: [{ text: swappedClaim, evidence: [{ quoteId: twoAmtChoices[0].quoteId }] }] }),
          twoAmtChoices,
          twoAmtEv,
          twoAmtRows
        ),
      /unmatched_number_or_provision/,
      `must reject swapped remedy amount: "${swappedClaim}"`
    );
  }
  assert.equal(
    validateAssistantQuoteClaims(
      JSON.stringify({ claims: [{ text: "The Board ordered a $500 owner credit.", evidence: [{ quoteId: twoAmtChoices[0].quoteId }] }] }),
      twoAmtChoices,
      twoAmtEv,
      twoAmtRows
    ).claims.length,
    1
  );

  // Codex final-review P2 #1: verbatim negative sentence citing both $100/$200 sentences must pass while flipped $100 still rejects
  const dualPolarity = "The owner was required to refund $100. The owner was not required to refund $200.";
  const dualRows = [makeDecision("dp1", dualPolarity, "T220008")];
  const dualEv = assistantEvidence(dualRows);
  const dualChoices = assistantQuoteChoices(dualEv);
  assert.equal(dualChoices.length, 2);
  const verbatimValid = validateAssistantQuoteClaims(
    JSON.stringify({
      claims: [
        {
          text: "The owner was not required to refund $200.",
          evidence: [{ quoteId: dualChoices[0].quoteId }, { quoteId: dualChoices[1].quoteId }]
        }
      ]
    }),
    dualChoices,
    dualEv,
    dualRows
  );
  assert.equal(verbatimValid.claims.length, 1, "verbatim $200 negative instruction citing both sentences must pass");

  assert.throws(
    () =>
      validateAssistantQuoteClaims(
        JSON.stringify({
          claims: [
            {
              text: "The owner was not required to refund $100.",
              evidence: [{ quoteId: dualChoices[0].quoteId }, { quoteId: dualChoices[1].quoteId }]
            }
          ]
        }),
        dualChoices,
        dualEv,
        dualRows
      ),
    /possible_contradiction/,
    "negated $100 counterexample must still be rejected"
  );

  // Codex Fix 15 P1 #1 & Fix 16 P1 #1: shared negation across coordinated VP stays attached,
  // while independent subject + finite verb ("counsel", "Smith", "the witness") splits cleanly
  const sharedNegQuote = "The landlord was not required to repair the premises and refund the tenant's filing fee.";
  const sharedNegRows = [makeDecision("sn1", sharedNegQuote, "T220009")];
  const sharedNegEv = assistantEvidence(sharedNegRows);
  const sharedNegChoices = assistantQuoteChoices(sharedNegEv);
  assert.throws(
    () =>
      validateAssistantQuoteClaims(
        JSON.stringify({
          claims: [
            {
              text: "The landlord was required to refund the tenant's filing fee.",
              evidence: [{ quoteId: sharedNegChoices[0].quoteId }]
            }
          ]
        }),
        sharedNegChoices,
        sharedNegEv,
        sharedNegRows
      ),
    /possible_contradiction/,
    "shared governing negation across coordinated 'and refund' must reject positive claim"
  );

  for (const subjectName of ["counsel", "Smith", "Mr. Smith", "the witness"]) {
    const witnessQuote = `The landlord was required to refund the tenant and ${subjectName} did not attend the hearing.`;
    const witnessRows = [makeDecision("wn1", witnessQuote, "T220014")];
    const witnessEv = assistantEvidence(witnessRows);
    const witnessChoices = assistantQuoteChoices(witnessEv);
    assert.throws(
      () =>
        validateAssistantQuoteClaims(
          JSON.stringify({
            claims: [
              {
                text: "The landlord was not required to refund the tenant.",
                evidence: [{ quoteId: witnessChoices[0].quoteId }]
              }
            ]
          }),
          witnessChoices,
          witnessEv,
          witnessRows
        ),
      /possible_contradiction/,
      `must reject obligation reversal when independent subject "${subjectName}" has negation`
    );
  }

  // Codex Fix 16 P1 #2: single-amount order must reject payer/payee reversal while keeping correct direction
  const singlePayerQuote = "The landlord shall pay the tenant $100.";
  const singlePayerRows = [makeDecision("sp1", singlePayerQuote, "T220015")];
  const singlePayerEv = assistantEvidence(singlePayerRows);
  const singlePayerChoices = assistantQuoteChoices(singlePayerEv);
  assert.throws(
    () =>
      validateAssistantQuoteClaims(
        JSON.stringify({
          claims: [{ text: "The tenant shall pay the landlord $100.", evidence: [{ quoteId: singlePayerChoices[0].quoteId }] }]
        }),
        singlePayerChoices,
        singlePayerEv,
        singlePayerRows
      ),
    /unmatched_number_or_provision/,
    "single-amount transfer must reject reversed payer and payee"
  );
  assert.equal(
    validateAssistantQuoteClaims(
      JSON.stringify({
        claims: [{ text: "The landlord shall pay the tenant $100.", evidence: [{ quoteId: singlePayerChoices[0].quoteId }] }]
      }),
      singlePayerChoices,
      singlePayerEv,
      singlePayerRows
    ).claims.length,
    1
  );

  // Codex Fix 16 P2: coordinated payment order omitting repeated verb must preserve second payment's explicit parties
  const coordPayQuote = "The Board ordered the owner to pay the tenant $100 and the tenant to pay the owner $500.";
  const coordPayRows = [makeDecision("cp1", coordPayQuote, "T220016")];
  const coordPayEv = assistantEvidence(coordPayRows);
  const coordPayChoices = assistantQuoteChoices(coordPayEv);
  assert.equal(
    validateAssistantQuoteClaims(
      JSON.stringify({
        claims: [{ text: "The tenant must pay the owner $500.", evidence: [{ quoteId: coordPayChoices[0].quoteId }] }]
      }),
      coordPayChoices,
      coordPayEv,
      coordPayRows
    ).claims.length,
    1,
    "correct second payment in verb-sharing order must pass"
  );
  assert.throws(
    () =>
      validateAssistantQuoteClaims(
        JSON.stringify({
          claims: [{ text: "The owner must pay the tenant $500.", evidence: [{ quoteId: coordPayChoices[0].quoteId }] }]
        }),
        coordPayChoices,
        coordPayEv,
        coordPayRows
      ),
    /unmatched_number_or_provision/,
    "swapped payer/payee on second payment must still be rejected"
  );

  // Codex Fix 15 P1 #2: requested amount cannot become awarded amount; payer/payee reversal must reject
  const soughtQuote = "The tenant sought $500, but the Board awarded $100.";
  const soughtRows = [makeDecision("sq1", soughtQuote, "T220010")];
  const soughtEv = assistantEvidence(soughtRows);
  const soughtChoices = assistantQuoteChoices(soughtEv);
  assert.throws(
    () =>
      validateAssistantQuoteClaims(
        JSON.stringify({ claims: [{ text: "The Board awarded $500.", evidence: [{ quoteId: soughtChoices[0].quoteId }] }] }),
        soughtChoices,
        soughtEv,
        soughtRows
      ),
    /unmatched_number_or_provision/,
    "requested $500 must not be reported as the Board's award"
  );
  assert.equal(
    validateAssistantQuoteClaims(
      JSON.stringify({ claims: [{ text: "The Board awarded $100.", evidence: [{ quoteId: soughtChoices[0].quoteId }] }] }),
      soughtChoices,
      soughtEv,
      soughtRows
    ).claims.length,
    1
  );

  const payerQuote = "The landlord shall pay the tenant $100, and the tenant shall pay the landlord $500.";
  const payerRows = [makeDecision("py1", payerQuote, "T220011")];
  const payerEv = assistantEvidence(payerRows);
  const payerChoices = assistantQuoteChoices(payerEv);
  for (const reversedPayerClaim of [
    "The landlord shall pay the tenant $500.",
    "The tenant shall pay the landlord $100."
  ]) {
    assert.throws(
      () =>
        validateAssistantQuoteClaims(
          JSON.stringify({ claims: [{ text: reversedPayerClaim, evidence: [{ quoteId: payerChoices[0].quoteId }] }] }),
          payerChoices,
          payerEv,
          payerRows
        ),
      /unmatched_number_or_provision/,
      `must reject payer/payee reversal "${reversedPayerClaim}"`
    );
  }
  assert.equal(
    validateAssistantQuoteClaims(
      JSON.stringify({ claims: [{ text: "The landlord shall pay the tenant $100.", evidence: [{ quoteId: payerChoices[0].quoteId }] }] }),
      payerChoices,
      payerEv,
      payerRows
    ).claims.length,
    1
  );

  // Codex Fix 15 P1 #3: currency magnitude scale inflation and deflation must both be rejected
  const oneDollarQuote = "The Board awarded the tenant a $1 refund.";
  const oneDollarRows = [makeDecision("sc1", oneDollarQuote, "T220012")];
  const oneDollarEv = assistantEvidence(oneDollarRows);
  const oneDollarChoices = assistantQuoteChoices(oneDollarEv);
  for (const inflated of [
    "The Board awarded the tenant a $1 million refund.",
    "The Board awarded the tenant a $1 thousand refund.",
    "The Board awarded the tenant a $1k refund.",
    "The Board awarded the tenant a $1M refund.",
    "The Board awarded the tenant a 1M USD refund.",
    "The Board awarded the tenant a 1 million dollars refund.",
    "The Board awarded the tenant a one million dollar refund.",
    "The Board awarded the tenant a million-dollar refund."
  ]) {
    assert.throws(
      () =>
        validateAssistantQuoteClaims(
          JSON.stringify({ claims: [{ text: inflated, evidence: [{ quoteId: oneDollarChoices[0].quoteId }] }] }),
          oneDollarChoices,
          oneDollarEv,
          oneDollarRows
        ),
      /unmatched_number_or_provision/,
      `must reject magnitude inflation "${inflated}"`
    );
  }
  // Positive control: $1.5 million <-> $1,500,000 both ways
  for (const [srcAmt, clmAmt] of [
    ["$1.5 million", "$1,500,000"],
    ["$1,500,000", "$1.5 million"]
  ]) {
    const q = `The Board awarded the tenant a ${srcAmt} refund.`;
    const r = [makeDecision("sc3", q, "T220017")];
    const ev = assistantEvidence(r);
    assert.equal(
      parseAssistantClaims(
        JSON.stringify({ claims: [{ text: `The Board awarded the tenant a ${clmAmt} refund.`, evidence: [{ sourceId: "S1", quote: q }] }] }),
        ev,
        r
      ).length,
      1,
      `${srcAmt} -> ${clmAmt} must pass`
    );
  }
  const millionQuote = "The Board awarded the tenant a $1 million refund.";
  const millionRows = [makeDecision("sc2", millionQuote, "T220013")];
  const millionEv = assistantEvidence(millionRows);
  const millionChoices = assistantQuoteChoices(millionEv);
  assert.throws(
    () =>
      validateAssistantQuoteClaims(
        JSON.stringify({
          claims: [{ text: "The Board awarded the tenant a $1 refund.", evidence: [{ quoteId: millionChoices[0].quoteId }] }]
        }),
        millionChoices,
        millionEv,
        millionRows
      ),
    /unmatched_number_or_provision/,
    "must reject magnitude deflation from $1 million to $1"
  );
});
