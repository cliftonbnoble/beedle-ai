// Corpus-scale run of the grounding gate. It needs a local partition snapshot, so it is skipped unless one is named:
//
//   ASSISTANT_GROUNDING_CORPUS=/abs/partition-02.sqlite,/abs/partition-24.sqlite \
//     node --test tests/assistant-grounding-corpus-behavior.test.mjs
//
// Every sentence the Assistant could quote from the operative sections is rewritten mechanically (see
// helpers/assistant-grounding-generators.mjs) and each rewrite is run through the verifier. Faithful rewrites
// must be accepted and wrong ones rejected at the rates below. ASSISTANT_GROUNDING_CORPUS_LIMIT caps the
// number of sentences, sampled evenly (default 4000, 0 for all).
import test from "node:test";
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { loadTs } from "./helpers/load-ts.mjs";
import { groundingRewrites } from "./helpers/assistant-grounding-generators.mjs";

const { assistantQuoteChoices, parseAssistantClaims } = loadTs("src/services/assistant-evidence.ts");
const { assistantCaseCitations } = loadTs("src/services/assistant-retrieval-plan.ts");

/** Lowest share of faithful rewrites accepted, per family, in percent. */
const FAITHFUL_FLOOR = {
  verbatim: 98, cited: 98, withoutParentheticals: 96, withoutTrailingDetail: 98, liableAsOwes: 95, withoutConnective: 98,
  clausesReordered: 80, withoutAmountPhrase: 96, pastTense: 98
};
/** Highest share of wrong rewrites accepted, per family, in percent. */
const WRONG_CEILING = {
  amountsSwapped: 1, partiesSwapped: 1, negationToggled: 1, testimonyAsFact: 2, conditionAsFact: 2, unprovenAsFact: 1, antonym: 1,
  amountInvented: 1, amountSpliced: 1, amountRoleChanged: 1, exceptionDropped: 5
};
/** A family with fewer rewrites than this is reported but not judged. */
const MINIMUM_SAMPLE = 30;

const snapshots = (process.env.ASSISTANT_GROUNDING_CORPUS ?? "").split(",").map(path => path.trim()).filter(Boolean);
const limit = Number(process.env.ASSISTANT_GROUNDING_CORPUS_LIMIT ?? 4000);

function quotableSentences(paths) {
  const sentences = [];
  for (const path of paths) {
    const database = new DatabaseSync(path, { readOnly: true });
    const rows = database.prepare(`SELECT c.id AS chunkId, c.document_id AS documentId, upper(c.section_label) AS sectionLabel, c.chunk_text AS text,
        d.title AS title, d.citation AS citation
      FROM document_chunks c JOIN documents d ON d.id = c.document_id
      WHERE upper(c.section_label) IN ('ORDER', 'CONCLUSIONS OF LAW', 'DECISION', 'FINDINGS OF FACT') ORDER BY c.id`).all();
    for (const row of rows) {
      const source = {
        id: "S1", documentId: row.documentId, chunkId: row.chunkId, sectionLabel: row.sectionLabel, citationAnchor: "", paragraphAnchor: "",
        text: String(row.text).replace(/\s+/g, " ").trim(), kind: "retrieved_match"
      };
      for (const choice of assistantQuoteChoices([source])) {
        if (choice.text.length >= 40 && choice.text.length <= 600) sentences.push({ ...source, text: choice.text, title: row.title ?? "", citation: row.citation ?? "" });
      }
    }
    database.close();
  }
  if (!limit || sentences.length <= limit) return sentences;
  const step = sentences.length / limit;
  return Array.from({ length: limit }, (_, index) => sentences[Math.floor(index * step)]);
}

test("faithful rewrites of real quotable sentences are accepted and wrong ones rejected", { skip: snapshots.length ? false : "set ASSISTANT_GROUNDING_CORPUS to run" }, t => {
  const sentences = quotableSentences(snapshots);
  assert.ok(sentences.length >= 500, `too few quotable sentences to measure: ${sentences.length}`);
  const families = new Map();
  for (const sentence of sentences) {
    const decisions = [{ documentId: sentence.documentId, title: sentence.title, citation: sentence.citation }];
    for (const rewrite of groundingRewrites(sentence.text, assistantCaseCitations(sentence.citation)[0])) {
      const tally = families.get(rewrite.family) ?? { faithful: rewrite.faithful, total: 0, accepted: 0 };
      families.set(rewrite.family, tally);
      tally.total += 1;
      try {
        parseAssistantClaims(JSON.stringify({ claims: [{ text: rewrite.claim, evidence: [{ sourceId: "S1", quote: sentence.text }] }] }), [sentence], decisions);
        tally.accepted += 1;
      } catch (error) {
        assert.ok(error.reason, `unexpected failure for "${rewrite.claim}": ${error.message}`);
      }
    }
  }
  const failures = [];
  for (const [family, tally] of families) {
    const share = (100 * tally.accepted) / tally.total;
    const bound = tally.faithful ? FAITHFUL_FLOOR[family] : WRONG_CEILING[family];
    t.diagnostic(`${family}: ${tally.accepted}/${tally.total} accepted (${share.toFixed(1)}%), ${tally.faithful ? "floor" : "ceiling"} ${bound}%`);
    assert.notEqual(bound, undefined, `no bound is set for ${family}`);
    if (tally.total < MINIMUM_SAMPLE) continue;
    if (tally.faithful ? share < bound : share > bound) failures.push(`${family}: ${share.toFixed(1)}% accepted, ${tally.faithful ? "floor" : "ceiling"} ${bound}%`);
  }
  assert.deepEqual(failures, []);
});
