import test from "node:test";
import assert from "node:assert/strict";
import { loadTs } from "./helpers/load-ts.mjs";

const { normalize, shareTextMemo, memoizedForText, possibleWordMatch, wholeWordRegex } = loadTs("src/services/search-text.ts");
const { phraseConceptCoverage, phraseConceptVariantsForToken, normalizedPhraseConceptVariantsForToken } = loadTs("src/services/search-concepts.ts");
const { buildQueryDerivedContext, normalizeChunkTypeLabel } = loadTs("src/services/search-query-analysis.ts");
const { exactMultiWordPhraseScore, inferDocumentJudgeNames, issueSignalHitCount, lexicalScore, rowMatchesQueryGuard, sentenceFactualTokenMetrics } =
  loadTs("src/services/search-evidence-policy.ts");
const { canonicalizeJudgeName, extractCanonicalJudgeNamesFromText, normalizeJudgeLookupKey } = loadTs("src/services/judges.ts");

// The normalization every search module relies on, written out in full as the reference.
const normalizeInFull = (input) =>
  input.normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase().replace(/\s{2,}|[^\S ]/g, " ").trim();

// Deterministic pseudo-random numbers, so a failure names the same input on every run.
function sequence(seed) {
  let state = seed;
  return () => (state = (state * 1103515245 + 12345) & 0x7fffffff) / 0x7fffffff;
}

test("literal prechecks never skip a whole word, including mixed-case and non-ASCII input", () => {
  const terms = ["k", "s", "mold", "molds", "bed bugs", "37.9(a)", "WINDOW", "Été", "σ", "x-y", "i", "ss"];
  const words = [...terms, "K", "ſ", "ß", "İ", "Σ", "ς", "MOLD", "molding", "mold2", "été", "bed  bugs", "a"];
  for (const word of words) {
    for (const text of [word, "a" + word, "molding, " + word + "!", word + "9", normalize(word)]) {
      const possible = possibleWordMatch(text);
      for (const term of terms) {
        if (wholeWordRegex(term).test(text)) assert.ok(possible(term), JSON.stringify({ text, term }));
      }
    }
  }
  assert.equal(possibleWordMatch("tenant reported mold")("water"), false);
  assert.equal(phraseConceptCoverage("mold window", "molding window").matchedCount, 1);
  assert.equal(exactMultiWordPhraseScore("mold window", "mold — window"), 0.68);
  assert.equal(exactMultiWordPhraseScore("mold window", "mold windowpane"), 0);
  assert.equal(lexicalScore("MOLD", "mold", {normalizedText:"MOLD"}), lexicalScore("mold", "mold"));
});

test("standard and free-form section labels preserve the same normalization", () => {
  const labels = ["FINDINGS OF FACT", "CONCLUSIONS OF LAW", "ORDER", "INTRODUCTION", "DECISION", "Body",
    "", "  FINDINGS OF FACT  ", "a/b.9", "___", "Été", "a".repeat(128), "constructor", "__proto__"];
  for (const label of labels) {
    assert.equal(normalizeChunkTypeLabel(label), label.trim().toLowerCase().replace(/[^a-z0-9]+/g, "_").replace(/^_+|_+$/g, ""));
  }
});

test("normalize answers already-normal text in one scan and gives every other input the full normalization", () => {
  for (let code = 0; code < 0x10000; code += 1) {
    const character = String.fromCharCode(code);
    for (const input of [character, `a${character}b`, `${character} ${character}`, ` ${character}  x `]) {
      assert.equal(normalize(input), normalizeInFull(input), `U+${code.toString(16).padStart(4, "0")} in ${JSON.stringify(input)}`);
    }
  }

  const pieces = ["heat", "hot water", "the tenant’s", "“quoted”", "§ 37.2(r)", "rent – 2019", "A", "É", "é", "e\u0301", "\u0130", "\u03c2", "\u03a3", "\ufb01", "\t", "\n", "  ", "\u00a0", "\u2028", "x", "1", "-", ".", "\u{1D400}"];
  const next = sequence(20261210);
  for (let round = 0; round < 20000; round += 1) {
    let input = "";
    for (let count = Math.floor(next() * 8); count > 0; count -= 1) input += pieces[Math.floor(next() * pieces.length)] + (next() < 0.6 ? " " : "");
    const expected = normalizeInFull(input);
    assert.equal(normalize(input), expected, JSON.stringify(input));
    assert.equal(normalize(expected), expected, `normalizing twice changes ${JSON.stringify(input)}`);
  }
});

const JUDGES = [
  "René Juárez", "Andrew Yick", "Connie Brandon", "Deborah K. Lim", "Dorothy Chou Proudfoot", "Erin E. Katayama",
  "Harrison Nam", "Jeffrey Eckber", "Jill Figg Dayal", "Joseph Koomas", "Michael J. Berg", "Peter Kearns"
];
// A judge is named when the text's lookup key holds the full name, the surname, or the first name and surname, as whole words.
const judgeNameForms = JUDGES.map((judge) => {
  const words = normalizeJudgeLookupKey(judge).split(" ");
  return { judge, forms: [words.join(" "), words.at(-1), `${words[0]} ${words.at(-1)}`] };
});
function judgesNamedByLookupKey(text) {
  const key = ` ${normalizeJudgeLookupKey(text)} `;
  return judgeNameForms.filter(({ forms }) => forms.some((form) => key.includes(` ${form} `))).map(({ judge }) => judge);
}

test("judge names are found in text exactly where the full lookup key holds them", () => {
  const names = ["Lim", "LIM", "lim", "Nam", "Berg", "Juárez", "Jua\u0301rez", "JUAREZ", "Deborah K. Lim", "Deborah Lim", "Erin Katayama", "Proudfoot", "Kearns", "Yick", "Eckber", "Dayal", "Koomas", "Brandon"];
  const before = [
    "", " ", "Judge ", "Hon. ", "ALJ ", "dated ", "/s/ ", "s/", "s", "S", "/S/", "\n/s/ ", "the ", "(", "“", "_", "-", "x", "9", "é", "\u00a0", "—", "’", "pre", "Administrative Law Judge ", "\uff2c",
    // A leading "s" is dropped from the key only at the very start of the text, and an honorific only when written with single spaces.
    " s", "\ns", " /s/", "Judge s", " Judge s", "administrative law judge s", "administrative  law judge s", "hearing\nofficer s", "dated", "ª", "²", "\u200b", "\ufeff", "\u3000", "\u017f"
  ];
  const after = ["", " ", ".", ",", ")", "”", "’s", "_", "-", "s", "it", "e", "1", "é", "\u0301", "\u00a0", "—", "\n", " presiding", "\u2028", "ª", "²", "\u200b"];
  let named = 0;
  for (const name of names) {
    for (const left of before) {
      for (const right of after) {
        for (const text of [`${left}${name}${right}`, `Decision ${left}${name}${right} follows.`, `${left}${name}${right} and Harrison Nam`]) {
          const expected = judgesNamedByLookupKey(text);
          if (expected.length) named += 1;
          assert.deepEqual(extractCanonicalJudgeNamesFromText(text), expected, JSON.stringify(text));
        }
      }
    }
  }
  assert.ok(named > 5000, `only ${named} of the texts name a judge`);

  const words = ["the", "tenant", "name", "limit", "preliminary", "iceberg", "Lim", "Nam", "Berg", "slim", "Slim", "Judge", "dated", "S/", "é", "“", "”", "’", "—", "§", "\n", "\t", "_", "Kearns", "JUÁREZ", "K", "\u212a", "\u0131", "\u017f"];
  const next = sequence(8031);
  for (let round = 0; round < 20000; round += 1) {
    let text = "";
    for (let count = 1 + Math.floor(next() * 7); count > 0; count -= 1) text += words[Math.floor(next() * words.length)] + (next() < 0.7 ? " " : "");
    assert.deepEqual(extractCanonicalJudgeNamesFromText(text), judgesNamedByLookupKey(text), JSON.stringify(text));
  }
});

test("a judge name is canonicalized the same on every call", () => {
  for (let round = 0; round < 3; round += 1) {
    assert.equal(canonicalizeJudgeName("ALJ Harrison Nam"), "Harrison Nam");
    assert.equal(canonicalizeJudgeName("  Erin   Katayama "), "Erin E. Katayama");
    assert.equal(canonicalizeJudgeName("Limited Partnership"), "Limited Partnership");
    assert.equal(canonicalizeJudgeName("unknown"), "unknown");
    assert.equal(canonicalizeJudgeName(""), null);
    assert.equal(canonicalizeJudgeName(null), null);
    assert.equal(canonicalizeJudgeName(undefined), null);
    assert.equal(canonicalizeJudgeName(`${"x".repeat(300)} Lim`), "Deborah K. Lim");
  }
});

test("a judge is inferred per decision from the passages that carry no usable author", () => {
  const row = (documentId, chunkId, authorName, chunkText) => ({ documentId, chunkId, authorName, chunkText });
  const inferred = inferDocumentJudgeNames([
    row("signed", "signed-1", null, "The petition is granted."),
    row("signed", "signed-2", "", "Dated: May 1, 2020\n/s/ Harrison Nam\nAdministrative Law Judge"),
    row("named", "named-1", "Unknown", "This matter was heard by Administrative Law Judge Connie Brandon."),
    row("authored", "authored-1", "Peter Kearns", "Harrison Nam heard the earlier petition."),
    row("two", "two-1", null, "Judge Lim heard the petition."),
    row("two", "two-2", null, "Judge Berg heard the appeal."),
    row("none", "none-1", null, "The landlord shall refund the overpayment.")
  ]);
  assert.deepEqual([...inferred].sort(), [["named", "Connie Brandon"], ["signed", "Harrison Nam"]]);
});

test("the per-request memo computes once per owner, kind, variant and text, within its limits", () => {
  const first = ["first"];
  const second = ["second"];
  const stranger = ["never shared"];
  shareTextMemo([first, second]);
  let calls = 0;
  const count = (value) => () => { calls += 1; return value; };

  assert.equal(memoizedForText(first, "kind", "variant", "text", count(1)), 1);
  assert.equal(memoizedForText(first, "kind", "variant", "text", count(2)), 1);
  assert.equal(calls, 1);
  assert.equal(memoizedForText(first, "kind", "other variant", "text", count(3)), 3);
  assert.equal(memoizedForText(first, "other kind", "variant", "text", count(4)), 4);
  assert.equal(memoizedForText(first, "kind", "variant", "other text", count(5)), 5);
  assert.equal(memoizedForText(second, "kind", "variant", "text", count(6)), 6);
  assert.equal(memoizedForText(first, "kind", "variant", "text", count(7)), 1);
  assert.equal(calls, 5);

  // A falsy result is a result.
  assert.equal(memoizedForText(first, "flag", "", "text", count(false)), false);
  assert.equal(memoizedForText(first, "flag", "", "text", count(true)), false);
  assert.equal(memoizedForText(first, "zero", "", "", count(0)), 0);
  assert.equal(memoizedForText(first, "zero", "", "", count(9)), 0);

  // A result memoized for the same text while another is being computed is kept.
  const outer = memoizedForText(first, "outer", "", "nested", () => memoizedForText(first, "inner", "", "nested", count(10)) + 1);
  assert.equal(outer, 11);
  assert.equal(memoizedForText(first, "inner", "", "nested", count(12)), 10);
  assert.equal(memoizedForText(first, "outer", "", "nested", count(13)), 11);

  // No owner, or an array no request shared: computed on every call.
  calls = 0;
  for (const owner of [undefined, stranger]) {
    assert.equal(memoizedForText(owner, "kind", "variant", "text", count(1)), 1);
    assert.equal(memoizedForText(owner, "kind", "variant", "text", count(2)), 2);
  }
  assert.equal(calls, 4);

  // Long texts are computed on every call.
  const long = "x".repeat(4097);
  assert.equal(memoizedForText(first, "kind", "variant", long, count(1)), 1);
  assert.equal(memoizedForText(first, "kind", "variant", long, count(2)), 2);

  // Once a request has memoized two million characters of text, further texts are computed on every call.
  const owner = [];
  shareTextMemo([owner]);
  for (let index = 0; index < 500; index += 1) memoizedForText(owner, "kind", "", `${index}`.padEnd(4000, "."), count(index));
  assert.equal(memoizedForText(owner, "kind", "", "0".padEnd(4000, "."), count(-1)), 0);
  assert.equal(memoizedForText(owner, "kind", "", "499".padEnd(4000, "."), count(-1)), 499);
  assert.equal(memoizedForText(owner, "kind", "", "late text", count(1)), 1);
  assert.equal(memoizedForText(owner, "kind", "", "late text", count(2)), 2);
});

function searchContext(query) {
  const context = { query, retrievalQuery: query, vectorQuery: query, queryType: "keyword", filters: { approvedOnly: true }, snippetMaxLength: 300 };
  context.derived = buildQueryDerivedContext(context);
  return context;
}

const PASSAGES = [
  "the tenant testified that the heater did not work from november through january and that she notified the landlord in writing",
  "the landlord testified that the boiler was repaired in december and that heat was restored to the unit",
  "water leaked through the window frame in the bedroom whenever it rained and the window sash was rotted",
  "housing services are those services provided by the landlord connected with the use or occupancy of a rental unit",
  "the tenant’s petition alleges a substantial decrease in housing services “without a corresponding reduction in rent”",
  "the rent increase from $1,500.00 to $1,650.00 exceeds the allowable annual increase and is null and void",
  "mold was present on the bathroom window and the bathroom ceiling; the landlord failed to repair the leak",
  "",
  "heater",
  "the heater did not work"
];

test("repeated scoring questions get the answers a first-time computation gives", () => {
  for (const query of ["the tenant testified that the heater did not work", "water leak through window frame", "mold in bathroom window", "rent increase", "heat"]) {
    const memoized = searchContext(query);
    // The same derived context in arrays that no request shared: every answer is computed from scratch.
    const fresh = { ...memoized, derived: undefined };
    fresh.derived = {
      ...memoized.derived,
      normalizedPhraseConceptGroups: memoized.derived.normalizedPhraseConceptGroups.map((group) => [...group]),
      normalizedRetrievalPhraseConceptGroups: memoized.derived.normalizedRetrievalPhraseConceptGroups.map((group) => [...group]),
      normalizedPrimarySignals: [...memoized.derived.normalizedPrimarySignals],
      normalizedSentenceFactualTokens: [...memoized.derived.normalizedSentenceFactualTokens]
    };
    const answers = (context, text, index) => {
      const derived = context.derived;
      const row = { chunkId: `chunk-${index}`, documentId: `document-${index}`, title: "Rent Board case", citation: `T-${index}`, authorName: "", sectionLabel: "Findings of Fact",
        chunkText: text, indexCodesJson: "[]", rulesSectionsJson: "[]", ordinanceSectionsJson: "[]" };
      return {
        coverage: phraseConceptCoverage(context.query, text, { normalizedQuery: derived.normalizedQuery, normalizedGroups: derived.normalizedPhraseConceptGroups, normalizedText: text }),
        retrievalCoverage: phraseConceptCoverage(context.query, text, { normalizedQuery: derived.normalizedRetrievalQuery, normalizedGroups: derived.normalizedRetrievalPhraseConceptGroups, normalizedText: text }),
        signalHits: issueSignalHitCount(text, derived.primarySignals, { normalizedText: text, normalizedSignals: derived.normalizedPrimarySignals }),
        phraseScore: exactMultiWordPhraseScore(context.query, text, { normalizedGroups: derived.normalizedPhraseConceptGroups, normalizedQuery: derived.normalizedQuery, normalizedText: text, phraseTokens: derived.phraseTokens }),
        factualTokens: sentenceFactualTokenMetrics(context.query, text, derived.normalizedSentenceFactualTokens, { normalizedText: text }),
        lexical: lexicalScore(text, context.retrievalQuery, { normalizedGroups: derived.normalizedRetrievalPhraseConceptGroups, terms: derived.retrievalLexicalTokens, normalizedQuery: derived.normalizedRetrievalQuery, normalizedText: text }),
        admitted: rowMatchesQueryGuard(row, context.query, context)
      };
    };
    PASSAGES.forEach((passage, index) => {
      const expected = answers(fresh, passage, index);
      for (let round = 0; round < 3; round += 1) assert.deepEqual(answers(memoized, passage, index), expected, `${query} / ${passage.slice(0, 40)}`);
    });
  }
});

test("a request repeats none of its phrase coverage, and callers get their own copy of it", () => {
  const context = searchContext("mold in bathroom window");
  const groups = context.derived.normalizedPhraseConceptGroups;
  assert.ok(groups.length >= 2);
  const text = "mold was present on the bathroom window";
  const precomputed = { normalizedQuery: context.derived.normalizedQuery, normalizedGroups: groups, normalizedText: text };
  const first = phraseConceptCoverage(context.query, text, precomputed);
  assert.equal(first.matchedCount, first.totalCount);
  first.matchedCount = -1;
  first.exactPhrase = true;
  const kept = groups.splice(0, groups.length, ["zzz"], ["qqq"]);
  // The groups no longer match this text; the same answer shows it was not measured again.
  const second = phraseConceptCoverage(context.query, text, precomputed);
  groups.splice(0, groups.length, ...kept);
  assert.equal(second.matchedCount, second.totalCount);
  assert.equal(second.exactPhrase, false);
  assert.notEqual(second, first);
});

test("term variants are normalized once per term, in the order and number lexical scoring counts them", () => {
  for (const term of ["heater", "Mold", "window", "passthrough", "evict", "", "zzzz"]) {
    const expected = phraseConceptVariantsForToken(term).map((variant) => normalize(variant)).filter(Boolean);
    assert.deepEqual(normalizedPhraseConceptVariantsForToken(term), expected);
    assert.equal(normalizedPhraseConceptVariantsForToken(term), normalizedPhraseConceptVariantsForToken(term));
  }
});
