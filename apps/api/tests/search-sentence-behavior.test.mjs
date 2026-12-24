import test from "node:test";
import assert from "node:assert/strict";
import { loadTs } from "./helpers/load-ts.mjs";
import { memoryD1 } from "./helpers/d1-memory.mjs";
import { createPartitionFixture } from "./helpers/corpus-partitions.mjs";

const { corpusPartitionIndex } = loadTs("src/services/corpus-partitions.ts");
const { search, searchDebug } = loadTs("src/services/search.ts");
const { browseSearch } = loadTs("src/services/search-browse.ts");
const { buildDocumentTextArtifactStatements } = loadTs("src/services/ingest.ts");
const { prepareSentencePlan } = loadTs("src/services/search-fts.ts");
const { buildSentencePlan, passageBoost, passageFit, sentenceSeeds } = loadTs("src/services/search-sentence.ts");
const { buildQueryDerivedContext } = loadTs("src/services/search-query-analysis.ts");
const { STOPWORD_TOKENS } = loadTs("src/services/search-text.ts");
const { regularSearchForms, SHORT_SEARCH_DOMAIN_TOKENS } = loadTs("../../packages/shared/src/index.ts");

const request = query => ({ query, filters: { approvedOnly: false }, corpusMode: "trusted_plus_provisional" });

async function corpus(t, texts, existing) {
  const { sqlite, DB } = existing ?? memoryD1();
  if (!existing) t.after(() => sqlite.close());
  for (const [id, body] of Object.entries(texts)) {
    const sections = [body].flat().map((text, order) => ({
      canonicalKey: order ? "conclusions_of_law" : "findings_of_fact",
      heading: order ? "Conclusions of Law" : "Findings of Fact", order,
      paragraphs: [{ anchor: "p1", order: 0, text }]
    }));
    sqlite.prepare("INSERT INTO documents(id,file_type,jurisdiction,title,citation,source_r2_key,source_link,created_at,updated_at,ingestion_state,ingestion_completed_at,expected_chunk_count) VALUES (?,'decision_docx','Test','Synthetic decision',?,'source','https://example.invalid','now','now','preparing','now',?)")
      .run(id, id, sections.length);
    await DB.batch(buildDocumentTextArtifactStatements({ DB }, { documentId: id, citation: id, sections }).statements);
    sqlite.prepare("UPDATE documents SET ingestion_state='ready',searchable_at='now',published_revision=document_revision WHERE id=?").run(id);
  }
  return { sqlite, env: { DB, VECTOR_NAMESPACE: "test", AI_EMBEDDING_MODEL: "test" } };
}

test("sentence terms ignore filler while retaining legal terms and special lookup paths", async () => {
  for (const token of SHORT_SEARCH_DOMAIN_TOKENS) assert.ok(!STOPWORD_TOKENS.has(token));
  assert.deepEqual(sentenceSeeds("the windows were also broken during some of the repairs").map(t => t.word), ["windows","broken","repairs"]);
  assert.deepEqual(sentenceSeeds("can you get any notice for a new lock").map(t => t.word), ["notice", "lock"]);
  for (const query of ["windows", '"kitchen window"', '"mold" "window"', "T-12345 repair", "Section 37.9(a)(2) notice"]) {
    assert.deepEqual(sentenceSeeds(query), []);
  }
  const query = "does the tenant have to give the required notice";
  const context = buildQueryDerivedContext({ query, retrievalQuery: query, queryType: "keyword", filters: {} });
  assert.equal(context.sentenceStyleReasoningQuery, false);
  const seeds = sentenceSeeds("tenant landlord repair notice reported window broken upstairs cigarette");
  const counts = new Map(seeds.map(({word}, i) => [word, 100 - i * 10]));
  const plan = buildSentencePlan(seeds, { passages: 120, counts });
  assert.equal(plan.terms.length, 8);
  assert.equal(plan.groups.length, 6);
  assert.deepEqual(plan.discovery.map(t => t.word), ["window","broken","upstairs","cigarette"]);
});

test("typed words outrank related words, short gaps beat distant matches, and molding is distinct", () => {
  const plan = buildSentencePlan(sentenceSeeds("bedroom mold"));
  const score = text => passageFit(plan, text).score;
  assert.ok(score("bedroom mold") > score("room mold"));
  assert.ok(score("bedroom mold") > score("bedroom " + "word ".repeat(100) + "mold"));
  assert.equal(score("molding"), 0);
  const move = buildSentencePlan(sentenceSeeds("roommate moved out"));
  assert.equal(passageFit(move, "roommate moving out").complete, true);
  assert.equal(passageFit(move, "roommate moved into the unit").complete, false);
  assert.equal(passageFit(move, "out").score, 0);
  const noise = buildSentencePlan(sentenceSeeds("noise during the day"));
  assert.equal(passageFit(noise, "noise during the day").complete, true);
  assert.equal(passageFit(noise, "three days of noise").complete, false);
  assert.equal(passageFit(noise, "during").score, 0);
  assert.equal(score("bedroom mold"), score("mold " + "word ".repeat(100) + "bedroom mold"));
  assert.equal(passageFit(buildSentencePlan(sentenceSeeds("construction constructor")), "constructor construction").score, 1);
  assert.ok(regularSearchForms("stopped").includes("stop"));
  assert.ok(regularSearchForms("denied").includes("deny"));
  assert.ok(!regularSearchForms("windows").includes("windowses"));
  assert.ok(!regularSearchForms("fix").includes("fixs"));
});

function preferEvidence(query, stronger, ...weaker) {
  const plan = buildSentencePlan(sentenceSeeds(query));
  const score = text => passageFit(plan, text).evidence.boost;
  for (const alternative of weaker) {
    assert.ok(score(stronger) > score(alternative), JSON.stringify({ query, stronger, alternative }));
  }
}

test("bed bug forms count once and need a relationship to the requested location", () => {
  for (const form of ["bed bug", "bed bugs", "bedbug", "bedbugs", "bed-bug", "bed-bugs"]) {
    const query = form + " on the couch";
    const plan = buildSentencePlan(sentenceSeeds(query));
    assert.equal(plan.terms.length, 2);
    assert.equal(passageFit(plan, "bedbugs were found on the couch").complete, true);
    assert.equal(passageFit(plan, "a bed and other bugs on the couch").complete, false);
    assert.equal(passageFit(plan, "bedbugspray for the couch").complete, false);
    for (const account of ["bedbugs were found on the couch", "the couch contained bed bugs",
      "bed-bugs were observed on the couch", "the report of a bedbug infestation in the couch was disputed"]) {
      preferEvidence(query, account, "buy a bed bug couch cover", "the couch was new and bed bugs were reported elsewhere",
        "bedbugs were found in the bedroom. the couch was replaced.");
    }
  }
  assert.equal(buildSentencePlan(sentenceSeeds("bed and bugs on the couch")).compound, undefined);
  assert.equal(buildSentencePlan(sentenceSeeds("bedbug-free couch")).compound, undefined);
});

test("compound searches preserve typed tokens across cursor pages and leave quoted searches literal", async t => {
  const texts = [
    "The mattress contained bedbugs.",
    "Bed bugs were seen on the mattress.",
    "The mattress had bed-bugs.",
    "The landlord recommended a bed bug mattress cover.",
    "The inspector saw bedbugs in another building.",
    "The bed frame and mattress were new."
  ];
  const f = await createPartitionFixture({ passageFor: i => texts[i] ?? "Unrelated petition." });
  t.after(() => f.close());
  for (const form of ["bed bugs", "BEDBUGS", "bed-bug"]) {
    const input = { ...request(form + " in the mattress"), limit: 2 };
    const first = await search(f.env, input);
    assert.ok(first.nextCursor);
    const second = await search(f.env, { ...input, cursor: first.nextCursor });
    const rows = [...first.results, ...second.results];
    assert.deepEqual(new Set(rows.slice(0, 3).map(r => r.documentId)), new Set(f.ids.slice(0, 3)));
    for (const row of rows.slice(0, 3)) {
      assert.deepEqual(row.queryMatch.matched, [...form.toLowerCase().split(" "), "mattress"]);
      assert.deepEqual(row.queryMatch.missing, []);
    }
    assert.ok(!rows.some(row => row.documentId === f.ids[4] || row.documentId === f.ids[5]));
  }
  for (const query of ['"bedbugs" "mattress"', '"bedbugs" mattress']) {
    const results = (await search(f.env, request(query))).results;
    assert.ok(results.some(row => row.documentId === f.ids[0]));
    assert.ok(results.every(row => row.matchedPassage.snippet.includes("bedbugs")));
  }
});

test("standalone search keeps pest-only queries broad and exact quotes literal", async t => {
  const { env } = await corpus(t, {
    pest: "Bedbugs were seen in the kitchen.",
    item: "Bed bugs were discovered on a sofa.",
    joined: "The sofa contained bedbugs.",
    separated: "The bed was replaced. Other bugs were reported."
  });
  for (const query of ["bedbugs", "bed bugs", "bed-bug"]) {
    const results = (await search(env, request(query))).results;
    const ids = results.map(row => row.documentId);
    for (const id of ["pest", "item", "joined"]) assert.ok(ids.includes(id), JSON.stringify({query, ids}));
    assert.ok(!ids.includes("separated"));
  }
  const sofa = await search(env, request("bed bugs on the sofa"));
  assert.ok(sofa.results.some(row => row.documentId === "joined"));
  const exact = await search(env, request('"bed bugs"'));
  assert.deepEqual(exact.results.map(row => row.documentId), ["item"]);
});

test("passages distinguish the source of smoke, missed pickups and a failed appliance", () => {
  preferEvidence("smoke coming into the unit from a neighbor",
    "smoke from the neighboring unit enters the apartment.",
    "smoke from the neighboring unit was never detected in the apartment.");
  preferEvidence("refrigerator broken and food spoiled",
    "the refrigerator did not function properly and caused food to spoil.",
    "the manager offered a claim form for spoiled food. no refrigerator was broken.");
  const spoilage = buildSentencePlan(sentenceSeeds("refrigerator broken and food spoiled"));
  const unrelated = passageFit(spoilage, "the window broke and the wood rotted.");
  assert.equal(unrelated.exact | unrelated.related, 0);
  assert.equal(passageFit(spoilage, "the freezer broke and the food went bad.").related, 1 << 3);
  preferEvidence("trash not picked up in the common areas",
    "the trash in the hallway was not collected. trash was not picked up.",
    "the trash in the hallway was collected. trash was not picked up.",
    "the trash in the hallway was collected and the rent was not collected. trash was not picked up.",
    "the trash in the hallway was collected. the rent was not collected. trash was not picked up.");
});

test("local evidence separates locations, list items and the object of a removal", () => {
  preferEvidence("cracks in the bedroom ceiling", "cracks appeared in the bedroom ceiling.",
    "cracks in the hall; bedroom ceiling stains.",
    "(1) cracks in the hall (2) bedroom ceiling stains.",
    "cracks in the hall. bedroom ceiling stains.");
  preferEvidence("storage locker was removed", "the owner removed the storage locker.",
    "she asked what would happen if the storage locker was removed.",
    "the tenant removed boxes from the storage locker.",
    "a lock on the storage locker was removed.");
  preferEvidence("roommate moved out", "the roommate moved out.", "the roommate moved into the house.");
  preferEvidence("water coming into the garage", "water coming into the garage.",
    "water coming from the garage.");
  preferEvidence("manager refused to replace the carpet", "the manager repeatedly refused to replace the carpet.",
    "the manager asked but the resident refused to replace the carpet.",
    "the resident refused the offer from the manager to replace the carpet.");
});

test("negation qualifies the nearby action, even when the adjudicator rejects the allegation", () => {
  preferEvidence("owner did not refund the fee", "the claim that the owner did not refund the fee was denied.",
    "there was no dispute that the owner refunded the fee.",
    "the owner refunded the fee but did not replace the door.");
  preferEvidence("owner entered without notice", "it was not proven that the owner entered without prior notice.",
    "the owner entered after giving notice.");
  preferEvidence("owner entered without notice", "the owner entered without giving the occupant notice.",
    "the owner entered with notice.");
  preferEvidence("window doesn't close", "the window didn't close.",
    "the door did not close, the window was drafty.",
    "the window would close.");
  preferEvidence("tenant complained about smoke", "the tenant complained about smoke.",
    "the tenant never complained about smoke.");
});

test("a refusal to repair follows the named object, even when the actor and defect are the same", () => {
  const tap = "the kitchen faucet leaked. the owner refused to fix the leak.";
  const skylight = "the skylight leaked. the owner refused to make proper repairs.";
  preferEvidence("owner refused to fix the leaking skylight", skylight, tap,
    "the owner refused to show a report. the skylight leaked.",
    "the skylight leaked. the owner refused to fix a cabinet.");
  preferEvidence("owner refused to repair a leaking faucet", tap, skylight);
  preferEvidence("owner refused to repair a leaking faucet",
    "the leaking faucet has not been repaired.", "the leaking faucet has now been repaired.");
  const plan = buildSentencePlan(sentenceSeeds("owner refused to repair a leaking faucet"));
  const score = text => passageFit(plan, text).evidence.boost;
  assert.ok(score("the owner did not repair the leaking faucet.") > score("the owner agreed to repair the leaking faucet."));
  assert.equal(score("the tenant did not repair the leaking faucet."), score("the tenant did repair the leaking faucet."));
  assert.equal(score("no reason not to repair the leaking faucet."), score("an agreement to repair the leaking faucet."));
  for (const query of ["owner agreed to repair a leaking faucet", "owner refused to fix the roof and the faucet"]) {
    assert.ok(sentenceSeeds(query).every(seed => !seed.repairTarget));
  }
});

test("refuse collection does not count as evidence of a refusal", () => {
  const plan = buildSentencePlan(sentenceSeeds("owner refused to allow access"));
  const fit = text => passageFit(plan, text);
  const noun = fit("refuse collection. the owner did allow access.");
  const verb = fit("refuse the request. the owner did allow access.");
  assert.equal(noun.exact, verb.exact);
  assert.ok(noun.evidence.boost < verb.evidence.boost);
  assert.equal(fit("refuse collection. the owner refused to allow access.").evidence.boost,
    fit("trash collection. the owner refused to allow access.").evidence.boost);
});

test("a passive change only earns extra credit with the requested direction of movement", () => {
  for (const [wanted, reverse] of [["in", "out"], ["out", "in"]]) {
    const plan = buildSentencePlan(sentenceSeeds("occupant moved " + wanted + " and the fee was increased"));
    const plain = buildSentencePlan(sentenceSeeds("occupant moved " + wanted + " and the fee increased"));
    const score = text => passageFit(plan, text).evidence.boost;
    const event = "the fee was increased when the occupant moved ";
    assert.equal(score(event + reverse), passageFit(plain, event + reverse).evidence.boost);
    assert.ok(score(event + wanted) > passageFit(plain, event + wanted).evidence.boost);
    assert.ok(score(event + wanted) > score(event + reverse));
    assert.equal(score(event + reverse), score(event + "away"));
    assert.ok(score(event + wanted) > score("the fee was increased. the occupant moved " + wanted));
  }
});

test("the short excerpt keeps a move and a change together, even if a later sentence reverses the change", async t => {
  const { env } = await corpus(t, {
    change: "A resident moved out in March. With a roommate missing, the manager increased the monthly rent. " +
      "The parties exchanged letters. ".repeat(11) + "A replacement roommate arrived and the rent increase was rescinded."
  });
  const { results } = await search(env, { ...request("roommate moved out and rent was increased"), snippetMaxLength: 1200 });
  assert.match(results[0].matchedPassage.snippet, /moved out.*increased the monthly rent/);
  assert.match(results[0].snippet, /rent increase was rescinded/);
});

test("an implicit refusal keeps the earlier defect visible alongside the actor", async t => {
  const { env } = await corpus(t, {
    refusal: "The skylight leaked during the storm. " + "Several letters followed. ".repeat(12) +
      "After checking the leaking area, the owner refused to make repairs. The skylight was replaced much later."
  });
  const { results } = await search(env, { ...request("owner refused to fix the leaking skylight"), snippetMaxLength: 1200 });
  assert.match(results[0].matchedPassage.snippet, /skylight leaked.*owner refused to make repairs/);
  assert.match(results[0].snippet, /replaced much later/);
});

test("only the same subject can share the negation across coordinated verbs", () => {
  const query = "door does not close and lets in noise";
  for (const negative of ["did not", "doesn't"]) {
    preferEvidence(query, "the door " + negative + " fit or close and lets in noise.",
      "the door can open or close and lets in noise.",
      "she did not open the door which opens and closes and lets in noise.",
      "the door did not fit but closes and lets in noise.",
      "the door is fine. the window did not fit or close and lets in noise.");
  }
  const plan = buildSentencePlan(sentenceSeeds(query));
  const score = text => passageFit(plan, text).evidence.boost;
  assert.equal(score("the window did not fit or close and lets in noise."),
    score("the window had a secure close and lets in noise."));
});

test("a negated phrasal verb stays together in the short excerpt when another match is distant", async t => {
  const query = "bags not picked up in the courtyard";
  preferEvidence(query, "the crew will not pick up the bags.", "the crew will not pick at the bags.");
  const text = "Earlier events. ".repeat(10) + "The crew will not pick up the bags. " +
    "word ".repeat(48) + "courtyard inspection. " + "Later events. ".repeat(12);
  const { env } = await corpus(t, { incident: text, rule: "The courtyard must be free of bags." });
  const response = await search(env, { ...request(query), snippetMaxLength: 1200 });
  assert.equal(response.rankingVersion, "search-ranking-m08-v1-sentence-v11");
  const first = response.results[0];
  assert.equal(first.documentId, "incident");
  assert.ok(response.results.some(r => r.documentId === "rule"));
  assert.ok(first.matchedPassage.snippet.length <= 270);
  for (const excerpt of [first.snippet, first.matchedPassage.snippet]) {
    assert.match(excerpt, /not pick up the bags/);
    assert.match(excerpt, /courtyard/);
  }
  assert.equal(first.chunkId, first.matchedPassage.chunkId);
  assert.ok(!first.queryMatch.matched.includes("up"));
});

test("durations require a nearby subject and the correct number immediately before the unit", () => {
  for (const count of ["two","2"]) {
    const query = "dryer not working for " + count + " months";
    for (const value of ["two","2"]) {
      preferEvidence(query, "the dryer was not working for " + value + " months.",
        "two dryers were not working. the amount per month was disputed.",
        "the dryer was not working for 12 months.",
        "the dryer was not working for 1.2 months.",
        "the dryer was not working. the lift was not working for two months.");
    }
  }
  preferEvidence("no heat for three days", "there was no heat for 3 days.", "there was no heat for 13 days.");
  const plan = buildSentencePlan(sentenceSeeds("heat for two weeks and water for three days"));
  assert.equal(plan.duration, undefined);
});

test("a change of state belongs to the named subject, including alternate wording and rejected claims", () => {
  for (const evidence of [
    "the bedroom radiator stopped working in december.",
    "the claim that the bedroom radiator did not work was dismissed."
  ]) {
    preferEvidence("bedroom radiator stopped working", evidence,
      "the bedroom radiator was fine. the hall radiator stopped working.",
      "they agreed to stop using the bedroom radiator while work continued.");
  }
  preferEvidence("manager replaced the mailbox without giving the resident a key",
    "the manager replaced the mailbox and did not give the resident a key.",
    "the resident replaced the mailbox without giving the manager a key.",
    "the manager replaced the mailbox and gave the resident a key.");
});

test("opposite directions of a repeated verb both matter, and so does who moved", () => {
  preferEvidence("owner moved in after resident moved out",
    "the resident moved out in november and the owner moved in the following month.",
    "the owner complained after the resident moved in.",
    "the owner moved out and the resident moved in.");
  preferEvidence("resident moved out before owner moved in",
    "the resident moved out before the owner moved in.",
    "the owner moved out before the resident moved in.");
});

test("the selected occurrence drives both excerpts and keeps numeric equivalents and source anchors together", async t => {
  const { env } = await corpus(t, {
    supported: "The dryer was working. " + "They filed a report. ".repeat(20) +
      "The dryer was not working for 2 months. " + "An inspection followed. ".repeat(20),
    unrelated: "Two dryers were working. The monthly payment was due each month."
  });
  const rows = (await search(env, { ...request("dryer not working for two months"), snippetMaxLength:1200 })).results;
  assert.equal(rows[0].documentId, "supported");
  assert.ok(rows.some(row => row.documentId === "unrelated"));
  assert.deepEqual(rows[0].queryMatch, { matched:["dryer","working","two","months"], viaSynonym:[], missing:[] });
  for (const text of [rows[0].snippet, rows[0].matchedPassage.snippet]) assert.match(text, /dryer was not working for 2 months/);
  assert.ok(rows[0].matchedPassage.snippet.length <= 270);
  assert.equal(rows[0].chunkId, rows[0].matchedPassage.chunkId);
});

test("rarity comes from indexed rows, with equal credit on missing or failed vocabulary reads", async t => {
  const { env } = await corpus(t, { a:"A cigarette was found.", b:"The unit was locked.", c:"This unit was empty.", d:"The unit was painted." });
  const query = "cigarette unit";
  const plan = await prepareSentencePlan(env, query);
  assert.ok(passageFit(plan, "cigarette").score > passageFit(plan, "unit").score);
  for (const fallback of [
    { ...env, SEARCH_CAPABILITIES: { vocabulary: false } },
    { ...env, DB: { prepare() { throw Error("unavailable"); } } }
  ]) {
    const equal = await prepareSentencePlan(fallback, query);
    assert.equal(passageFit(equal, "cigarette").score, passageFit(equal, "unit").score);
  }
  const prepare = env.DB.prepare;
  env.DB.prepare = sql => {
    if (sql.includes("json_group_object(term, doc)")) throw Error("unavailable");
    return prepare(sql);
  };
  assert.ok((await search(env, request(query))).results.length);
});

test("inflected words retrieve other forms through word FTS", async t => {
  const { env } = await corpus(t, { a:"The owners refuse entry.", b:"The owners are refusing entry." });
  const rows = (await search(env, request("refused entry"))).results;
  assert.deepEqual(rows.map(r => r.documentId).sort(), ["a","b"]);
  for (const row of rows) assert.deepEqual(row.queryMatch.matched, ["refused", "entry"]);
});

test("one passage beats stronger scattered evidence, and previews keep its anchor and both display lengths", async t => {
  const { env } = await corpus(t, {
    a:["A notice was sent. ".repeat(24) + "Mold was visible on the kitchen window. " + "A reply was received. ".repeat(22),
      "The request for a reduction in rent for loss of housing services was granted."],
    b:["Mold covered the walls and the windows.", "Mold on windows is a loss of housing services. The tenant was granted a rent reduction for the broken windows."],
    c:"The new kitchen window molding was replaced."
  });
  const rows = (await searchDebug(env, { ...request("mold in the kitchen windows"), queryType:"keyword", snippetMaxLength:1200 })).results;
  assert.equal(rows[0].documentId, "a");
  assert.ok(rows.some(row => row.documentId === "b"));
  assert.deepEqual(rows[0].queryMatch, { matched:["mold","kitchen","windows"], viaSynonym:[], missing:[] });
  assert.deepEqual(rows.find(row => row.documentId === "b").queryMatch.missing, ["kitchen"]);
  assert.ok(rows[0].diagnostics.why.some(reason => reason.startsWith("query_fit:")));
  assert.ok(rows[0].matchedPassage.snippet.length <= 270);
  for (const text of [rows[0].snippet, rows[0].matchedPassage.snippet]) assert.match(text, /Mold was visible on the kitchen window/);
  for (const key of ["chunkId","sectionLabel","paragraphAnchor","citationAnchor"]) assert.equal(rows[0][key],rows[0].matchedPassage[key]);
  assert.ok(rows[0].primaryAuthorityPassage);
  const one = await search(env,request("mold"));
  assert.ok(one.total > 0 && one.results.every(row => !row.queryMatch));
  const phrase = await search(env, request('"kitchen window"'));
  assert.ok(phrase.total > 0 && phrase.results.every(row => /kitchen window\b/i.test(row.snippet)));
});

test("missing query terms survive pagination without being written to the snapshot", async t => {
  const { env,sqlite } = await corpus(t, { a:"The kitchen window was repaired.", b:"The kitchen window was cleaned." });
  const input = { ...request("kitchen window privateabsentword"), limit:1 };
  const first = await search(env,input);
  assert.ok(first.nextCursor);
  assert.doesNotMatch(sqlite.prepare("SELECT payload_json FROM search_sessions").get().payload_json,/privateabsentword/);
  const next = await search(env,{...input,cursor:first.nextCursor});
  assert.deepEqual(next.results[0].queryMatch.missing,["privateabsentword"]);
  assert.deepEqual(next.results[0].queryMatch,first.results[0].queryMatch);
});

test("mixed phrases are mandatory, preserve punctuation and stop words, and commute with ordinary terms", async t => {
  const { env } = await corpus(t, {
    a:"The tenant saw mold near the kitchen, window frame and door.",
    b:"The kitchen window required replacement.",
    c:"Mold was present near the kitchen and the window.",
    d:"Mold on the kitchen windowsill."
  });
  const run = async query => (await search(env, request(query))).results;
  const first = await run('mold "kitchen window"');
  assert.deepEqual(first.map(r => r.documentId), ["a","b"]);
  assert.deepEqual(await run('“kitchen window” mold'), first);
  assert.deepEqual(await run('mold "kitchen window" "required replacement"').then(rows => rows.map(r => r.documentId)), ["b"]);
  assert.deepEqual(await run('mold "the missing window"'), []);
  for (const row of first) assert.match(row.snippet,/kitchen,? window/i);
});

test("section references preserve quotes and distinguish prose decimals from citations", () => {
  const { requiredSearchPhrases } = loadTs("src/services/search-text.ts");
  for (const query of ["37.9", "Sec. 37.9", "§ 37.9", "Rule 6.15C", "1942.4", "section 1942.4"]) {
    assert.equal(requiredSearchPhrases(query)?.whole, true, query);
  }
  for (const query of ["rent increased 2.5%", "paid $2,500.00", "rent $37.9", "1.2 months",
    "12.01.2026", "section 8 eviction", "section 37.9(a)(12345)", "abc37.9(a)(2)", "37.9(a)(2)abc"]) {
    assert.equal(requiredSearchPhrases(query), undefined, query);
  }
  const list = requiredSearchPhrases("Sections 37.2 and 37.9");
  assert.deepEqual(list.spans, ["37.2", "37.9"]);
  assert.equal(list.fts, 'chunk_text : "37 2" AND chunk_text : "37 9"');
  assert.deepEqual(requiredSearchPhrases("§ 37.9(a)(2) and 1.5%").spans, ["37.9(a)(2)"]);
  assert.deepEqual(requiredSearchPhrases('"Section 37.9(a)(2)"').spans, ["Section 37.9(a)(2)"]);
  assert.deepEqual(requiredSearchPhrases('“written notice” under section 37.9(a)(2)').spans, ["written notice", "37.9(a)(2)"]);
  assert.equal(requiredSearchPhrases("Section 37.9(a)(2)", false), undefined);
  assert.equal(requiredSearchPhrases('"T240123"').citation, "t240123");
});


test("dotted section references require the full sequence in the matched passage", async t => {
  const f = await createPartitionFixture({ passageFor: i => {
    if (i === 0) return "The landlord gave written notice under Section 37.9(a)(2) and Rule 6.15C.";
    if (i === 7) return "The decision applies § 37.9 (a) (2) to this petition.";
    if (i === 8) return "Section 37.9(a)(20) and Rule 6.15C concern a different matter.";
    if (i === 9) return "Section 37.9(b)(2) mentions written notice.";
    return "Section 37.9(a)(11) applies to this unit.";
  } });
  t.after(() => f.close());
  const ids = response => response.results.map(row => row.documentId).sort();
  const both = [f.ids[0], f.ids[7]].sort();
  for (const run of [search, searchDebug, browseSearch]) {
    const query = "section 37.9(a)(2)";
    const response = await run(f.env, request(query));
    assert.equal(response.query, query);
    assert.deepEqual(ids(response), both);
    if (run !== browseSearch) {
      for (const row of response.results) assert.match(row.snippet, /37\.9\s*\(a\)\s*\(2\)/);
    }
    for (const variant of ["37.9(a)(2)", "§37.9(a)(2)", "Sec. 37.9 (a) (2)"]) {
      assert.deepEqual(ids(await run(f.env, request(variant))), both, variant);
    }
    const topical = await run(f.env, request("notice under SECTION 37.9(a)(2)"));
    assert.deepEqual(ids(topical), ids(await run(f.env, request('notice under "37.9(a)(2)"'))));
    assert.ok(ids(topical).includes(f.ids[0]) && ids(topical).every(id => both.includes(id)));
    for (const variant of ['"written notice" section 37.9(a)(2)', '“Section 37.9(a)(2)”', "37.9(a)(2) and Rule 6.15C"]) {
      assert.deepEqual(ids(await run(f.env, request(variant))), [f.ids[0]], variant);
    }
    assert.equal((await run(f.env, request("section 37.9(a)(99)"))).total, 0);
    assert.equal((await run(f.env, { query })).total, 0);
    const filtered = await run(f.env, { ...request(query), filters: { approvedOnly: false, documentIds: [f.ids[7], f.ids[8]] } });
    assert.deepEqual(ids(filtered), [f.ids[7]]);
  }
  const input = { ...request("section 37.9(a)(2)"), limit: 1 };
  const page = await search(f.env, input);
  assert.ok(page.nextCursor);
  const next = await search(f.env, { ...input, cursor: page.nextCursor });
  assert.deepEqual([...ids(page), ...ids(next)].sort(), both);
  await assert.rejects(search(f.env, { ...input, query: "37.9(a)(11)", cursor: page.nextCursor }));
});

test("a section reference cannot be satisfied by a different passage in the same decision", async t => {
  const { env } = await corpus(t, {
    split: ["The court considered section 37.9(a)(2).", "Written notice was required by section 37.9(a)(11)."],
    together: "Written notice was required by section 37.9(a)(2).",
    other: "Section 37.9(a)(12) also discusses written notice."
  });
  const results = await search(env, request('section 37.9(a)(2) "written notice"'));
  assert.deepEqual(results.results.map(row => row.documentId), ["together"]);
  assert.match(results.results[0].snippet, /37\.9\(a\)\(2\)/);
});


test("partitioned keyword spelling retries once across the whole corpus and keeps the original session", async t => {
  const f = await createPartitionFixture({ passageFor: i => i === 31
    ? "The record names a witness named Tennant."
    : i < 2 ? "The tenant described a habitability problem." : "Unrelated testimony." });
  t.after(() => f.close());
  const typo = request("habitibility");
  const correct = request("habitability");
  const expected = await search(f.env, correct);
  assert.equal(expected.total, 2);
  const corrections = [];
  const env = { ...f.env, TELEMETRY: {
    stage(name, details) { if (name === "zero_hit_spell_correction") corrections.push(details); },
    search() {}
  } };
  const first = await search(env, { ...typo, limit: 1 });
  assert.equal(first.query, typo.query);
  assert.equal(first.total, expected.total);
  assert.ok(first.nextCursor);
  const second = await search(env, { ...typo, limit: 1, cursor: first.nextCursor });
  assert.deepEqual(corrections, [{}]);
  // Stored pages omit optional undefined fields when serialized. Compare the wire responses.
  const wire = rows => JSON.parse(JSON.stringify(rows));
  assert.deepEqual(wire([...first.results, ...second.results]), wire(expected.results));
  await assert.rejects(search(f.env, { ...correct, limit: 1, cursor: first.nextCursor }));
  const debug = await searchDebug(f.env, typo);
  assert.deepEqual(debug.results.map(row => row.documentId), expected.results.map(row => row.documentId));

  const filtered = await search(f.env, { ...typo, filters: { approvedOnly: false, documentIds: [f.ids[1]] } });
  assert.deepEqual(filtered.results.map(row => row.documentId), [f.ids[1]]);
  assert.equal((await search(f.env, { query: typo.query })).total, 0);
  corrections.length = 0;
  const literal = await search(env, request("tennant"));
  assert.deepEqual(literal.results.map(row => row.documentId), [f.ids[31]]);
  for (const query of ['"habitibility"', 'tenant "habitibility"', '“habitibility”', "zzzxq"]) {
    assert.equal((await search(env, request(query))).total, 0);
  }
  assert.equal((await searchDebug(env, { ...typo, queryType: "exact_phrase" })).total, 0);
  assert.deepEqual(corrections, []);
  const { newSearchWorkBudget } = loadTs("src/services/search-work-budget.ts");
  const budget = newSearchWorkBudget(f.env);
  assert.ok(budget.claimCorrection());
  assert.equal((await search({ ...f.env, SEARCH_WORK_BUDGET: budget }, typo)).total, 0);
});

test("identical evidence gets identical scores across partitions and both ranked search and browse enforce mixed quotes", async t => {
  const f = await createPartitionFixture({ passageFor: i => i === 0 || i === 7
    ? "A cigarette was discovered in the kitchen window of the unit."
    : i === 1 ? "The kitchen window was repaired." : "Cigarette smoke was present in the unit." });
  t.after(() => f.close());
  for (const query of ["the were during out some also than", "were some of the windowsillsthatdonotexist"]) {
    assert.equal((await search(f.env, request(query))).total, 0);
  }
  const results = (await search(f.env, request("cigarette kitchen window unit"))).results;
  const left = results.find(r => r.documentId === f.ids[0]);
  const right = results.find(r => r.documentId === f.ids[7]);
  assert.ok(left?.queryMatch && right?.queryMatch);
  assert.equal(left.score,right.score);
  for (const run of [search,browseSearch]) {
    for (const query of ['"cigarette" "kitchen window"', '“kitchen window” and “cigarette”']) {
      const both = await run(f.env, request(query));
      assert.deepEqual(both.results.map(r => r.documentId).sort(), [f.ids[0], f.ids[7]].sort());
    }
    assert.equal((await run(f.env, request('"cigarette kitchen window unit"'))).total, 0);
    const first = (await run(f.env, request('cigarette "kitchen window"'))).results;
    assert.deepEqual(first.map(r => r.documentId).sort(),[f.ids[0],f.ids[1],f.ids[7]].sort());
    assert.deepEqual((await run(f.env, request('"kitchen window" cigarette'))).results, first);
    assert.equal((await run(f.env, request('cigarette "missing phrase"'))).total,0);
  }
});

test("a long full match survives a shard crowded with short partial matches", async t => {
  const fixture = await createPartitionFixture({
    passageFor: i => i ? "Unrelated petition." : "Unrelated testimony. ".repeat(50) + "Mold covered the kitchen window."
  });
  t.after(() => fixture.close());
  const distractors = {};
  for (let n = 0; Object.keys(distractors).length < 45; n++) {
    const id = "partial-" + n;
    if (await corpusPartitionIndex(id) === 0) distractors[id] = "Mold on the window. Mold on the window.";
  }
  const shard = fixture.stores[0];
  await corpus(t, distractors, shard);
  const manifest = JSON.parse(fixture.env.CORPUS_PARTITIONS_JSON);
  manifest.documents += 45;
  manifest.publishedDocuments += 45;
  const part = manifest.partitions[0];
  part.documents += 45;
  part.publishedDocuments += 45;
  part.revision = shard.sqlite.prepare("SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1").get().revision;
  fixture.env.CORPUS_PARTITIONS_JSON = JSON.stringify(manifest);
  const ranked = await search(fixture.env, request("mold in the kitchen windows"));
  assert.equal(ranked.results[0].documentId, fixture.ids[0]);
  assert.ok(ranked.total > 1 && ranked.total <= 40);
});

async function addPartitionPassages(t, f, passages) {
  const batches = passages.map(() => ({}));
  for (let n = 0, remaining = passages.reduce((sum, rows) => sum + rows.length, 0); remaining; n++) {
    const id = "early-hit-" + n;
    const index = await corpusPartitionIndex(id);
    const batch = batches[index];
    if (!batch) continue;
    const position = Object.keys(batch).length;
    if (position < passages[index].length) {
      batch[id] = passages[index][position];
      remaining--;
    }
  }
  const manifest = JSON.parse(f.env.CORPUS_PARTITIONS_JSON);
  for (const [i, texts] of batches.entries()) {
    const store = f.stores[i];
    await corpus(t, texts, store);
    const part = manifest.partitions[i];
    const count = Object.keys(texts).length;
    part.documents += count;
    part.publishedDocuments += count;
    manifest.documents += count;
    manifest.publishedDocuments += count;
    part.revision = store.sqlite.prepare("SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1").get().revision;
  }
  f.env.CORPUS_PARTITIONS_JSON = JSON.stringify(manifest);
  return batches.map(Object.keys);
}

test("short excerpts keep the reader's evidence scores, order and links across pages", async t => {
  const query = "mold in the kitchen windows";
  const opening = "Mold in the kitchen windows. ";
  const hearing = "The parties attended a hearing on the petition. ".repeat(10);
  const notice = "The tenant notified the landlord but the landlord failed to repair the mold.";
  const late = opening + hearing + notice;
  const early = opening + notice + " " + hearing;
  const order = opening + "The petition was granted.";
  // Two decisions surface the notice in a supporting fact, two in the authority itself.
  const texts = [[late, order], [early, order], late, early];
  const single = await corpus(t, { a: texts[0], b: texts[1], c: late, d: early });
  const f = await createPartitionFixture({ passageFor: () => "Unrelated testimony." });
  t.after(() => f.close());
  const [ids] = await addPartitionPassages(t, f, [texts]);
  const identity = row => [
    row.documentId, row.score, row.chunkId, row.paragraphAnchor, row.citation,
    row.primaryAuthorityPassage?.chunkId, row.supportingFactPassage?.chunkId
  ];
  for (const [env, lateFact, lateAuthority] of [[single.env, "a", "c"], [f.env, ids[0], ids[2]]]) {
    const input = { ...request(query), limit: 2 };
    const collect = async options => {
      const first = await search(env, options);
      assert.equal(first.total, 4);
      assert.ok(first.nextCursor);
      const second = await search(env, { ...options, cursor: first.nextCursor });
      assert.equal(second.hasMore, false);
      return [...first.results, ...second.results];
    };
    const reader = await collect({ ...input, snippetMaxLength: 1200 });
    const passages = rows => [
      rows.find(r => r.documentId === lateFact).supportingFactPassage.snippet,
      rows.find(r => r.documentId === lateAuthority).primaryAuthorityPassage.snippet
    ];
    for (const text of passages(reader)) assert.match(text, /failed to repair/);
    for (const limit of [120, 260, 360]) {
      const rows = await collect(limit === 260 ? input : { ...input, snippetMaxLength: limit });
      assert.deepEqual(rows.map(identity), reader.map(identity));
      for (const text of passages(rows)) {
        assert.match(text, /kitchen windows/);
        assert.doesNotMatch(text, /failed to repair/);
        assert.ok(text.length <= limit);
      }
    }
    const scoped = { ...input, filters: { ...input.filters, documentIds: [lateFact, lateAuthority] } };
    const short = await search(env, scoped);
    const full = await search(env, { ...scoped, snippetMaxLength: 1200 });
    assert.equal(short.total, 2);
    assert.deepEqual(short.results.map(identity), full.results.map(identity));
  }
});

function observeDiscovery(f, observe) {
  for (const [index, { DB }] of f.stores.entries()) {
    const prepare = DB.prepare;
    DB.prepare = sql => {
      const stmt = prepare(sql);
      if (!sql.includes("strict_hits")) return stmt;
      const all = stmt.all;
      stmt.all = async function () {
        const response = await all.call(this);
        observe(index, response.results, sql, this.args);
        return response;
      };
      return stmt;
    };
  }
}

test("partition debug keeps internal candidates separate from the caller's eight-document limit", async t => {
  const f = await createPartitionFixture({ passageFor: () => "Unrelated petition." });
  t.after(() => f.close());
  const [ids] = await addPartitionPassages(t, f, [Array(10).fill("Mold on a kitchen window.")]);
  const input = request("mold kitchen window");
  const reader = await search(f.env, input);
  assert.equal(reader.total, 10);
  const debug = await searchDebug(f.env, { ...input, queryType: "keyword" });
  assert.deepEqual(debug.filters, input.filters);
  assert.deepEqual(debug.results.map(row => row.documentId), reader.results.map(row => row.documentId));
  assert.ok(debug.results.every(row => row.diagnostics));

  const filters = { ...input.filters, documentIds: ids.slice(0, 8) };
  const scoped = await searchDebug(f.env, { ...input, filters });
  assert.deepEqual(scoped.filters, filters);
  assert.deepEqual(scoped.results.map(row => row.documentId).sort(), [...filters.documentIds].sort());
  await assert.rejects(searchDebug(f.env, { ...input, filters: { documentIds: ids.slice(0, 9) } }),
    error => error.issues?.some(issue => issue.code === "too_big" && issue.path.join(".") === "filters.documentIds"));
});

test("one short of the global cutoff, recover related and broad matches from a deferred partition", async t => {
  const f = await createPartitionFixture({ passageFor: i => i < 2 ? "Mold." : "Unrelated petition." });
  t.after(() => f.close());
  const full = "Mold on a kitchen window.";
  const [first] = await addPartitionPassages(t, f, [
    [...Array(13).fill(full), "Mold on the kitchen wall."],
    // Fourteen matching passages, but only seven decisions. Fetch weaker
    // hits immediately instead of scheduling a second pass here.
    Array.from({ length: 7 }, () => [full, "The kitchen window showed mold."]),
    // 13 + 7 + 49 + 90 + 40 = 199 distinct all-word decisions.
    ...Array.from({ length: 7 }, () => Array(7).fill(full)),
    ...Array.from({ length: 15 }, () => Array(6).fill(full)),
    ...Array.from({ length: 8 }, () => Array(5).fill(full))
  ]);
  const calls = f.stores.map(() => []);
  let failRefill = false;
  observeDiscovery(f, (index, rows) => {
    calls[index].push(rows);
    if (failRefill && index === 0 && calls[0].length === 2) throw new Error("refill failed");
  });
  const input = { ...request("mold kitchen window"), limit: 100, filters: { approvedOnly: false, jurisdiction: "Test" } };
  const ranked = await search(f.env, input);
  assert.deepEqual(calls[0].map(rows => rows.length), [13, 15]);
  const [initial, refilled] = calls[0];
  assert.ok(initial.every(row => row.lane === 0));
  assert.deepEqual(refilled.slice(0, 13), initial);
  assert.equal(refilled[13].documentId, first.at(-1));
  assert.equal(refilled[13].lane, 1);
  assert.equal(refilled[14].documentId, f.ids[0]);
  assert.equal(refilled[14].lane, null);
  assert.equal(calls[1].length, 1);
  assert.equal(calls[1][0].length, 8);
  // Seven matches per partition are too close to the cutoff to defer.
  assert.equal(calls[8].length, 1);
  assert.equal(ranked.total, 200);
  const second = await search(f.env, { ...input, cursor: ranked.nextCursor });
  const ids = [...ranked.results, ...second.results].map(row => row.documentId);
  assert.equal(new Set(ids).size, 200);
  assert.ok(ids.includes(first.at(-1)));
  assert.ok(!ids.includes(f.ids[0]));
  calls[0].length = 0;
  failRefill = true;
  await assert.rejects(search(f.env, input), /refill failed/);
});

test("a full candidate pool skips only weaker matches and still checks the last partition", async t => {
  const f = await createPartitionFixture({
    passageFor: i => i === 31 ? "Mold kitchen window." : "Mold in the kitchen."
  });
  t.after(() => f.close());
  // Even with five workers still busy, at least ten 20-hit partitions
  // have finished before the last one starts.
  await addPartitionPassages(t, f, Array.from({ length: 16 }, (_, i) =>
    Array(i === 6 ? 7 : 20).fill("Mold on a kitchen window.")));
  const calls = [];
  observeDiscovery(f, (index, rows, sql, args) => {
    calls.push({ index, rows, broad: sql.includes("search_metadata_substrings"), topical: args.at(-2) !== 0 });
  });
  for (const [query, broad, topical] of [
    ["mold kitchen window", false, false],
    ["mold kitchen missingterm", false, true],
    ["mold missingterm otherabsent", true, true]
  ]) {
    calls.length = 0;
    await search(f.env, request(query));
    assert.equal(calls.length, 32);
    const last = calls.find(call => call.index === 31);
    assert.deepEqual([last.broad, last.topical], [broad, topical]);
    if (!topical) {
      // After a strong start, seven decisions suffice to defer the
      // substring lookups even though the global pool is still open.
      for (const [index, expected] of [[0, 20], [6, 7]]) {
        const { rows } = calls.find(call => call.index === index);
        assert.equal(rows.length, expected);
        assert.ok(rows.every(row => row.lane === 0));
      }
    }
  }
  const ranked = await search(f.env, request("mold kitchen window"));
  assert.equal(ranked.total, 200);
  assert.ok(ranked.results.some(row => row.documentId === f.ids[31]));
  f.stores[31].sqlite.exec("UPDATE search_phrase_build SET phase='retrieval'");
  await assert.rejects(search(f.env, request("mold kitchen window")), /maintenance is incomplete/);
});

test("distant hits remain visible in a short passage preview", async t => {
  const { env } = await corpus(t, { a: "Mold here. " + "Unrelated testimony. ".repeat(35) + "A kitchen window." });
  const [top] = (await search(env, { ...request("mold kitchen windows"), snippetMaxLength: 1200 })).results;
  assert.match(top.matchedPassage.snippet, /Mold.*….*kitchen window/);
  assert.ok(top.matchedPassage.snippet.length <= 270);
  assert.ok(top.snippet.length > top.matchedPassage.snippet.length);
});


test("a single quoted citation matches the entire visible identifier within the requested scope", async t => {
  const f = await createPartitionFixture();
  t.after(() => f.close());
  // The fixture has Test-1 and Test-10 through Test-19. No body includes its citation.
  for (const run of [search, browseSearch]) {
    const input = request('“TEST-1”');
    const found = await run(f.env, input);
    assert.deepEqual(found.results.map(row => row.documentId), [f.ids[1]]);
    assert.equal(found.results[0].citation, "Test-1");
    const scoped = ids => run(f.env, { ...input, filters: { ...input.filters, documentIds: ids } });
    assert.equal((await scoped([f.ids[1]])).total, 1);
    assert.equal((await scoped([f.ids[10]])).total, 0);
    for (const query of ['"Test-100"', '"Test 1"', '"Test-1" tenant', '"Test-1" "tenant"', '"Synthetic possession 1"']) {
      assert.equal((await run(f.env, request(query))).total, 0);
    }
  }
});

test("quoted identifiers also retain literal passage matches and never invent a matching passage", async t => {
  const { env } = await corpus(t, {
    "A123456-order": "A decision on repairs.",
    "A123456-order-copy": "Another decision on repairs.",
    b: "The decision cited A123456-order on repairs.",
    C123456: "A decision on rent.",
    "rent-control": "An unrelated decision."
  });
  const query = '"A123456-order"';
  const found = await searchDebug(env, { ...request(query), queryType: "keyword" });
  assert.equal(found.query, query);
  assert.equal(found.queryType, "exact_phrase");
  assert.deepEqual(found.results.map(row => row.documentId).sort(), ["A123456-order", "b"]);
  const citation = found.results.find(row => row.documentId === "A123456-order");
  assert.equal(citation.queryMatch, undefined);
  assert.doesNotMatch(citation.snippet, /A123456-order/i);
  assert.match(found.results.find(row => row.documentId === "b").snippet, /A123456-order/i);
  assert.equal((await search(env, request('"C123456"'))).total, 1);
  assert.equal((await search(env, request('"rent-control"'))).total, 0);
  assert.deepEqual((await search(env, request('"A123456-order" "repairs"'))).results.map(row => row.documentId), ["b"]);
});

test("admin exact phrase requires the whole word chain in passage text without added quotes", async t => {
  const { env } = await corpus(t, {
    exact: ["Quiet enjoyment was discussed.", "The board found a breach of quiet enjoyment."],
    inserted: "A breach of the tenant's quiet enjoyment.",
    omitted: "Breach, quiet enjoyment and repairs.",
    split: ["The landlord committed a breach.", "Quiet enjoyment was discussed."],
    "T123-4": "An unrelated ruling."
  });
  const exact = query => searchDebug(env, { ...request(query), queryType: "exact_phrase" });
  const query = "breach of quiet enjoyment";
  const result = await exact(query);
  assert.equal(result.query, query);
  assert.equal(result.debugProfile.requestedQueryType, "exact_phrase");
  assert.deepEqual(result.results.map(row => row.documentId), ["exact"]);
  assert.match(result.results[0].snippet, /breach of quiet enjoyment/i);
  assert.equal(result.results[0].chunkId, result.results[0].matchedPassage.chunkId);
  assert.deepEqual(result.results, (await exact('“breach of quiet enjoyment”')).results);
  for (const missing of ["findings of fact", "breach of peaceful quiet enjoyment", "quiet enjoyment of breach"]) {
    assert.equal((await exact(missing)).total, 0, missing);
  }
  assert.deepEqual((await exact("T123-4")).results.map(row => row.documentId), ["T123-4"]);
  assert.deepEqual((await exact('"breach" "quiet enjoyment"')).results.map(row => row.documentId).sort(),
    ["exact", "inserted", "omitted"]);
  const mixed = await exact('breach "quiet enjoyment"');
  assert.ok(mixed.results.some(row => row.documentId === "inserted"));
  assert.ok(!mixed.results.some(row => row.documentId === "T123-4"));
  assert.ok((await search(env, request(query))).results.some(row => row.documentId === "inserted"));
});

test("admin exact phrase filters before the partition cutoff and preserves reader evidence across pages", async t => {
  const query = "breach of quiet enjoyment";
  const f = await createPartitionFixture({ passageFor: i => i === 31 ? "Breach of quiet enjoyment." : "Unrelated." });
  t.after(() => f.close());
  // A broad search fills the first partition's candidate list with short near matches.
  const [ids] = await addPartitionPassages(t, f, [[
    ...Array(42).fill("Breach of the quiet enjoyment."),
    "Background. ".repeat(80) + "The finding was a breach of quiet enjoyment."
  ]]);
  const input = { ...request(query), queryType: "exact_phrase", limit: 1 };
  const reader = await search(f.env, request('"' + query + '"'));
  assert.deepEqual(reader.results.map(row => row.documentId).sort(), [ids.at(-1), f.ids[31]].sort());
  const first = await searchDebug(f.env, input);
  assert.equal(first.total, 2);
  assert.ok(first.nextCursor);
  const second = await searchDebug(f.env, { ...input, cursor: first.nextCursor });
  assert.equal(second.query, query);
  assert.equal(second.nextCursor, null);
  const results = [...first.results, ...second.results].map(({ diagnostics, ...row }) => row);
  assert.deepEqual(JSON.parse(JSON.stringify(results)), JSON.parse(JSON.stringify(reader.results)));
  await assert.rejects(searchDebug(f.env, { ...input, queryType: "keyword", cursor: first.nextCursor }));
});

test("fully quoted queries never relax to words in other passages, metadata or a spelling correction", async t => {
  const { env } = await corpus(t, {
    a: ["Mold was present.", "The kitchen window had a leak."],
    b: "Molding around the kitchen window.",
    c: "There was mold near " + "the wall. ".repeat(41) + "The kitchen, window frame was removed."
  });
  const query = '"mold" "kitchen window"';
  const result = await searchDebug(env, { ...request(query), queryType: "keyword", snippetMaxLength: 1200 });
  assert.equal(result.queryType, "exact_phrase");
  assert.equal(result.query, query);
  assert.deepEqual(result.results.map(r => r.documentId), ["c"]);
  const top = result.results[0];
  for (const snippet of [top.snippet, top.matchedPassage.snippet]) assert.match(snippet, /mold.*kitchen, window/i);
  assert.equal(top.chunkId, top.matchedPassage.chunkId);
  assert.deepEqual((await search(env, request('"mold"'))).results.map(r => r.documentId).sort(), ["a", "c"]);
  for (const absent of ['"mold in the kitchen windows"', '"synthetic decision"', '"kitchen" "mouldingmissing"', '"the kitchen was removed"']) {
    assert.equal((await search(env, request(absent))).total, 0);
  }
});

test("winter heating discovery keeps literal hits and limits expansion to nearby seasonal failures", async t => {
  const texts = [
    "The heater was not working in December.",
    "The water heater was not working in January.",
    "The heater stopped working in February.",
    "The heater did not work in January.",
    "The heater was not working in August.",
    "In December the inspector visited. " + "Later ".repeat(24) + "the heater was not working.",
    "The heater was not working all winter.",
    "The heater was working in February.",
    "On February 24, the heater would not turn on.",
    "On February 24, the pool heater would not turn on.",
    "The water heater would not turn on in January.",
  ];
  const f = await createPartitionFixture({passageFor: i => texts[i] ?? "Unrelated petition."});
  t.after(() => f.close());
  const runs = [];
  observeDiscovery(f, (index, rows, _sql, args) => runs.push({
    index, rows, changed: args.some(s => typeof s === 'string' && s.includes('NEAR("heater"'))
  }));
  for (const q of ["heater not working in winter", "the heater did not work in winter", "my heater was not working during the winter"]) {
    runs.length=0;
    const r=await search(f.env,{...request(q),limit:12});
    assert.equal(r.rankingVersion,"partitioned-search-m08-v1-sentence-v13");
    assert.equal(new Set(runs.filter(row=>row.changed).map(row=>row.index)).size,32);
    const february = r.results.find(row => row.documentId === f.ids[8]);
    assert.match(february.matchedPassage.snippet, /February 24, the heater would not turn on/);
    assert.deepEqual([...new Set(runs.filter(row=>row.rows.some(r=>r.lane===0)).map(row=>row.index))].sort(),[0,2,3,6,8]);
  }
  for (const q of [
    "water heater not working in winter", "heater was not working in summer", "heater worked in winter",
    "loss of parking space in the garage", "no heat in January", '"heater not working in winter"',
    "heater was not working in the winter months", "heater not working in winter with no hot water"
  ]) {
    runs.length=0;
    await search(f.env,{...request(q),limit:12});
    assert.equal(runs.some(row=>row.changed),false,q);
  }
});

const { evidenceParagraphAnchor } = loadTs("src/services/search-snippets.ts");
const { selectWinterCandidates, winterHeatingPassage, winterHeatingSpan } =
  loadTs("src/services/search-winter-heating.ts");

test("winter discovery protects strict hits, deduplicates across lanes and keeps both limits", () => {
  const hit = (documentId, partition, lane, extras) => ({
    documentId, partition, lane, decisionDate: "", topicalRank: 1, ...extras
  });
  const ordinary = [hit("literal", 0, 0), hit("kept", 1, 1), hit("weak", 2, 1)];
  const seasonal = [
    hit("kept", 1, 0, { winterChunk: "ordinary-match" }),
    hit("new", 2, 0, { winterChunk: "other" }),
    hit("new", 2, 0, { winterChunk: "correct" }),
    hit("duplicate-shard", 0, 0, { winterChunk: "outside" })
  ];
  const { candidates, seasonalEvidence } = selectWinterCandidates(ordinary, seasonal, 3, 1);
  assert.deepEqual(candidates.map(r => r.documentId), ["literal", "kept", "new"]);
  assert.equal(seasonalEvidence.has("kept"), false);
  assert.deepEqual([...seasonalEvidence.get("new")], ["other", "correct"]);
});

test("a multi-paragraph seasonal match keeps both snippet sizes and the jump on the evidence", () => {
  const { sentencePreview } = loadTs("src/services/search-snippets.ts");
  const sentence = buildSentencePlan(sentenceSeeds("heater not working in winter"));
  const winner = {
    documentId: "example", documentRevision: 3, retrievalRevision: 8, paragraphAnchor: "facts-p1",
    chunkId: "old", citationAnchor: "example#facts-p1", chunkText: "The heater never worked."
  };
  const detail = {
    ...winner, chunkId: "support", paragraphAnchor: "facts-p3", paragraphAnchorEnd: "facts-p5",
    citationAnchor: "example#facts-p3",
    chunkText: "A different heater stopped working in July. " + "Another sentence. ".repeat(62) +
      "\n\nThe tenant wrote about the repairs.\n\nIn January the heater stopped working. " + "Later. ".repeat(100)
  };
  const choices = new Map([[winner.chunkId, winner], [detail.chunkId, detail]]);
  const match = winterHeatingPassage(winner, new Set([detail.chunkId]), choices);
  assert.equal(match.row, detail);
  assert.equal(evidenceParagraphAnchor(detail, match.span), "facts-p5");
  assert.equal(evidenceParagraphAnchor({ ...detail, paragraphAnchorEnd: "facts-p4" }, match.span), undefined);
  assert.equal(evidenceParagraphAnchor({ ...detail, paragraphAnchorEnd: "law-p5" }, match.span), undefined);
  const { full, short } = sentencePreview({ sentence, snippetMaxLength: 1200 }, match.row, match.span);
  for (const excerpt of [full, short]) assert.match(excerpt, /In January the heater stopped working/);
  assert.ok(short.length <= 270 && full.length <= 1200);
});

test("never borrow a heating passage from another document, an old revision or a missing chunk", () => {
  const winner = { documentId: "one", documentRevision: 2, retrievalRevision: 1, chunkId: "original" };
  const option = { ...winner, chunkId: "support", paragraphAnchor: "facts-p2", citationAnchor: "cite#facts-p2",
    chunkText: "In January the heater stopped working." };
  for (const change of [{ documentId: "two" }, { documentRevision: 1 }, { retrievalRevision: 0 },
    { paragraphAnchor: "" }, { citationAnchor: "" }, { chunkText: "In January the heater worked." }]) {
    const rows = new Map([["support", { ...option, ...change }]]);
    assert.equal(winterHeatingPassage(winner, new Set(["support"]), rows), undefined);
  }
  assert.equal(winterHeatingPassage(winner, new Set(["support"]), new Map()), undefined);
  assert.ok(winterHeatingSpan("December: heater not working."));
  assert.equal(winterHeatingSpan("December " + "later ".repeat(12) + "heater not working"), undefined);
});

test("trigram candidate scores combine matching clauses per passage before the document cutoff", async t => {
  // The first row contains the trigrams of heat in different words.
  // With a nested OR, FTS5 can skip the work hit in the next row.
  const f = await createPartitionFixture({ passageFor: () => "cold hea eat" });
  t.after(() => f.close());
  const [ids] = await addPartitionPassages(t, f, [[
    "work heat", "work heat cold", ["work heat", "work cold"], "heat", "cold"
  ]]);
  const db = f.stores[0].sqlite;
  let tested = false;
  observeDiscovery(f, (index, rows, _sql, args) => {
    if (index !== 0) return;
    const clauses = args.filter(a => typeof a === "string" && a.startsWith('(("') && a.includes(" AND "));
    assert.equal(clauses.length, 2);
    const scores = db.prepare(`SELECT m.document_id AS id, m.row_id AS rid, bm25(search_body_substrings) AS score
      FROM search_body_substrings JOIN search_body_identity m ON m.row_id=search_body_substrings.rowid
      WHERE search_body_substrings MATCH ? ORDER BY search_body_substrings.rowid DESC`);
    const perPassage = new Map();
    for (const clause of clauses) {
      for (const {id, rid, score} of scores.all(clause)) {
        const hits = perPassage.get(id) ?? new Map();
        hits.set(rid, (hits.get(rid) ?? 0) + score);
        perPassage.set(id, hits);
      }
    }
    assert.equal(perPassage.get(ids[2]).size, 2);
    for (const id of ids.slice(0,3)) {
      const actual = rows.find(r => r.documentId === id);
      assert.equal(actual.lane, 1);
      assert.equal(actual.topicalRank, Math.min(...perPassage.get(id).values()));
    }
    for (const id of ids.slice(3)) assert.ok(!rows.some(r => r.documentId === id && r.lane === 1));
    tested = true;
  });
  await search(f.env, request("heater not working in winter"));
  assert.ok(tested);
});

test("winter failure wording covers all four words and respects the proximity boundary", () => {
  for (const text of ["In February the heater would not turn on.", "The heater would not turn on in January."]) {
    const span = winterHeatingSpan(text);
    assert.match(text.slice(span.start, span.end), /would not turn on/);
  }
  assert.ok(winterHeatingSpan("would not turn on heater " + "later ".repeat(9) + "January"));
  assert.equal(winterHeatingSpan("would not turn on heater " + "later ".repeat(10) + "January"), undefined);
  assert.equal(winterHeatingSpan("In February the heater would turn on."), undefined);
});

test("winter evidence rewards a nearby room heating failure without rewarding unrelated outages", () => {
  const { winterHeatingAdjustment } = loadTs("src/services/search-winter-heating.ts");
  for (const text of [
    "During winter the apartment heater stopped working.",
    "The furnace was not working in January.",
    "In February the heater would not turn on.",
    "Loss of heat from the boiler not working in December.",
    "The permanent heat source was not restored until January."
  ]) assert.ok(winterHeatingAdjustment(text) > 0, text);
  for (const text of [
    "In December the water heater was not working.",
    "The pool heater would not turn on in winter.",
    "The boiler stopped working in January, leaving no hot water.",
    "In February the heater was working but the refrigerator was not working.",
    "The heater failed to work in August. A January inspection found no issues.",
    "The furnace was not working. The case was decided in February.",
    "In winter " + "later ".repeat(30) + "the heater stopped working."
  ]) assert.equal(winterHeatingAdjustment(text), 0, text);
});

test("winter discovery allows one extra evaluation only when the seasonal path adds a candidate", () => {
  const hit = (documentId, lane, winterChunk) => ({documentId, lane, winterChunk, partition:0, decisionDate:""});
  const ordinary = [hit("strict",0), hit("second",1), hit("third",1), hit("last",1)];
  const extra = [hit("new",0,"one"), hit("new",0,"two")];
  const pick = (hits, limit, shard) => selectWinterCandidates(ordinary, hits, limit, shard).candidates.map(r=>r.documentId);
  assert.deepEqual(pick(extra,3,10),["strict","new","second","third"]);
  assert.deepEqual(pick(extra,3,3),["strict","new","second"]);
  assert.deepEqual(pick(extra,1,10),["strict"]);
  assert.deepEqual(pick([hit("second",0,"same")],3,10),["strict","second","third"]);
});

test("ordinary punctuation changes neither the keyword results nor their paged match labels", async t => {
  const { openKeywordText } = loadTs("src/services/search-text.ts");
  for (const query of ['"front-door lock"', '“written notice” tenant’s key', "section 37.9(a)(2) tenant's notice",
    "T-123456 tenant's petition", "director's hearing", "homeowner's exemption", "self-employed", "bed-bugs on sofa"]) {
    assert.equal(openKeywordText(query), query);
  }
  const { env } = await corpus(t, {
    first: "The tenant could not use the intercom. The front door lock was broken.",
    second: "The intercom did not work for the tenant. The lock on the front door was missing."
  });
  const pairs = [
    ["tenant's intercom", "tenant intercom"],
    ["tenant’s intercom", "tenant intercom"],
    ["tenant couldn't use the intercom", "tenant could not use the intercom"],
    ["tenant couldn’t use the intercom", "tenant could not use the intercom"],
    ["front-door lock", "front door lock"]
  ];
  for (const [typed, plain] of pairs) {
    const input = { ...request(typed), limit: 1 };
    const first = await search(env, input);
    assert.equal(first.query, typed);
    assert.ok(first.nextCursor);
    const second = await search(env, { ...input, cursor: first.nextCursor });
    assert.equal(second.query, typed);
    const control = await search(env, request(plain));
    assert.equal(control.total, 2);
    const identity = row => [row.documentId, row.score, row.queryMatch];
    assert.deepEqual([...first.results, ...second.results].map(identity), control.results.map(identity));
    await assert.rejects(search(env, { ...input, query: plain, cursor: first.nextCursor }));
  }
  assert.equal((await search(env, request('"tenant\'s intercom"'))).total, 0);
});

test("vocabulary corroborates derived words without promoting them to literal matches", async t => {
  const { env } = await corpus(t, {
    topic: "The engineer described a problem with the structure.",
    falseLead: "The housing inspector issued the permit.",
    other: "Replacement of the structure was ordered."
  });
  const plan = await prepareSentencePlan({ ...env, SEARCH_CAPABILITIES: { vocabulary: true } }, "structural problem");
  const partial = passageFit(plan, "a problem with the structure");
  assert.equal(partial.related, 1);
  assert.equal(partial.complete, false);
  assert.ok(partial.score < passageFit(plan, "a structural problem").score);
  assert.equal(passageFit(buildSentencePlan(sentenceSeeds("structural problem")), "structure").related, 0);
  assert.equal(passageFit(buildSentencePlan(sentenceSeeds("foundation issues")), "issued").exact, 0);
  assert.equal(passageFit(buildSentencePlan(sentenceSeeds("unlawful increase")), "lawful").related, 0);
  const result = await search(env, request("structural problem"));
  assert.equal(result.results[0].documentId, "topic");
  assert.deepEqual(result.results[0].queryMatch.viaSynonym, ["structural"]);
});

test("weak matches favor factual restrictions over another object's adjective or a statutory inventory", () => {
  const counts = new Map([["stairwell", 5], ["unavailable", 3], ["storage", 7], ["repairs", 20]]);
  const vocabulary = { counts, passages: 5000 };
  const plan = buildSentencePlan(sentenceSeeds("stairwell unavailable"), vocabulary);
  const boost = text => passageFit(plan, text).evidence.boost;
  assert.ok(boost("the stairwell was closed.") > boost("the bedroom was unavailable."));
  assert.ok(boost("the stairwell was closed.") > boost("the stairwell was not closed."));
  assert.ok(boost("the stairwell was closed.") > boost("the stairwell was open. the yard was closed."));
  const list = "services shall include parking, a laundry, a stairwell, a gym, a lounge, and a garden.";
  assert.ok(boost("the stairwell was repaired.") > boost(list));
  const legal = buildSentencePlan(sentenceSeeds("definition of stairwell"), vocabulary);
  assert.equal(passageFit(legal, list).evidence.boost, passageFit(legal, "the stairwell").evidence.boost);
  const both = buildSentencePlan(sentenceSeeds("storage repairs and stairwell unavailable"), vocabulary);
  const paired = passageFit(both, "repairs to storage. the stairwell was closed.");
  assert.ok(paired.evidence.boost > passageFit(both, "repairs to storage.").evidence.boost);
  assert.equal(paired.complete, false);
  assert.equal(buildSentencePlan(sentenceSeeds("unreasonable delay")).restricted, false);
  assert.equal(buildSentencePlan(sentenceSeeds("not inaccessible hallway")).restricted, false);
});

test("a rare body term can survive newer single-term matches without displacing a stronger match", async t => {
  const f = await createPartitionFixture({ passageFor: () => "Unrelated testimony." });
  t.after(() => f.close());
  const [ids] = await addPartitionPassages(t, f, [[
    ...Array(45).fill("Employees finished the repairs."),
    "The greenhouse was damaged.",
    "Repairs to the greenhouse."
  ], Array(100).fill("Unrelated evidence."), Array(100).fill("Unrelated evidence.")]);
  const store = f.stores[0].sqlite;
  store.prepare("UPDATE documents SET decision_date=CASE WHEN id=? THEN '1990-01-01' ELSE '2020-01-01' END").run(ids.at(-2));
  store.exec("UPDATE documents SET published_revision=document_revision, searchable_at='now'");
  const manifest = JSON.parse(f.env.CORPUS_PARTITIONS_JSON);
  manifest.partitions[0].revision = store.prepare("SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1").get().revision;
  f.env.CORPUS_PARTITIONS_JSON = JSON.stringify(manifest);
  const result = await search(f.env, { ...request("greenhouse repairs"), limit: 100 });
  assert.equal(result.results[0].documentId, ids.at(-1));
  assert.ok(result.results.some(row => row.documentId === ids.at(-2)));
  assert.ok(result.total <= 40);
});

test("identical dated evidence yields to a close alternative and keeps both source identities", () => {
  const { mergePartitionSearchResults } = loadTs("src/services/search-partitions.ts");
  const row = (documentId, score, decisionDate = "2019-03-04") =>
    ({ documentId, citation: "X12345", decisionDate, score, matchedPassage: { sectionLabel: "Findings" } });
  const text = "The hearing officer heard testimony concerning the loss of access to a locked room and a balcony.";
  const passageTexts = new Map([["a", text], ["b", text], ["c", text], ["d", "Other evidence."]]);
  const snapshots = [{ results: [row("a", 5), row("b", 4.9)] }, { results: [row("c", 4.8, "2020-01-01"), row("d", 4.7)] }];
  const ids = opts => mergePartitionSearchResults(snapshots, undefined, opts).map(x => x.documentId);
  assert.deepEqual(ids({ passageTexts }), ["a", "c", "d", "b"]);
  assert.deepEqual(ids({}), ["a", "b", "c", "d"]);
});

test("unrelated sentences do not earn extra coverage for coordinated actions or approximate durations", () => {
  for (const [query, first, second] of [
    ["resident removed screens and denied entry", "screens", "entry"],
    ["courtyard unusable for several weeks", "courtyard", "weeks"]
  ]) {
    const plan = buildSentencePlan(sentenceSeeds(query));
    const scattered = passageFit(plan, first + ". " + second);
    assert.equal(scattered.hits.length, 2);
    assert.equal(scattered.evidence.boost, passageBoost(scattered) * 0.6);
    assert.ok(passageFit(plan, query).evidence.boost > scattered.evidence.boost);
  }
});

test("a conjunction needs local support for each issue before earning cross-clause credit", () => {
  const query = "flooded basement and crumbling chimney";
  const plan = buildSentencePlan(sentenceSeeds(query), { passages: 10000, counts: new Map() });
  const extra = text => passageFit(plan, text).evidence.boost -
    passageFit({ ...plan, paired: undefined }, text).evidence.boost;
  assert.equal(extra("the flooded basement was restored. the crumbling chimney was repaired."), 1);
  assert.equal(extra("the basement was restored. the chimney was repaired."), 0);
  assert.equal(extra("the basement was flooded. the roof was crumbling. the chimney worked."), 0);
  assert.equal(extra("the flooded basement contained a chimney."), 0);
  assert.equal(extra("the basement flooded. the basement flooded. the chimney worked."), 0);
});

test("truncated questions retain adjacent context without expanding discovery or match labels", () => {
  const query = "judge rejected owner claim that separately billed garage and storage fees were outside rent ordinance increase limits";
  const common = ["judge", "owner", "claim", "rent", "ordinance", "increase"];
  const plan = buildSentencePlan(sentenceSeeds(query), { passages: 10000, counts: new Map(common.map(word => [word, 7000])) });
  assert.equal(plan.terms.length, 8);
  assert.equal(plan.discovery.length, 4);
  assert.ok(!plan.terms.some(term => common.includes(term.word)));
  const passage = "fees paid separately are subject to the rent ordinance. the argument regarding the garage is rejected.";
  const relevant = passageFit(plan, passage);
  const unrelated = passageFit(plan, passage.replace("rent ordinance", "city procedure"));
  assert.ok(relevant.evidence.boost > unrelated.evidence.boost);
  assert.equal(relevant.exact, unrelated.exact);
  const { start, end } = relevant.evidence.span;
  assert.match(passage.slice(start, end), /separately.*rent ordinance.*garage.*rejected/);
  assert.equal(passageFit(plan, "rent ordinance. nothing further.").evidence.span, undefined);
  assert.equal(buildSentencePlan(sentenceSeeds(query, true)).contextPhrase, undefined);
});

test("an explicit access limitation gives partial support without asserting complete loss", () => {
  const query = "plumbing repairs and courtyard could not be used";
  const plan = buildSentencePlan(sentenceSeeds(query), { passages: 10000, counts: new Map() });
  const text = "plumbing repairs began. they dug up the courtyard. during that time, access was limited.";
  const limited = passageFit(plan, text);
  const unrelated = passageFit(plan, text.replace("access", "funding"));
  assert.ok(limited.evidence.boost > unrelated.evidence.boost);
  assert.equal(limited.complete, false);
  assert.equal(limited.exact, unrelated.exact);
  assert.equal(passageFit(plan, text.replace("was limited", "was not limited")).evidence.contextHit, undefined);
});

test("directed requests keep both roles in order, including a bare recipient and negation", () => {
  for (const [a, b] of [["owner", "tenant"], ["tenant", "owner"]]) {
    const same = a + " refused " + b + " permission to replace a bathroom window";
    const other = b + " refused " + a + " permission to replace a bathroom window";
    preferEvidence(same, same, other, same.replace("refused", "never refused"));
    const query = a + " did not give the " + b + " a key";
    preferEvidence(query, query, b + " did not give the " + a + " a key", a + " gave the " + b + " a key");
    preferEvidence(a + " denied " + b + " access to the patio",
      "the " + a + " denied the " + b + " access to the patio.",
      "the " + b + " denied the " + a + " access to the patio.");
  }
  const plan = buildSentencePlan(sentenceSeeds("owner denied tenant access to the patio"));
  const signal = text => passageFit(plan, text).evidence.span;
  assert.equal(signal("if the owner denied tenant access to the patio."), undefined);
  assert.equal(signal("the owner denied tenant access to the yard. the patio was open."), undefined);
  assert.equal(signal("the manager denied tenant access to the patio."), undefined);
  assert.ok(signal("the landlord denied the tenant access to the patio."));
});

test("a requested rent ruling needs the remedy, issue and disposition in the same finding", () => {
  const denied = "rent reduction denied for a broken intercom";
  const granted = "rent reduction granted for a broken intercom";
  const loss = "the broken intercom was fixed promptly. therefore, no reduction in base rent is warranted for this claim.";
  const win = "the petition was denied as to moving expenses and granted as to the claim for a rent reduction for the broken intercom.";
  preferEvidence(denied, loss, win, "the tenant requested a rent reduction for a broken intercom. the appeal was denied.");
  preferEvidence(granted, win, loss);
  preferEvidence("rent reduction not granted for a broken intercom", loss, win);
  preferEvidence("no rent reduction for a broken intercom", loss, win);
  const plan = buildSentencePlan(sentenceSeeds(denied));
  for (const text of [
    "the landlord denied the request for a rent reduction for the broken intercom.",
    "a rent reduction for the broken intercom might be denied.",
    "the appeal of the rent reduction for the broken intercom was denied.",
    "the rent reduction for the broken intercom was not denied.",
    "the intercom was fixed. 2. no rent reduction is warranted for this claim.",
    "the broken intercom was repaired. therefore, no rent reduction is warranted for the stove.",
    "the broken intercom was restored. therefore no rent reduction is warranted after that date."
  ]) assert.equal(passageFit(plan, text).evidence.span, undefined, text);
  const combined = "a rent reduction for the stove was denied and a rent reduction for the intercom was granted.";
  const grantPlan = buildSentencePlan(sentenceSeeds(granted));
  assert.ok(passageFit(grantPlan, combined).evidence.boost > passageFit(plan, combined).evidence.boost);
  assert.equal(passageFit(plan, "the tenant requested a rent reduction for the intercom and access was denied.").evidence.span, undefined);
  const dated = "the landlord is liable for $120.00 for rent reductions for the broken intercom starting may 18.";
  assert.ok(passageFit(buildSentencePlan(sentenceSeeds(granted)), dated).evidence.span);
  for (const query of ["broken intercom rent reduction", "landlord refused replacement roommate rent reduction", "appeal denied for broken intercom rent reduction",
    "rent reduction granted or denied for broken intercom", "landlord denied tenant access to intercom rent reduction"]) {
    assert.equal(buildSentencePlan(sentenceSeeds(query)).ruling, undefined);
  }
  assert.equal(buildSentencePlan(sentenceSeeds(denied, true)).ruling, undefined);
});

test("opposing requests can select different passages from one decision and preserve literal labels", async t => {
  const { env } = await corpus(t, {
    mixed: [
      "The intercom was promptly fixed. Therefore, no reduction in rent is warranted for this claim.",
      "The tenant was granted a rent reduction due to the broken intercom in the prior period."
    ],
    distractor: "The tenant requested a rent reduction for a broken intercom. The landlord denied notice of the problem."
  });
  const find = async word => (await search(env, request("rent reduction " + word + " for broken intercom"))).results;
  const denied = await find("denied");
  const granted = await find("granted");
  assert.equal(denied[0].documentId, "mixed");
  assert.equal(granted[0].documentId, "mixed");
  assert.notEqual(denied[0].chunkId, granted[0].chunkId);
  assert.match(denied[0].matchedPassage.snippet, /intercom.*no reduction in rent is warranted/);
  assert.match(granted[0].matchedPassage.snippet, /granted.*intercom/);
  assert.ok(denied[0].queryMatch.missing.includes("denied"));
  assert.ok(denied.some(row => row.documentId === "distractor"));
});

test("a rare frequency modifier cannot substitute for the service in a ruling", () => {
  const seeds = sentenceSeeds("rent reduction granted for persistent stairwell flooding");
  const counts = new Map([["persistent", 1], ["stairwell", 1500], ["flooding", 2000]]);
  const plan = buildSentencePlan(seeds, { passages: 10000, counts });
  assert.deepEqual(plan.ruling.required.map(i => plan.terms[i].word), ["stairwell", "flooding"]);
  const evidence = text => passageFit(plan, text).evidence;
  assert.equal(evidence("a rent reduction was granted for persistent elevator problems.").finding, undefined);
  assert.equal(evidence("a rent reduction was granted for persistent flooding in the yard.").finding, undefined);
  const once = evidence("a rent reduction was granted for stairwell flooding.");
  const more = evidence("a rent reduction was granted for recurring stairwell flooding.");
  assert.equal(once.finding, "supports");
  assert.ok(more.boost > once.boost);
  assert.equal(evidence("a rent reduction was denied for recurring stairwell flooding.").finding, "contradicts");
  assert.equal(buildSentencePlan(sentenceSeeds("persistent stairwell flooding")).ruling, undefined);
});

test("a valued service and a related award outweigh a request in the same decision", async t => {
  const query = "rent reduction for persistent plumbing leaks was granted";
  const ruling = "The judge finds that a recurring plumbing leak decreased housing services. " +
    "5. The value of this decreased housing service is determined to be $30.00 per month. " +
    "Therefore, the landlord is liable to the tenant for the sum of $90.00 for the failure to repair the plumbing leak.";
  const petition = "The tenant requested that a rent reduction be granted for persistent plumbing leaks.";
  const { env } = await corpus(t, { decision: [petition, ruling], requestOnly: petition });
  for (const snippetMaxLength of [260, 1200]) {
    const { results } = await search(env, { ...request(query), snippetMaxLength });
    assert.equal(results[0].documentId, "decision");
    assert.equal(results[0].chunkId, results[0].matchedPassage.chunkId);
    for (const text of [results[0].snippet, results[0].matchedPassage.snippet]) {
      assert.match(text, /liable.*\$90\.00.*plumbing leak/);
      assert.doesNotMatch(text, /requested that/);
    }
    assert.ok(results[0].queryMatch.missing.includes("granted"));
    assert.ok(results.some(r => r.documentId === "requestOnly"));
  }
  const plan = buildSentencePlan(sentenceSeeds(query));
  const finding = text => passageFit(plan, text.toLowerCase()).evidence.finding;
  assert.equal(finding(petition), undefined);
  assert.equal(finding("The landlord is liable to the tenant for $90 for the failure to repair a plumbing leak."), undefined);
  assert.equal(finding(ruling.replace("repair the plumbing leak", "repair a window")), undefined);
  assert.equal(finding(ruling.replace("the landlord is liable", "the tenant alleges that the landlord is liable")), undefined);
});

test("a backward reference stays within one numbered issue and shows the issue and ruling", async t => {
  const query = "rent reduction for recurring ceiling leaks was denied";
  const claim = "The ceiling leaked four times in 2020. " + "Each report was promptly investigated. ".repeat(9);
  const denial = "For the above reasons, no rent reduction is warranted for this claim.";
  const { env } = await corpus(t, { ruling: claim + denial, unrelated: claim + "2. Loss of parking. " + denial });
  const { results } = await search(env, request(query));
  assert.equal(results[0].documentId, "ruling");
  assert.match(results[0].matchedPassage.snippet, /ceiling leaked.*no rent reduction is warranted/i);
  const plan = buildSentencePlan(sentenceSeeds(query));
  const evidence = text => passageFit(plan, text.toLowerCase()).evidence;
  assert.equal(evidence(claim + denial).finding, "supports");
  for (const separator of ["2. Loss of parking. ", "(3) Missing key. ", "A separate claim was filed. "]) {
    assert.equal(evidence(claim + separator + denial).finding, undefined);
  }
});

test("active and passive questions agree on the actor, purpose and disputed evidence", () => {
  const direct = "the judge finds that the resident denied the owner access on june 1, 2021, which prevented the owner from making repairs.";
  const reverse = "the judge finds that the owner denied the resident access to make repairs.";
  for (const query of ["tenant denied landlord access to make repairs", "landlord was denied access by the tenant to make repairs"]) {
    const plan = buildSentencePlan(sentenceSeeds(query));
    const evidence = text => passageFit(plan, text).evidence;
    assert.equal(evidence(direct).finding, "supports");
    assert.equal(evidence(reverse).finding, "contradicts");
    assert.equal(evidence("the judge finds that the landlord was denied access by the tenant to make repairs.").finding, "supports");
    const partial = "the tenant denied the landlord access to the courtyard.";
    assert.equal(evidence(partial).finding, undefined);
    assert.ok(evidence(direct).boost > evidence(partial).boost);
    for (const disputed of [
      "the question was whether the tenant denied the landlord access to make repairs.",
      "the landlord's claim that the tenant denied the landlord access to make repairs was rejected.",
      "the landlord failed to establish that the tenant denied the landlord access to make repairs.",
      "the tenant did not deny the landlord access to make repairs.",
      "the landlord testified that the tenant denied the landlord access to make repairs.",
      "the landlord did not argue that the tenant denied access to make repairs."
    ]) {
      assert.equal(evidence(disputed).finding, undefined, disputed);
      assert.ok(evidence(disputed).boost < evidence(direct).boost);
    }
  }
});

test("a contrary finding remains visible even when the introduction repeats the question", async t => {
  const query = "owner denied tenant access to make repairs";
  const intro = "The question on remand was whether the owner denied the tenant access to make repairs.";
  const actual = "The judge finds that the tenant denied the owner access to make repairs.";
  const { env } = await corpus(t, {
    reversed: [intro, actual],
    direct: [intro, "The judge finds that the owner denied the tenant access to make repairs."],
    question: intro
  });
  const { results } = await search(env, request(query));
  assert.equal(results[0].documentId, "direct");
  assert.match(results[0].matchedPassage.snippet, /finds that the owner denied the tenant/);
  assert.match(results.find(r => r.documentId === "reversed").matchedPassage.snippet, /finds that the tenant denied the owner/);
  const switched = await search(env, request("owner was denied access by the tenant to make repairs"));
  assert.equal(switched.results[0].documentId, "reversed");
});

test("a possessor is not a recipient and an implied subject cannot establish a finding", () => {
  const plan = query => buildSentencePlan(sentenceSeeds(query));
  const { openKeywordText } = loadTs("src/services/search-text.ts");
  for (const query of ["owner denied access to the tenant's contractor", "tenant denied the landlord’s agent entry"]) {
    assert.equal(plan(query).actor, undefined);
    assert.equal(plan(openKeywordText(query)).actor, undefined);
  }
  const forward = plan("owner denied tenant access to the shop");
  const reverse = plan("tenant denied owner access to the shop");
  const indirect = "the judge finds that the owner denied the tenant's agent access to the shop.";
  assert.equal(passageFit(forward, indirect).evidence.finding, undefined);
  const coordinated = "the judge finds that the owner locked the shop and denied the tenant access to the shop.";
  const evidence = passageFit(forward, coordinated).evidence;
  assert.equal(evidence.finding, undefined);
  assert.ok(evidence.boost > passageFit(reverse, coordinated).evidence.boost);
  const relative = "the judge finds that the tenant refused entry, which prevented the landlord from making repairs.";
  const right = passageFit(plan("tenant prevented landlord from making repairs"), relative).evidence;
  const wrong = passageFit(plan("landlord prevented tenant from making repairs"), relative).evidence;
  assert.equal(right.finding, undefined);
  assert.ok(right.boost > wrong.boost);
});

test("a finding of failure to act preserves the actor and negation", () => {
  const plan = buildSentencePlan(sentenceSeeds("owner did not give the tenant a key"));
  const evidence = text => passageFit(plan, text).evidence;
  assert.equal(evidence("the judge finds that the landlord’s failure to give the tenant a key was unreasonable.").finding, "supports");
  assert.equal(evidence("the judge finds that the tenant's failure to give the landlord a key was unreasonable.").finding, "contradicts");
  assert.equal(evidence("the judge finds that the landlord gave the tenant a key.").finding, "contradicts");
  assert.equal(evidence("the tenant requested that the owner not give the tenant a key.").finding, undefined);
});

test("access liability identifies the parties on either side of an amount and requires the place", () => {
  const direct = "the owner respondent is liable for the sum of $125.00 for denying the tenant access to the patio.";
  const passive = "the landlords are therefore liable to the tenants for $125.00 for denying access to the patio.";
  for (const query of ["owner denied tenant access to the patio", "tenant was denied access to the patio by the landlord"]) {
    const plan = buildSentencePlan(sentenceSeeds(query));
    const evidence = text => passageFit(plan, text).evidence;
    assert.equal(evidence(direct).finding, "supports");
    assert.equal(evidence(passive).finding, "supports");
    assert.equal(evidence("the tenant is liable for $15 for denying the landlord access to the patio.").finding, "contradicts");
    for (const text of [
      direct.replace("tenant access", "tenant's agent access"),
      direct.replace("the patio", "the apartment near the patio"),
      direct.replace("the tenant access", "access"),
      "the tenant alleged that " + direct,
      "the judge finds that the landlord denied an unauthorized entry onto the patio.",
      direct.replace("is liable", "is not liable")
    ]) assert.equal(evidence(text).finding, undefined, text);
  }
  const repairs = buildSentencePlan(sentenceSeeds("landlord denied tenant access to make repairs"));
  assert.equal(passageFit(repairs, passive).evidence.finding, undefined);
  const deck = buildSentencePlan(sentenceSeeds("tenant denied landlord access to the roof deck"));
  assert.equal(passageFit(deck, "the judge finds that the landlord denied tenants access to the flat roof deck.").evidence.finding, "contradicts");
});

test("reports of blocked access stay attributed, subordinate to findings and distinct from unrelated entry", async t => {
  const query = "tenant denied landlord access to the garden";
  const report = "The landlord testified that the tenant locked the gate to prevent the landlord from using the garden.";
  const denial = "The landlord denies any unauthorized entry into the house.";
  const opposite = "The landlord is liable to the tenant for $70.00 for denying access to the garden.";
  const evidence = text => passageFit(buildSentencePlan(sentenceSeeds(query)), text.toLowerCase()).evidence;
  assert.equal(evidence(report).finding, undefined);
  const { actorEvidence } = loadTs("src/services/search-sentence-intent.ts");
  const plan = buildSentencePlan(sentenceSeeds(query));
  const direction = text => actorEvidence(plan.actor, text.toLowerCase(), passageFit(plan, text.toLowerCase()).hits);
  assert.ok(direction(report).adjustment > 0);
  assert.deepEqual(direction(report + " " + denial), direction(report));
  assert.equal(evidence(opposite).finding, "contradicts");
  const { env } = await corpus(t, { report, opposite: ["Whether the tenant denied landlord access to the garden.", opposite] });
  const { results } = await search(env, request(query));
  assert.equal(results[0].documentId, "report");
  assert.match(results[0].matchedPassage.snippet, /testified.*locked.*garden/);
  assert.match(results.find(x => x.documentId === "opposite").snippet, /liable/);
});

test("a service order scopes each disposition to its own list and keeps places with the issue", () => {
  const order = "the petitions are granted as to the decreased housing services claims of roof leaks and noise, and denied as to broken stove, no heat and bedroom flooding.";
  const evidence = (query, text) => passageFit(buildSentencePlan(sentenceSeeds(query)), text).evidence;
  assert.equal(evidence("rent reduction granted for roof leaks", order).finding, "supports");
  const grant = "rent reduction granted for bedroom flooding";
  assert.equal(evidence(grant, order).finding, "contradicts");
  assert.equal(evidence("rent reduction denied for bedroom floods", order).finding, "supports");
  assert.equal(evidence(grant, order.replace("bedroom flooding", "bedroom leaks and patio flooding")).finding, undefined);
  assert.equal(evidence(grant, "the tenant requested that " + order).finding, undefined);
  assert.equal(evidence(grant, "the petitions are granted in part and denied in part. bedroom flooding.").finding, undefined);
});

test("an adverse service finding cannot be replaced by a request with more matching words", async t => {
  const query = "rent reduction granted for repeated flooding in the basement";
  const claim = "The tenant requested a rent reduction for repeated flooding in the basement.";
  const finding = "There was a flood in the basement. " + "The water was removed promptly. ".repeat(11) +
    "The judge finds that the tenant failed to meet her burden of proving the existence of a decreased housing service due to flooding.";
  const plan = buildSentencePlan(sentenceSeeds(query));
  const evidence = text => passageFit(plan, text.toLowerCase()).evidence;
  assert.equal(evidence(finding).finding, "contradicts");
  assert.equal(evidence(finding.replace("in the basement", "upstairs. The basement light was broken")).finding, undefined);
  assert.equal(evidence(finding.replace("The judge", "2. The judge")).finding, undefined);
  const f = await createPartitionFixture({ passageFor: () => "Unrelated testimony." });
  t.after(() => f.close());
  const [[denial, grant]] = await addPartitionPassages(t, f, [[[claim, finding], "A rent reduction was granted for repeated flooding in the basement."]]);
  const { results } = await search(f.env, request(query));
  assert.equal(results[0].documentId, grant);
  assert.match(results.find(x => x.documentId === denial).matchedPassage.snippet, /basement.*failed to meet/i);
});

function contextualFit(query, texts, edit = () => {}, snippetMaxLength = 260) {
  const { linkRulingEvidence } = loadTs("src/services/search-sentence-context.ts");
  const { sentencePreview } = loadTs("src/services/search-snippets.ts");
  const { sentenceFit } = loadTs("src/services/search-sentence.ts");
  const context = { sentence: buildSentencePlan(sentenceSeeds(query)), snippetMaxLength };
  const rows = texts.map((chunkText, orderRank) => ({ chunkText, orderRank, sectionLabel: "Conclusions of Law",
    documentId: "record", chunkId: String(orderRank), documentRevision: 7, retrievalRevision: 1 }));
  edit(rows);
  linkRulingEvidence(context, rows.map(row => ({ row })).reverse());
  const row = rows.at(-1);
  return { evidence: sentenceFit(context, row).evidence, preview: sentencePreview(context, row) };
}

test("a denial can refer to its adjacent issue heading and must stop at a different issue or source", () => {
  const query = "rent reduction denied for repeated bedroom leaks";
  const heading = "Item #5: Bedroom leaks 9. A dry unit is a housing service. Relief may be available in some cases.";
  const reason = "10. The owner responded promptly. There were 3 instances of leaks. Accordingly, no reduction in rent is warranted for this item.";
  const texts = [heading, reason];
  for (const size of [260, 1200]) {
    const { evidence, preview } = contextualFit(query, texts, undefined, size);
    assert.equal(evidence.finding, "supports");
    assert.ok(preview.match.matched.includes("bedroom"));
    for (const s of [preview.full, preview.short]) assert.match(s, /Bedroom leaks.*3 instances.*no reduction in rent/);
  }
  assert.equal(contextualFit(query.replace("denied", "granted"), texts).evidence.finding, "contradicts");
  for (const change of [{ documentId: "other" }, { orderRank: 2 }, { orderRank: 999999 }, { retrievalRevision: 2 },
    { sectionLabel: "Order" }, { chunkText: "Claim #6: Plumbing. " + reason }]) {
    assert.equal(contextualFit(query, texts, rows => Object.assign(rows[1], change)).evidence.finding, undefined);
  }
  assert.equal(contextualFit(query, [heading, reason.replace("leaks", "garage leaks")]).evidence.finding, undefined);
  assert.equal(contextualFit(query, [heading, reason.replace("leaks", "outages")]).evidence.finding, undefined);
  assert.equal(contextualFit(query, [heading, reason.replace("leaks", "bedroom outages")]).evidence.finding, undefined);
  assert.equal(contextualFit(query, [heading, reason.replace("10.", "12.")]).evidence.finding, undefined);
});

test("a related water award is partial and the location needs corroboration", () => {
  const query = "rent reduction granted for recurring basement floods";
  const award = "The intrusion of waste water into the lower level decreased housing services, warranting a reduction in rent. " +
    "The value of this housing service is $300.00 for June.";
  const facts = "The basement was closed during the wastewater intrusion.";
  const related = contextualFit(query, [facts, award]);
  assert.equal(related.evidence.finding, undefined);
  assert.ok(related.preview.match.missing.includes("recurring"));
  assert.ok(related.preview.match.missing.includes("basement"));
  assert.match(related.preview.short, /lower level.*\$300/);
  assert.ok(related.evidence.boost > contextualFit(query, [facts.replace("basement", "kitchen"), award]).evidence.boost);
  assert.ok(related.evidence.boost > contextualFit(query, [facts, award.replace("lower level", "hallway")]).evidence.boost);
  assert.ok(related.evidence.boost > contextualFit(query, ["The basement was open. The kitchen had water intrusion.", award]).evidence.boost);
  assert.ok(related.evidence.boost > contextualFit(query, [facts, award], rows => { rows[0].documentRevision++; }).evidence.boost);
  const intrusion = "rent reduction granted for water intrusion in the basement";
  const located = contextualFit(intrusion, [facts, award]);
  assert.ok(located.evidence.boost > contextualFit(intrusion, [facts.replace("basement", "garage"), award]).evidence.boost);
  assert.ok(located.preview.match.missing.includes("basement"));
  assert.match(located.preview.short, /lower level.*\$300/);
  const flooding = "The judge finds that flooding constitutes a substantial decrease in housing services warranting a reduction in base rent. Therefore, the landlords are liable to the tenants for $900.";
  const partial = contextualFit(query, ["The tenant observed standing water in the basement.", flooding]);
  assert.equal(partial.evidence.finding, undefined);
  assert.ok(partial.evidence.boost > contextualFit(query, ["The tenant observed standing water in the yard.", flooding]).evidence.boost);
  assert.ok(partial.evidence.boost > contextualFit(query, ["There was no standing water in the basement.", flooding]).evidence.boost);
  assert.ok(partial.evidence.boost > contextualFit(query, ["The basement had standing water.", flooding.replace("flooding", "patio flooding")]).evidence.boost);
  const plan = buildSentencePlan(sentenceSeeds(query), { passages: 50, counts: new Map([["based", 34], ["flooding", 10]]) });
  assert.ok(plan.terms.find(t => t.word === "floods").exact.includes("flooding"));
  assert.equal(passageFit(plan, "based on the evidence.").related, 0);
});

test("a contrary order and its reader link survive a paginated keyword search", async t => {
  const {env} = await corpus(t, Object.fromEntries(["first","second"].map(id => [id, [
    "The tenant requests moving expense reimbursement and seeks an award for moving expenses.",
    "The tenant’s request for moving expense reimbursement is denied."
  ]])));
  const input = { ...request("tenant awarded moving expense reimbursement"), limit: 1 };
  const first = await search(env, input);
  assert.ok(first.nextCursor);
  const next = await search(env, { ...input, cursor: first.nextCursor });
  for (const page of [first, next]) {
    const row = page.results[0];
    assert.equal(row.judicialEvidence, "contrary");
    assert.equal(row.citationAnchor, row.matchedPassage.citationAnchor);
    assert.equal(row.paragraphAnchor, row.matchedPassage.paragraphAnchor);
    assert.match(row.matchedPassage.snippet, /is denied/);
    assert.ok(row.queryMatch.missing.includes("awarded"));
  }
  assert.notEqual(first.results[0].documentId, next.results[0].documentId);
});

test("long recollections can use later clues without giving repeated words extra credit", () => {
  const { supplementalTerms } = loadTs("src/services/search-partitions.ts");
  const { recollectionBoost } = loadTs("src/services/search-sentence.ts");
  const query = "loud engine wind vibration metal canopy rattled overnight";
  const plan = buildSentencePlan(sentenceSeeds(query), { passages: 10000, counts: new Map() });
  assert.ok(!plan.discovery.some(term => term.word === "canopy"));
  assert.match(supplementalTerms(plan, query), /"canopy"/);
  const bonus = text => recollectionBoost(plan, passageFit(plan, text));
  assert.equal(bonus("engine engine engine"), 0);
  assert.equal(bonus("metal canopy"), 1);
  assert.equal(bonus("canopy metal"), 0);
  assert.equal(bonus("metal canopy rattled overnight"), 3);
  for (const prefix of ["petition denied", "the tenant testified", "relief awarded", "landlord ordered to pay"]) {
    const protectedQuery = prefix + " " + query;
    const protectedPlan = buildSentencePlan(sentenceSeeds(protectedQuery), { passages: 10000, counts: new Map() });
    assert.equal(supplementalTerms(protectedPlan, protectedQuery), "");
  }
});

test("later words admit a decision beyond the four-word shortlist on a crowded shard", async t => {
  const f = await createPartitionFixture({ passageFor: () => "Unrelated petition." });
  t.after(() => f.close());
  const distractors = Array.from({length: 46}, () => "An amber horn sounded.");
  const [ids] = await addPartitionPassages(t, f, [[...distractors, "Metal canopy rattled overnight."]]);
  const query = "amber horn turbine whistle metal canopy rattled overnight";
  const result = await search(f.env, { ...request(query), limit: 12 });
  const recovered = result.results.find(r => r.documentId === ids.at(-1));
  assert.ok(recovered);
  assert.match(recovered.snippet, /canopy rattled/i);
  assert.ok(recovered.queryMatch.missing.includes("whistle"));
  assert.equal(new Set(result.results.map(row => row.documentId)).size, result.results.length);
  const quoted = await search(f.env, request('"amber horn" metal canopy rattled overnight'));
  assert.ok(quoted.results.length);
  assert.ok(!quoted.results.some(r => r.documentId === ids.at(-1)));
});

test("whole-dollar rent changes match grouped amounts without expanding dates, quotes or unrelated numbers", () => {
  for (const range of ["1250 to 1680", "$1,250 to $1,680", "$1250.00 to $1,680.00"]) {
    const seeds = sentenceSeeds("April 2021 rent increase from " + range + " was valid");
    const plan = buildSentencePlan(seeds, { passages: 200, counts: new Map([["rent", 180], ["increase", 90]]) });
    const amount = plan.discovery.find(t => t.word === "1250");
    assert.deepEqual(amount.exact, ["1250", "1,250"]);
    assert.deepEqual(plan.terms.find(t => t.word === "2021").exact, ["2021"]);
    const text = "$1,250.00 $1250 $1,250 $1250.50 $11,250 $1,250,000 1250%";
    assert.deepEqual(text.match(amount.direct), ["1,250.00", "1250", "1,250"]);
  }
  for (const q of ["rent increase in 1250", "parking permit from 1250 to 1680", "rent increase from 1250 to 1680 or from 900 to 950"]) {
    assert.deepEqual(buildSentencePlan(sentenceSeeds(q)).terms.find(t => t.word === "1250").exact, ["1250"]);
  }
  assert.deepEqual(sentenceSeeds('"rent increase from 1250 to 1680"'), []);
  assert.deepEqual(sentenceSeeds("section 37.9 rent increase from 1250 to 1680"), []);
});

test("a formatted rent change leads to the ruling and its source when the query remembers the opposite", async t => {
  const { env } = await corpus(t, {
    ruling: [
      "In April 2021 the owner increased the rent from $1,250.00 to $1,680.00.",
      "The April 2, 2021 rent increase from $1,250.00 to $1,680.00 is null and void."
    ],
    other: ["The rent increase in April 2021 was valid.", "The rent increase from $850 to $900 is valid."]
  });
  for (const range of ["1250 to 1680", "$1,250.00 to $1,680.00"]) {
    const response = await search(env, request("April 2021 rent increase from " + range + " was valid"));
    const first = response.results[0];
    assert.equal(first.documentId, "ruling");
    assert.equal(first.judicialEvidence, "contrary");
    assert.match(first.matchedPassage.snippet, /is null and void/);
    assert.equal(first.citationAnchor, "ruling#p1");
  }
});
