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
const { buildSentencePlan, passageFit, sentenceSeeds } = loadTs("src/services/search-sentence.ts");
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

test("an uneven sentence search fills a partial partition with scoped fallback hits in date and ID order", async t => {
  const f = await createPartitionFixture({ passageFor: () => "Unrelated testimony." });
  t.after(() => f.close());
  const shard = f.stores[17];
  const ids = [];
  for (let n = 0; ids.length < 47; n++) {
    const id = "uneven-" + n;
    if (await corpusPartitionIndex(id) === 17) ids.push(id);
  }
  const strong = ids.slice(0, 14);
  const weak = ids.slice(14).sort();
  await corpus(t, Object.fromEntries(ids.map(id => [id, strong.includes(id)
    ? "Mold on the kitchen window." : "The tenant reported mold."])), shard);
  const newest = weak.pop();
  const excluded = weak.shift();
  shard.sqlite.prepare("UPDATE documents SET decision_date = '2022-01-01'").run();
  shard.sqlite.prepare("UPDATE documents SET decision_date = '2023-01-01' WHERE id = ?").run(newest);
  shard.sqlite.prepare("UPDATE documents SET decision_date = '2024-01-01' WHERE id = ?").run(excluded);
  // A changed decision date invalidates the published revision of the fixture.
  shard.sqlite.exec("UPDATE documents SET searchable_at = 'now', published_revision = document_revision");
  const manifest = JSON.parse(f.env.CORPUS_PARTITIONS_JSON);
  for (const item of [manifest, manifest.partitions[17]]) {
    item.documents += ids.length;
    item.publishedDocuments += ids.length;
  }
  manifest.partitions[17].revision = shard.sqlite.prepare("SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1").get().revision;
  f.env.CORPUS_PARTITIONS_JSON = JSON.stringify(manifest);

  const { prepare } = shard.DB;
  const reads = [];
  let failure = false;
  shard.DB.prepare = sql => {
    const stmt = prepare(sql);
    const initial = sql.includes("strict_hits");
    if (!initial && !sql.includes("d.id NOT IN (SELECT value FROM json_each(?))")) return stmt;
    const { all } = stmt;
    stmt.all = async function () {
      if (!initial && failure) throw Error("deferred lookup failed");
      const result = await all.call(this);
      reads.push(result.results.map(r => r.documentId));
      return result;
    };
    return stmt;
  };
  const input = request("mold kitchen window");
  input.filters.toDate = "2023-12-31";
  await search(f.env, input, { session: false });
  assert.deepEqual(reads.map(rows => rows.length), [14, 26]);
  assert.deepEqual(reads[0].sort(), strong.sort());
  assert.deepEqual(reads[1], [newest, ...weak.slice(0, 25)]);
  failure = true;
  await assert.rejects(search(f.env, input, { session: false }), /deferred lookup failed/);
});

async function addEarlyMatches(t, f, partitions, perPartition) {
  const batches = Array.from({ length: partitions }, () => ({}));
  for (let n = 0, remaining = batches.length * perPartition; remaining; n++) {
    const id = "early-hit-" + n;
    const batch = batches[await corpusPartitionIndex(id)];
    if (batch && Object.keys(batch).length < perPartition) {
      batch[id] = "Mold on a kitchen window.";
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
}

test("an early lead cannot suppress a later related or broad hit when the global pool falls short", async t => {
  const f = await createPartitionFixture({
    passageFor: i => i === 11 ? "Mold in the kitchen." : "Unrelated testimony."
  });
  t.after(() => f.close());
  // The twelfth partition starts after six have finished. All six have
  // 14 matches, but even all eleven populated shards supply only 154.
  await addEarlyMatches(t, f, 11, 14);
  const db = f.stores[11].DB;
  const prepare = db.prepare;
  const reads = [];
  let fail = false;
  db.prepare = sql => {
    const statement = prepare(sql);
    const broad = sql.includes("d.id NOT IN (SELECT value FROM json_each(?))");
    if (!sql.includes("strict_hits") && !broad) return statement;
    const all = statement.all;
    statement.all = async function () {
      if (fail && reads.length) throw Error("delayed partition unavailable");
      const result = await all.call(this);
      const mode = broad ? "broad" : this.args[3] === 0 ? "strict" :
        sql.includes("search_metadata_substrings") ? "all" : "preferred";
      reads.push([mode, result.results.map(row => row.documentId)]);
      return result;
    };
    return statement;
  };
  for (const [query, initial, refill] of [
    ["mold kitchen window", "strict", "all"],
    ["mold window missingterm", "preferred", "broad"]
  ]) {
    reads.length = 0;
    fail = false;
    await search(f.env, request(query), {session:false});
    assert.deepEqual(reads, [[initial, []], [refill, [f.ids[11]]]]);
    reads.length = 0;
    fail = true;
    await assert.rejects(search(f.env, request(query), {session:false}), /delayed partition unavailable/);
  }
});

test("a full candidate pool skips only weaker matches and still checks the last partition", async t => {
  const f = await createPartitionFixture({
    passageFor: i => i === 31 ? "Mold kitchen window." : i === 0 ? "Only mold." : "Unrelated petition."
  });
  t.after(() => f.close());
  // Even with five of the six workers still busy on early shards, at least
  // 11 × 20 hits have finished before the last partition can start.
  await addEarlyMatches(t, f, 16, 20);
  const calls = [];
  const broadReads = [];
  for (const [index, { DB }] of f.stores.entries()) {
    const prepare = DB.prepare;
    DB.prepare = sql => {
      const stmt = prepare(sql);
      const deferred = sql.includes("d.id NOT IN (SELECT value FROM json_each(?))");
      if (!sql.includes("strict_hits") && !deferred) return stmt;
      const all = stmt.all;
      stmt.all = async function () {
        const reply = await all.call(this);
        if (deferred || reply.results.some(row => row.lane == null)) broadReads.push(index);
        if (!deferred) calls.push({ index, broad: sql.includes("search_metadata_substrings"), topical: this.args.at(-2) !== 0 });
        return reply;
      };
      return stmt;
    };
  }
  for (const [query, broad, topical] of [
    ["mold kitchen window", false, false],
    ["mold kitchen missingterm", false, true],
    ["mold missingterm otherabsent", true, true]
  ]) {
    calls.length = 0;
    broadReads.length = 0;
    await search(f.env, request(query));
    assert.equal(calls.length, 32);
    assert.equal(broadReads.includes(0), broad);
    // Only 120 strong hits are known here, so skipping either lower
    // priority lookup requires the new scheduling decision.
    assert.deepEqual(calls.find(call => call.index === 11), { index: 11, broad, topical });
    assert.deepEqual(calls.find(call => call.index === 31), { index: 31, broad, topical });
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
