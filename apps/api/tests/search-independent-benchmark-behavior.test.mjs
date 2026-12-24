import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";

test("independent search v1 keeps its source cases, evidence anchors and challenge pairs frozen", () => {
  const file = readFileSync(new URL("./fixtures/search-independent-v1.json", import.meta.url));
  const data = JSON.parse(file);
  assert.equal(data.length, 30);
  assert.equal(new Set(data.map(r => r.citation)).size, 30);
  assert.equal(data.filter(r => r.supported).length, 12);
  const questions = new Set();
  for (const row of data) {
    assert.ok(row.evidence.length && row.evidence.every(a => /-p\d+$/.test(a)));
    assert.equal(!!row.supported, !!row.reversed);
    for (const text of [row.fragment, row.paraphrase, row.supported, row.reversed].filter(Boolean)) {
      assert.ok(!text.toUpperCase().includes(row.citation));
      assert.ok(!questions.has(text));
      questions.add(text);
    }
  }
  assert.equal(questions.size, 84);
  // Add a new benchmark version for future samples. Do not retune v1 to a new ranking.
  assert.equal(createHash("sha256").update(file).digest("hex"),
    "525b1e54d279675943f02e284d157833655f822a3cdb33e717ebda194881d393");
});

test("the transfer set freezes 24 other paraphrases and their source passages", () => {
  const load = name => readFileSync(new URL("./fixtures/" + name + "-v1.json", import.meta.url));
  const earlier = JSON.parse(load("search-independent"));
  const file = load("search-transfer");
  const data = JSON.parse(file);
  assert.equal(data.length, 24);
  assert.equal(new Set([...earlier, ...data].map(row => row.citation)).size, 54);
  assert.equal(new Set([...earlier, ...data].map(row => row.paraphrase)).size, 54);
  assert.ok(data.every(row => row.evidence.length && !row.paraphrase.toUpperCase().includes(row.citation)));
  assert.equal(createHash("sha256").update(file).digest("hex"),
    "19981cb861434e95e836167289c8ad4d1881e6f2a4b8fc575feb6ed754a7f76e");
});

test("open recall measures the exact source document even when citations repeat", () => {
  const file = readFileSync(new URL("./fixtures/search-recall-v1.json", import.meta.url));
  const rows = JSON.parse(file);
  assert.equal(rows.length, 48);
  for (const sample of ["topic", "year"]) assert.equal(rows.filter(row => row.sample === sample).length, 24);
  assert.equal(new Set(rows.map(row => row.documentHash)).size, rows.length);
  assert.equal(new Set(rows.map(row => row.paraphrase)).size, rows.length);
  for (const row of rows) {
    assert.match(row.documentHash, /^[a-f0-9]{64}$/);
    assert.ok(row.evidence.length && !row.paraphrase.toUpperCase().includes(row.citation));
  }
  assert.equal(createHash("sha256").update(file).digest("hex"),
    "44d79f92f0883987bbf6247acaead0dfbff9406c0f06efa9406247793576d023");
});
