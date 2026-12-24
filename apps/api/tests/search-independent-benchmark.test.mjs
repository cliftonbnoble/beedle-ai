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
