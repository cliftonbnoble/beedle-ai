// Offline only. Pass a JSON array of 32 ordered local SQLite filenames.
// Run the partitioned reader pipeline without creating sessions or contacting a Worker.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { existsSync, readFileSync, realpathSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { isMainThread, parentPort, Worker, workerData } from "node:worker_threads";
import { loadTs } from "../tests/helpers/load-ts.mjs";
import { corpusPartitionBinding } from "./lib/corpus-partition-contract.mjs";

const mode = isMainThread ? process.argv[3] : workerData.mode;
assert([undefined, "--transfer", "--recall"].includes(mode), "Unknown benchmark option");
const fixture = mode === "--recall" ? "search-recall-v1.json"
  : mode === "--transfer" ? "search-transfer-v1.json" : "search-independent-v1.json";
const file = readFileSync(new URL("../tests/fixtures/" + fixture, import.meta.url));
const suite = JSON.parse(file);
const sha256 = value => createHash("sha256").update(value).digest("hex");
const fingerprint = sha256(file);
const types = mode === "--recall" ? ["paraphrase"] : ["fragment", "paraphrase", "supported", "reversed", "citation"];
const tasks = suite.flatMap(({ citation, evidence, ...questions }, index) =>
  types.filter(type => type === "citation" || questions[type]).map(type =>
    ({ index, type, citation, evidence, query: type === "citation" ? citation : questions[type] })));

function adapter(db) {
  return {
    prepare(sql) {
      assert.match(sql, /^\s*(?:WITH|SELECT)\b/i);
      const execute = (method, args) => {
        const bindings = /\?\d+/.test(sql)
          ? [Object.fromEntries(args.map((v, i) => ["?" + (i + 1), v]))] : args;
        return db.prepare(sql)[method](...bindings);
      };
      return {
        args: [],
        bind(...args) { return { ...this, args }; },
        async all() { return { results: execute("all", this.args), success: true, meta: {} }; },
        async first(column) {
          const row = execute("get", this.args);
          return (column ? row?.[column] : row) ?? null;
        }
      };
    },
    batch: statements => Promise.all(statements.map(s => s.all()))
  };
}

function localEnvironment(dbs) {
  const env = { VECTOR_LIFECYCLE_READY: "false", VECTOR_FILTERS_READY: "false" };
  const targets = new Map(suite.map(row => [row.citation, row]));
  const found = new Set();
  let documents = 0, passages = 0;
  const partitions = dbs.map((db, index) => {
    const binding = corpusPartitionBinding(index);
    env[binding] = adapter(db);
    const docs = db.prepare("SELECT id, citation FROM documents").all();
    const count = docs.length;
    const anchors = db.prepare("SELECT citation_anchor FROM search_phrase_content WHERE active=1 AND document_id=?");
    for (const { id, citation } of docs) {
      assert.equal(parseInt(sha256(id).slice(0, 8), 16) % 32, index, "Check partition ordering");
      const target = targets.get(citation);
      if (!target || (target.documentHash && target.documentHash !== sha256(id))) continue;
      assert(!found.has(citation), "Ambiguous reference citation");
      found.add(citation);
      const active = new Set(anchors.all(id).map(row => row.citation_anchor));
      assert(target.evidence.every(key => active.has(citation + "#" + key)), "Missing reference passage");
    }
    documents += count;
    passages += db.prepare("SELECT count(*) n FROM search_chunks_fts_docsize").get().n;
    const { revision } = db.prepare("SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1").get();
    return { index, binding, revision, documents: count, publishedDocuments: count };
  });
  assert.equal(found.size, targets.size, "Missing reference decision");
  assert.deepEqual([documents, passages], [14031, 466210], "Use the complete v1 reference corpus");
  // Synthetic test manifest only, without hosted identifiers, bindings or secrets.
  env.CORPUS_PARTITIONS_JSON = JSON.stringify({
    version: 1, partitionCount: 32, readOnly: true, restoreOwnerId: "11111111-1111-4111-8111-111111111111",
    restorePlanSha256: sha256(JSON.stringify(partitions)), sourceManifestSha256: fingerprint,
    catalogVersion: "local", catalogSha256: sha256("local"),
    documents, publishedDocuments: documents, partitions
  });
  return env;
}

async function run({ files, work }) {
  const dbs = [];
  try {
    for (const path of files) {
      assert(!["-wal", "-journal"].some(ext => existsSync(path + ext)), "Use closed copies");
      const db = new DatabaseSync(path, { readOnly: true });
      dbs.push(db);
      db.exec("PRAGMA query_only=ON");
    }
    const env = localEnvironment(dbs);
    const service = name => loadTs("src/services/" + name + ".ts");
    const { runPartitionedSearch } = service("search-partitions");
    const { searchBudgetEnvironment } = service("search-work-budget");
    const { openKeywordText } = service("search-text");
    const { rankingVersionFor } = service("search-sessions");
    const { searchRequestSchema } = loadTs("../../packages/shared/src/index.ts");
    const rows = [];
    for (const { index, type, query, citation, evidence } of work) {
      const request = searchRequestSchema.parse({ query, limit: 12, filters: { approvedOnly: false },
        snippetMaxLength: 1200, corpusMode: "trusted_plus_provisional" });
      const { results } = await runPartitionedSearch(searchBudgetEnvironment(env),
        { ...request, query: openKeywordText(request.query) }, "search");
      const anchors = evidence.map(a => citation + "#" + a);
      const expected = suite[index].documentHash;
      const location = results.findIndex(r => r.citation === citation && (!expected || sha256(r.documentId) === expected));
      const hit = results[location];
      const first = results[0];
      rows.push({ index, type, target: citation, rank: location < 0 ? null : location + 1,
        referencePassage: !!hit && anchors.includes(hit.citationAnchor),
        targetPassage: hit?.citationAnchor ?? null, targetNotice: hit?.judicialEvidence ?? null,
        resultHash: sha256(JSON.stringify(results.map(r => r.documentId))),
        first: first?.citationAnchor ?? null, evidence: first?.judicialEvidence ?? null,
        pageHash: sha256(JSON.stringify(results.slice(0, 12).map(r => [r.documentId, r.citationAnchor]))),
        excerptHash: sha256(first?.matchedPassage?.snippet ?? first?.snippet ?? ""),
        rankingVersion: rankingVersionFor(env) });
    }
    return rows;
  } finally {
    for (const db of dbs) db.close();
  }
}

if (isMainThread) {
  assert.equal(process.argv.length, mode ? 4 : 3, "Pass a local partition paths JSON file");
  const files = JSON.parse(readFileSync(process.argv[2], "utf8")).map(p => realpathSync(p));
  assert.equal(files.length, 32);
  assert.equal(new Set(files).size, 32);
  const jobs = 4;
  const batches = await Promise.all(Array.from({ length: jobs }, (_, i) => new Promise((resolve, reject) => {
    const work = tasks.filter((_, j) => j % jobs === i);
    const worker = new Worker(new URL(import.meta.url), { workerData: { files, work, mode } });
    worker.once("message", resolve);
    worker.once("error", reject);
    worker.once("exit", code => { if (code) reject(new Error("Benchmark worker exited " + code)); });
  })));
  const rows = batches.flat().sort((a, b) => a.index - b.index || types.indexOf(a.type) - types.indexOf(b.type));
  assert.equal(rows.length, tasks.length);
  // A reversed question can legitimately retrieve the case. Review its evidence
  // separately, never count the absence of that case as a success.
  const scores = {};
  for (const type of types) {
    const subset = rows.filter(r => r.type === type);
    if (!subset.length) continue;
    const page = subset.filter(r => r.rank && r.rank <= 12);
    scores[type] = { count: subset.length, first: subset.filter(r => r.rank === 1).length,
      page: page.length, referenceOnPage: page.filter(r => r.referencePassage).length,
      retrieved: subset.filter(r => r.rank).length };
  }
  console.log(JSON.stringify({ fingerprint, scores, rows }, null, 2));
} else {
  parentPort.postMessage(await run(workerData));
}
