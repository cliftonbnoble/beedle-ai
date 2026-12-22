import { readServiceBoundary } from './helpers/service-boundary-source.mjs';
import { loadTs } from "./helpers/load-ts.mjs";
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { loadTrustedActivatedDocumentIds } from "../scripts/retrieval-live-search-qa-utils.mjs";

test("trusted-id loader prefers rollback state over stale batch-activation trustedAfter set", async () => {
  const tmp = await fs.mkdtemp(path.join(os.tmpdir(), "retrieval-baseline-restoration-"));
  try {
    await fs.writeFile(
      path.join(tmp, "retrieval-batch-activation-report.json"),
      JSON.stringify({ manifests: { trustedAfterDocIds: ["doc_a", "doc_b", "doc_c"] } }, null, 2)
    );
    await fs.writeFile(
      path.join(tmp, "retrieval-batch-rollback-report.json"),
      JSON.stringify({ summary: { rollbackVerificationPassed: true, removedDocumentCount: 10 } }, null, 2)
    );
    await fs.writeFile(
      path.join(tmp, "retrieval-activation-write-report.json"),
      JSON.stringify({ documentsActivated: [{ documentId: "doc_a" }, { documentId: "doc_b" }] }, null, 2)
    );

    const loaded = await loadTrustedActivatedDocumentIds({ reportsDir: tmp });
    assert.deepEqual(loaded.trustedDocumentIds, ["doc_a", "doc_b"]);
    assert.ok(!loaded.sources.includes("batch_activation_report"));
  } finally {
    await fs.rm(tmp, { recursive: true, force: true });
  }
});

test("case-level searches keep only the highest ranked passage per document", () => {
  const { diversify } = loadTs("src/services/search-candidates.ts");
  const candidate = (documentId, chunkId) => ({
    row: { documentId, chunkId, citation: "same", chunkText: "same passage" },
    diagnostics: { why: [] }
  });
  for (const queryType of ["rules_ordinance", "index_code", "citation_lookup", "keyword", "exact_phrase"]) {
    // Equal citations or excerpts are not a reason to hide a different decision.
    const rows = [candidate("a", "first"), candidate("a", "later"), candidate("b", "other")];
    const kept = diversify(rows, { queryType, filters: {} }, 10);
    assert.deepEqual(kept.map(item => item.row.chunkId), ["first", "other"], queryType);
  }
});

test("ranking still compresses scores monotonically before the decision layer", async () => {
  const src = await readServiceBoundary(path.resolve(process.cwd(), "src/services/search-ranking.ts"));
  assert.match(src, /rerank = Math\.pow\(Math\.max\(0, rerank\), 0\.6\);/);
});
