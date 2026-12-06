import test from "node:test";
import assert from "node:assert/strict";
import { loadTs } from "./helpers/load-ts.mjs";

const { default: gateway } = loadTs("src/corpus-upload-gateway.ts");
const { corpusUploadBatchClient } = loadTs("src/corpus-upload-batch-client.ts");
const { parseMarkdownDocument } = loadTs("src/services/parser.ts");

const origin = "https://upload.example.test";
const access = (email = "operator@example.test", aud = "app-audience") => ({
  access: { aud, getIdentity: async () => ({ email }) }
});

test("C7: pausing UPLOADS_ENABLED blocks new uploads and upload keys while keeping draft review/approval reachable", async () => {
  const forwardedPaths = [];
  const env = {
    UPLOAD_ORIGIN: origin,
    UPLOAD_ACCESS_AUD: "app-audience",
    UPLOAD_OPERATOR_EMAIL: "operator@example.test",
    UPLOADS_ENABLED: "false",
    CORPUS_DRAFT_APPROVALS: "true",
    CORPUS_UPLOAD_INTAKE: {
      async fetch(request) {
        forwardedPaths.push(new URL(request.url).pathname);
        return new Response(JSON.stringify({ ok: true }), { status: 200, headers: { "content-type": "application/json" } });
      }
    }
  };

  // New uploads and upload-key allocations are paused (503)
  assert.equal(
    (await gateway.fetch(new Request(origin + "/ingest/decision-upload", { method: "POST", body: "x", headers: { "X-Beedle-Upload": "1" } }), env, access())).status,
    503
  );
  assert.equal((await gateway.fetch(new Request(origin + "/ingest/upload-key"), env, access())).status, 503);

  // Existing draft review and approval remain reachable
  const id = "a".repeat(64);
  assert.equal((await gateway.fetch(new Request(origin + `/ingest/requests/${id}/draft`), env, access())).status, 200);
  assert.equal(
    (
      await gateway.fetch(
        new Request(origin + `/ingest/requests/${id}/approval`, {
          method: "POST",
          body: "{}",
          headers: { Origin: origin, "Sec-Fetch-Site": "same-origin", "X-Beedle-Review": "1" }
        }),
        env,
        access()
      )
    ).status,
    200
  );
  assert.deepEqual(forwardedPaths, [`/ingest/requests/${id}/draft`, `/ingest/requests/${id}/approval`]);
});

test("H15: Back to Beedle AI resolves to configured site origin and /dashboard redirects cleanly", async () => {
  const env = {
    UPLOAD_ORIGIN: origin,
    APP_SITE_ORIGIN: "https://beedle-ai.pages.dev",
    UPLOAD_ACCESS_AUD: "app-audience",
    UPLOAD_OPERATOR_EMAIL: "operator@example.test",
    UPLOADS_ENABLED: "true",
    CORPUS_UPLOAD_INTAKE: { fetch() { assert.fail("unexpected intake"); } }
  };

  const page = await gateway.fetch(new Request(origin + "/ingest/upload"), env, access());
  assert.equal(page.status, 200);
  const html = await page.text();
  assert.match(html, /href="https:\/\/beedle-ai\.pages\.dev\/dashboard"/);

  const redirect = await gateway.fetch(new Request(origin + "/dashboard"), env, access());
  assert.equal(redirect.status, 302);
  assert.equal(redirect.headers.get("location"), "https://beedle-ai.pages.dev/dashboard");
});

test("H16 & M11 & Codex P2 #5/#6: batch client avoids blocking native required, preserves slot on unreadable 4xx, and flags incomplete batches", () => {
  assert.match(corpusUploadBatchClient, /setAttribute\('aria-required', 'true'\)/);
  assert.doesNotMatch(corpusUploadBatchClient, /input\.required\s*=/);
  assert.match(corpusUploadBatchClient, /if \(result && typeof result\.error === 'string' && result\.error\.trim\(\)\)/);
  assert.match(corpusUploadBatchClient, /row\.slot = null;\s*change\(row, 'queued'/);
  assert.match(corpusUploadBatchClient, /readJsonSafe/);
  assert.match(corpusUploadBatchClient, /hasIncomplete/);
  assert.doesNotThrow(() => new Function(`(${corpusUploadBatchClient})`));
});

test("H5 & Codex P2 #9 / Claude H5: parser recovers ORDER: and DOCX run-merged headings without splitting ORDERED/WORK ORDER/ORDINANCE/RULES", () => {
  const markdown = [
    "# Findings of Fact",
    "",
    "THE SAN FRANCISCO RENT STABILIZATION ORDINANCE AND RULES AND REGULATIONS APPLY. THE WORK ORDER WAS COMPLETED AND IT IS HEREBY ORDERED THAT RENT REMAINS UNCHANGED.",
    "",
    "It was decided. ORDER: The landlord shall refund the tenant for the overcharges collected in 2019.",
    "",
    "The hearing closed in 2019 CONCLUSIONS OF LAW The Board finds a substantial decrease in housing services.",
    "",
    "Base rent was $1,200 per month ORDER The tenant's petition for a rent reduction is hereby granted in the amount of $150.00 per month."
  ].join("\n");

  const parsed = parseMarkdownDocument(new TextEncoder().encode(markdown));
  const allParagraphs = parsed.sections.flatMap((section) => section.paragraphs.map((p) => p.text));
  const combined = allParagraphs.join(" | ");

  assert.match(combined, /IT IS HEREBY ORDERED THAT/, "ORDERED must not be split into ORDER + ED");
  assert.match(combined, /THE WORK ORDER WAS COMPLETED/, "WORK ORDER must not be split");
  assert.match(combined, /RENT STABILIZATION ORDINANCE/, "RENT STABILIZATION ORDINANCE must not be split");
  assert.match(combined, /RULES AND REGULATIONS/, "RULES AND REGULATIONS must not be split");

  const headings = parsed.sections.map((section) => section.heading.toUpperCase());
  const orderSections = parsed.sections.filter((section) => section.heading.toUpperCase() === "ORDER");
  assert.ok(orderSections.length >= 2, "both ORDER: colon heading and lowercase DOCX run-merged ORDER heading must be recovered");
  assert.ok(orderSections.some((s) => s.paragraphs.some((p) => p.text.includes("landlord shall refund the tenant"))));
  assert.ok(orderSections.some((s) => s.paragraphs.some((p) => p.text.includes("$150.00 per month"))));
  assert.ok(headings.some((h) => h.includes("CONCLUSIONS OF LAW")), "DOCX run-merged CONCLUSIONS OF LAW heading recovered");
});
