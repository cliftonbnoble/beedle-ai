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

  // Codex re-review P2 #4: when APP_SITE_ORIGIN is omitted, omit the Back link so no 404 link is rendered
  const envNoOrigin = { ...env, APP_SITE_ORIGIN: undefined };
  const pageNoOrigin = await gateway.fetch(new Request(origin + "/ingest/upload"), envNoOrigin, access());
  assert.equal(pageNoOrigin.status, 200);
  const htmlNoOrigin = await pageNoOrigin.text();
  assert.doesNotMatch(htmlNoOrigin, /Back to Beedle AI/);
  assert.doesNotMatch(htmlNoOrigin, /href="\/dashboard"/);
  const missingDashboard = await gateway.fetch(new Request(origin + "/dashboard"), envNoOrigin, access());
  assert.equal(missingDashboard.status, 404);
});

test("H16 & M11 & Codex P2 #5/#6/#1: batch client requires pre_admission_rejected code before clearing slot", async () => {
  assert.match(corpusUploadBatchClient, /setAttribute\('aria-required', 'true'\)/);
  assert.doesNotMatch(corpusUploadBatchClient, /input\.required\s*=/);
  assert.match(
    corpusUploadBatchClient,
    /if \(result && result\.code === 'pre_admission_rejected' && typeof result\.error === 'string' && result\.error\.trim\(\)\)/
  );
  assert.match(corpusUploadBatchClient, /row\.slot = null;\s*change\(row, 'queued'/);
  assert.match(corpusUploadBatchClient, /readJsonSafe/);
  assert.match(corpusUploadBatchClient, /hasIncomplete/);
  assert.doesNotThrow(() => new Function(`(${corpusUploadBatchClient})`));

  // Verify handleMultipartUpload stamps code: "pre_admission_rejected" ONLY before upload() admission,
  // and does NOT stamp it when a RequestValidationError occurs after admission/receipt creation (Codex P2 #3).
  const { handleMultipartUpload } = loadTs("src/routes/ingest.ts");
  const { RequestValidationError } = loadTs("src/lib/http.ts");
  const badForm = new FormData();
  const res = await handleMultipartUpload(
    new Request("https://upload.example.test/ingest/decision-upload", { method: "POST", body: badForm }),
    async () => {
      assert.fail("must reject before upload callback");
    },
    "decision_docx"
  );
  assert.equal(res.status, 400);
  const body = await res.json();
  assert.equal(body.code, "pre_admission_rejected");

  const admittedForm = new FormData();
  admittedForm.set("file", new File(["# Order\n\nBody"], "decision.md", { type: "text/markdown" }), "decision.md");
  admittedForm.set("title", "Large Decision");
  admittedForm.set("citation", "T240999");
  admittedForm.set("jurisdiction", "San Francisco");
  const postAdmissionRes = await handleMultipartUpload(
    new Request("https://upload.example.test/ingest/decision-upload", {
      method: "POST",
      headers: { "Idempotency-Key": "11111111-1111-4111-8111-111111111111" },
      body: admittedForm
    }),
    async () => {
      throw new RequestValidationError("The upload exceeds the private intake indexing budget");
    },
    "decision_docx"
  );
  assert.equal(postAdmissionRes.status, 400);
  const postBody = await postAdmissionRes.json();
  assert.equal(postBody.code, undefined, "post-admission 400 must NOT claim pre_admission_rejected so receipt key stays intact");

  // Codex Fix 15 P2: whitespace-only Markdown fails source validation BEFORE receipt creation and MUST carry pre_admission_rejected
  const { ingestDocumentBytes } = loadTs("src/services/ingest.ts");
  const { memoryD1 } = await import("./helpers/d1-memory.mjs");
  const { DB, sqlite } = memoryD1();
  try {
    const blankForm = new FormData();
    blankForm.set("file", new File(["   \n\t  "], "blank.md", { type: "text/markdown" }), "blank.md");
    blankForm.set("title", "Blank Decision");
    blankForm.set("citation", "T240998");
    blankForm.set("jurisdiction", "San Francisco");
    const blankRes = await handleMultipartUpload(
      new Request("https://upload.example.test/ingest/decision-upload", {
        method: "POST",
        headers: { "Idempotency-Key": "22222222-2222-4222-8222-222222222222" },
        body: blankForm
      }),
      (payload, bytes) => ingestDocumentBytes({ DB }, { ...payload, performVectorUpsert: false }, bytes),
      "decision_docx"
    );
    assert.equal(blankRes.status, 400);
    const blankBody = await blankRes.json();
    assert.equal(blankBody.code, "pre_admission_rejected", "whitespace-only Markdown rejection before reservation must carry pre_admission_rejected");
    const receiptCount = sqlite.prepare("SELECT COUNT(*) as n FROM ingestion_requests").get().n;
    assert.equal(receiptCount, 0, "no receipt may be created for whitespace-only Markdown rejection");
  } finally {
    sqlite.close();
  }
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
