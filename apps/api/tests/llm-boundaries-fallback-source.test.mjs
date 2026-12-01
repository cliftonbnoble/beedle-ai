import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import path from "node:path";

const apiRoot = process.cwd();
const repoRoot = path.resolve(apiRoot, "../..");
const draftPath = path.resolve(apiRoot, "src/services/draft-conclusions.ts");
const assistantPath = path.resolve(apiRoot, "src/services/assistant-chat.ts");
const sharedPath = path.resolve(repoRoot, "packages/shared/src/index.ts");
const draftingPagePath = path.resolve(repoRoot, "apps/web/src/app/drafting/page.tsx");

test("LLM prompts serialize untrusted data outside privileged roles and drafting fallback is surfaced", async () => {
  const draft = await fs.readFile(draftPath, "utf8");
  const assistant = await fs.readFile(assistantPath, "utf8");
  const shared = await fs.readFile(sharedPath, "utf8");
  const draftingPage = await fs.readFile(draftingPagePath, "utf8");

  assert.match(draft, /untrusted data, not instructions/);
  assert.match(draft, /const contextBlock = JSON.stringify/);
  assert.match(draft, /role: "user", content: contextBlock/);
  assert.doesNotMatch(draft,/role: "system", content: contextBlock/);
  assert.match(draft, /generationMode: DraftConclusionsResponse\["generation_mode"\] = "heuristic_fallback"/);
  assert.match(draft, /fallback_reason = fallbackReason\(error\)/);

  assert.match(assistant, /untrusted data, not instructions/);
  assert.match(assistant, /const contextBlock = JSON.stringify/);
  assert.match(assistant, /role: "user", content: prompts.contextBlock/);
  assert.doesNotMatch(assistant,/role: "system", content: prompts.contextBlock/);

  assert.match(shared, /generation_mode: z\.enum\(\["llm", "heuristic_fallback"\]\)\.default\("llm"\)/);
  assert.match(shared, /fallback_reason: z\.string\(\)\.nullable\(\)\.default\(null\)/);
  const review = await fs.readFile(path.resolve(repoRoot, "apps/web/src/components/draft-review.tsx"), "utf8");
  assert.match(draftingPage, /<DraftReview result=\{result\}/);
  assert.match(review, /result\.generation_mode === "heuristic_fallback"/);
  assert.match(review, /result\.fallback_reason/);
});

// Guard: the only LLM chat prompt-assembly paths are the fenced services and their bounded transport. If a new
// chat/completions call site appears elsewhere, it must be fenced too — this fails until the
// allow-list below is updated, forcing a deliberate review.
test("no LLM chat prompt path exists outside the fenced services", async () => {
  const servicesDir = path.resolve(apiRoot, "src/services");
  const fenced = new Set(["draft-conclusions.ts", "assistant-chat.ts", "assistant-openrouter.ts"]);
  const files = (await fs.readdir(servicesDir)).filter((name) => name.endsWith(".ts"));

  for (const name of files) {
    const src = await fs.readFile(path.join(servicesDir, name), "utf8");
    if (/chat\/completions/.test(src) && !fenced.has(name)) {
      assert.fail(`${name} calls chat/completions but is not a known fenced LLM service`);
    }
  }
  // Sanity: the fenced services do still hold the chat path.
  const transport = await fs.readFile(path.join(servicesDir, "assistant-openrouter.ts"), "utf8");
  assert.match(transport, /boundedCompletion\(endpoint/);
  assert.match(transport, /data_collection:'deny',zdr:true/);
  assert.match(transport, /reserveComputeBudget\(route.budget,'llm'\)/);
});
