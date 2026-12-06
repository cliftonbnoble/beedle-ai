import test from "node:test";
import assert from "node:assert/strict";
import { loadTs } from "./helpers/load-ts.mjs";

const { assistantChatRequestSchema } = loadTs("../../packages/shared/src/index.ts");
const { prepareAssistantFilters, assistantScopeKey, resolveAssistantRetrieval } = loadTs(
  "src/services/assistant-retrieval-plan.ts"
);

async function makeContext(active = ["doc-a", "doc-b"]) {
  const filters = prepareAssistantFilters(
    assistantChatRequestSchema.parse({ messages: [{ role: "user", content: "mold habitability" }] })
  );
  const scopeKey = await assistantScopeKey(filters);
  return {
    filters,
    scopeKey,
    previous: {
      version: "reference-context-1",
      scopeKey,
      subjectQuery: "mold habitability",
      referenceDocumentIds: ["doc-a", "doc-b", "doc-c"],
      activeDocumentIds: active
    }
  };
}

test("C6: cardinal quantities (2 cases, 3 examples, 5 decisions) run standalone instead of ordinal hijacking", async () => {
  const { filters, scopeKey, previous } = await makeContext();

  for (const question of [
    "Show me 2 cases about mold in windows",
    "Give me 3 examples of habitability rent reductions",
    "Find 5 decisions on owner move-in evictions",
    "What are 2 cases where a landlord was denied a rent increase?"
  ]) {
    const fresh = resolveAssistantRetrieval(question, filters, scopeKey);
    assert.equal(fresh.resolution, "standalone", `fresh: ${question}`);
    const afterPrior = resolveAssistantRetrieval(question, filters, scopeKey, previous);
    assert.equal(afterPrior.resolution, "standalone", `after prior: ${question}`);
  }

  // Genuine ordinals, numbered case references, and standalone numeric selections still resolve cleanly
  assert.equal(resolveAssistantRetrieval("What about the 2nd case?", filters, scopeKey, previous).resolution, "ordinal");
  assert.deepEqual(resolveAssistantRetrieval("What about case 2?", filters, scopeKey, previous).filters.documentIds, ["doc-b"]);
  assert.deepEqual(resolveAssistantRetrieval("What about #3?", filters, scopeKey, previous).filters.documentIds, ["doc-c"]);
  assert.deepEqual(resolveAssistantRetrieval("2", filters, scopeKey, previous).filters.documentIds, ["doc-b"]);
  assert.deepEqual(resolveAssistantRetrieval("What about 2?", filters, scopeKey, previous).filters.documentIds, ["doc-b"]);
  assert.deepEqual(resolveAssistantRetrieval("What about 3?", filters, scopeKey, previous).filters.documentIds, ["doc-c"]);
});

test("H11: standalone legal questions containing it/its/them are not hijacked while short contextual follow-ups keep active case", async () => {
  const { filters, scopeKey, previous } = await makeContext(["doc-a"]);

  for (const question of [
    "When tenants report mold, how does the Board compensate them?",
    "What happens if a landlord ignores a leak and refuses to fix it?",
    "Can a landlord pass through a bond if it wasn't on the lease?",
    "Do landlords have to relocate tenants and pay them moving costs?",
    "If a tenant withholds rent, can the landlord evict them?"
  ]) {
    const fresh = resolveAssistantRetrieval(question, filters, scopeKey);
    assert.equal(fresh.resolution, "standalone", `fresh: ${question}`);
    const afterPrior = resolveAssistantRetrieval(question, filters, scopeKey, previous);
    assert.equal(afterPrior.resolution, "standalone", `after prior: ${question}`);
  }

  // Genuine short contextual follow-ups still resolve cleanly to the active decision
  for (const followup of [
    "What did it hold?",
    "Is it valid?",
    "Did the landlord ever fix it?",
    "Did the tenant pay it?"
  ]) {
    const resolved = resolveAssistantRetrieval(followup, filters, scopeKey, previous);
    assert.equal(resolved.resolution, "pronoun", `follow-up: ${followup}`);
    assert.deepEqual(resolved.filters.documentIds, ["doc-a"], `docId for follow-up: ${followup}`);
  }

  const compareThem = resolveAssistantRetrieval("Compare them", filters, scopeKey, {
    ...previous,
    activeDocumentIds: ["doc-a", "doc-b"]
  });
  assert.equal(compareThem.resolution, "previous_issue");
  assert.deepEqual(compareThem.filters.documentIds, ["doc-a", "doc-b"]);
});
