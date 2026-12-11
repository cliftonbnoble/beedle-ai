import test from "node:test";
import assert from "node:assert/strict";
import { loadTs } from "./helpers/load-ts.mjs";

const { caseAssistantSearchPlan } = loadTs("src/services/case-assistant.ts");

const none = { rules_sections: [], ordinance_sections: [] };

test("one selected section of each kind is searched exactly as before: every query under that section", () => {
  const queries = ["heat hot water notice", "G27", "6.15C", "37.9(a)(8)", "habitability"];
  assert.deepEqual(caseAssistantSearchPlan(queries, "decision_docx", none), queries.map((query) => ({ query, rulesSection: undefined, ordinanceSection: undefined })));
  assert.deepEqual(
    caseAssistantSearchPlan(queries, "decision_docx", { rules_sections: ["6.15C"], ordinance_sections: ["37.9(a)(8)"] }),
    queries.map((query) => ({ query, rulesSection: "6.15C", ordinanceSection: "37.9(a)(8)" }))
  );
  // A section listed twice is one section.
  assert.deepEqual(
    caseAssistantSearchPlan(queries, "decision_docx", { rules_sections: ["6.15C", "6.15C"], ordinance_sections: [] }),
    queries.map((query) => ({ query, rulesSection: "6.15C", ordinanceSection: undefined }))
  );
});

test("every selected section is searched, the query built from the facts first", () => {
  const plan = caseAssistantSearchPlan(["facts", "6.15C", "1.21"], "decision_docx", { rules_sections: ["6.15C", "1.21"], ordinance_sections: [] });
  assert.deepEqual(plan, [
    { query: "facts", rulesSection: "6.15C", ordinanceSection: undefined },
    { query: "facts", rulesSection: "1.21", ordinanceSection: undefined },
    { query: "6.15C", rulesSection: "6.15C", ordinanceSection: undefined },
    { query: "1.21", rulesSection: "6.15C", ordinanceSection: undefined },
    { query: "6.15C", rulesSection: "1.21", ordinanceSection: undefined },
    { query: "1.21", rulesSection: "1.21", ordinanceSection: undefined }
  ]);

  // Rules and ordinance sections together: a decision must cite one of each, so every pair is a search.
  const pairs = caseAssistantSearchPlan(["facts"], "decision_docx", { rules_sections: ["6.15C", "1.21"], ordinance_sections: ["37.2(r)", "37.9(a)(8)"] });
  assert.deepEqual(pairs.map(({ rulesSection, ordinanceSection }) => `${rulesSection} + ${ordinanceSection}`), [
    "6.15C + 37.2(r)", "6.15C + 37.9(a)(8)", "1.21 + 37.2(r)", "1.21 + 37.9(a)(8)"
  ]);
});

test("the plan never exceeds the eight searches a file type had before", () => {
  const queries = ["facts", "a", "b", "c", "d", "e", "f", "g"];
  const three = caseAssistantSearchPlan(queries, "decision_docx", { rules_sections: ["r1", "r2", "r3"], ordinance_sections: [] });
  assert.equal(three.length, 8);
  // The facts are searched under all three sections, and the rest of the budget keeps the first section's searches.
  assert.deepEqual(three.slice(0, 3), ["r1", "r2", "r3"].map((rulesSection) => ({ query: "facts", rulesSection, ordinanceSection: undefined })));
  assert.deepEqual(three.slice(3).map(({ query, rulesSection }) => `${query}@${rulesSection}`), ["a@r1", "b@r1", "c@r1", "d@r1", "e@r1"]);

  const many = caseAssistantSearchPlan(queries, "decision_docx", { rules_sections: Array.from({ length: 50 }, (_, index) => `r${index}`), ordinance_sections: ["o1", "o2"] });
  assert.equal(many.length, 8);
  assert.ok(many.every(({ query }) => query === "facts"));
  assert.equal(new Set(many.map(({ rulesSection, ordinanceSection }) => `${rulesSection}+${ordinanceSection}`)).size, 8);
});

test("law searches carry no section filter, and no query means no search", () => {
  const sections = { rules_sections: ["6.15C", "1.21"], ordinance_sections: ["37.2(r)"] };
  assert.deepEqual(caseAssistantSearchPlan(["facts", "6.15C"], "law_pdf", sections), [
    { query: "facts", rulesSection: undefined, ordinanceSection: undefined },
    { query: "6.15C", rulesSection: undefined, ordinanceSection: undefined }
  ]);
  assert.deepEqual(caseAssistantSearchPlan([], "decision_docx", sections), []);
});
