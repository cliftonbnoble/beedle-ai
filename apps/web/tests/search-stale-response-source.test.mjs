import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import path from "node:path";

const searchPagePath = path.resolve(process.cwd(), "src/app/search/page.tsx");
const apiPath = path.resolve(process.cwd(), "src/lib/api.ts");

test("search page aborts older requests and ignores stale responses", async () => {
  const src = await fs.readFile(searchPagePath, "utf8");
  const api = await fs.readFile(apiPath, "utf8");

  assert.match(src, /useRef/);
  assert.match(src, /searchRequestRef/);
  assert.match(src, /new AbortController\(\)/);
  assert.match(src, /searchRequestRef\.current\.controller\?\.abort\(\)/);
  assert.match(src, /runSearch\(payload, \{ signal: controller\.signal \}\)/);
  assert.match(src, /searchRequestRef\.current\.id !== requestId/);
  assert.match(src, /return "stale"/);
  assert.match(api, /runSearch\(input: SearchRequest, options: \{ signal\?: AbortSignal \} = \{\}\)/);
  assert.match(api, /signal: options\.signal/);
});

test("a search address with a query runs the search on load and returns to the opened decision", async () => {
  const src = await fs.readFile(searchPagePath, "utf8");
  const css = await fs.readFile(path.resolve(process.cwd(), "src/app/globals.css"), "utf8");

  // The page starts in the loading state for such an address, so "Ready to search." never shows first.
  assert.match(src, /const \[restoresSearchFromUrl\] = useState\(\(\) => \(searchParams\.get\("query"\) \|\| ""\)\.trim\(\)\.length >= 2\);/);
  assert.match(src, /const \[loading, setLoading\] = useState\(restoresSearchFromUrl\);/);
  assert.match(src, /if \(restoresSearchFromUrl && canSubmit\) void submitSearch\(\);\s*else setLoading\(false\);/);
  // The form and the restore share one runner, so both go through the stale-response guard.
  assert.equal(src.match(/await executeSearch\(limit\)/g)?.length, 1);
  assert.match(src, /await submitSearch\(\);\s*\}/);
  // Only a restore returns to a decision; a search from the form drops that.
  assert.match(src, /useRef\(restoresSearchFromUrl && Boolean\(activeResultDocumentId\)\)/);
  assert.match(src, /event\.preventDefault\(\);\s*returnToSelectedResult\.current = false;/);
  // A search from the form moves the page only when its results would otherwise start above the window
  // (the filter rail stays in view down the list); a restore never takes this path.
  assert.match(src, /returnToSelectedResult\.current = false;\s*showResultsFromTop\.current = true;/);
  assert.equal(src.match(/showResultsFromTop\.current = true/g)?.length, 1);
  assert.match(src, /if \(!showResultsFromTop\.current \|\| loading\) return;\s*showResultsFromTop\.current = false;/);
  assert.match(src, /if \(response && region && region\.getBoundingClientRect\(\)\.top < 0\) region\.scrollIntoView\(\{ block: "start" \}\);/);
  assert.match(src, /scrollIntoView\(\{ block: "start" \}\)/);
  assert.match(css, /\.search-result-card\s*\{[^}]*scroll-margin-top: calc\(var\(--search-summary-height, 7rem\) \+ 1\.4rem\);/);
  assert.match(src, /setProperty\("--search-summary-height"/);
});
