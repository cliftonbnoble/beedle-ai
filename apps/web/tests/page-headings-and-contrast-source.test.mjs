// Each page names itself with one h1, the shared sidebar adds none, and the dashboard's dark panel keeps readable text.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";

const read = (path) => fs.readFile(new URL(`../${path}`, import.meta.url), "utf8");
const PAGES = {
  "src/components/dashboard-home.tsx": "Dashboard",
  "src/app/drafting/page.tsx": "Drafting",
  "src/app/add-decision/page.tsx": "Uploads",
  "src/components/add-decision-placeholder.tsx": "Add Decision",
  "src/app/case-assistant/assistant-client.tsx": "Assistant",
  "src/app/admin/config/page.tsx": "Config Inspection",
  "src/app/admin/references/page.tsx": "Normalized Legal References",
  "src/app/admin/ingestion/page.tsx": "Ingestion QC Admin",
  "src/app/admin/retrieval/page.tsx": "Retrieval Diagnostics"
};

test("the sidebar brand is not a heading, so the page title is the page's only h1", async () => {
  const shell = await read("src/components/app-shell.tsx");
  assert.doesNotMatch(shell, /<h[1-6]\b/);
  for (const [path, title] of Object.entries(PAGES)) {
    const src = await read(path);
    const h1s = src.match(/<h1\b[^>]*>[^<]*<\/h1>/g) ?? [];
    assert.equal(h1s.length, 1, `${path} has one h1`);
    assert.match(h1s[0], new RegExp(`>${title}</h1>$`), path);
  }
});

test("admin controls are named and keep a 3:1 border; the wide ingestion table scrolls from the keyboard", async () => {
  for (const path of ["src/app/admin/config/page.tsx", "src/app/admin/retrieval/page.tsx", "src/app/admin/ingestion/page.tsx"]) {
    const src = await read(path);
    for (const control of src.match(/<(?:input|select)\b(?![^>]*type="checkbox")[^>]*>/g) ?? []) {
      assert.doesNotMatch(control, /border: "1px solid var\(--border\)"/, `${path}: ${control.slice(0, 80)}`);
    }
  }
  assert.match(await read("src/app/admin/config/page.tsx"), /<input aria-label="Case type to resolve"/);
  const retrieval = await read("src/app/admin/retrieval/page.tsx");
  for (const label of ["Query", "Query type", "Index code filter", "Rules section filter", "Ordinance section filter", "Party name filter"])
    assert.match(retrieval, new RegExp(`aria-label="${label}"`));
  assert.match(await read("src/app/admin/ingestion/page.tsx"), /<div role="region" aria-label="Pilot documents table" tabIndex=\{0\} style=\{\{ overflowX: "auto"/);
});

test("the dashboard's dark panel uses light text, an unknown count is a dash, and cards cast no shadow", async () => {
  const css = await read("src/app/globals.css");
  assert.match(css, /\.workspace-card p,\n\.workspace-card \.page-eyebrow--light \{\n  color: rgba\(255, 255, 255, 0\.78\);/);
  assert.doesNotMatch(css, /--shadow-md/);
  const dashboard = await read("src/components/dashboard-home.tsx");
  assert.match(dashboard, /summaryFailed \? "—" : "…"/);
  assert.match(dashboard, /"Decision count unavailable" : "Decisions searchable"/);
  assert.doesNotMatch(dashboard, /"unavailable"/);
});

test("the dashboard tool cards stack from the top so their titles line up, with the link at the foot", async () => {
  const css = await read("src/app/globals.css");
  const card = css.slice(css.indexOf(".action-card {"), css.indexOf("}", css.indexOf(".action-card {")));
  assert.match(card, /justify-content: flex-start;/);
  assert.match(css, /\.action-card \.inline-link \{\n  margin-top: auto;/);
});
