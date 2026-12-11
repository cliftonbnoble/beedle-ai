import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import path from "node:path";

const dashboardPath = path.resolve(process.cwd(), "src/components/dashboard-home.tsx");
const statusPillPath = path.resolve(process.cwd(), "src/components/status-pill.tsx");
const addDecisionPath = path.resolve(process.cwd(), "src/components/add-decision-placeholder.tsx");
const appShellPath = path.resolve(process.cwd(), "src/components/app-shell.tsx");
const layoutPath = path.resolve(process.cwd(), "src/app/layout.tsx");

test("dashboard avoids fake model readiness and placeholder upload status claims", async () => {
  const dashboard = await fs.readFile(dashboardPath, "utf8");
  const statusPill = await fs.readFile(statusPillPath, "utf8");
  const addDecision = await fs.readFile(addDecisionPath, "utf8");

  assert.doesNotMatch(dashboard, /Claude Opus|Gemini Pro|GPT-4O Legal/);
  assert.doesNotMatch(dashboard, /AI Intelligence|Model readiness|Systems operational|dashboard-chart|model-row|status-badge/);
  assert.match(dashboard, /Operational Views/);
  assert.match(dashboard, /href: "\/admin\/retrieval"/);
  assert.match(dashboard, /href: "\/admin\/ingestion"/);
  assert.match(dashboard, /href: "\/admin\/references"/);
  assert.match(statusPill, /stateLabel = "READY"/);
  assert.doesNotMatch(statusPill, /stateLabel = "ONLINE"/);
  assert.match(addDecision, /stateLabel="PLANNED"/);
});

// WEB-07: a failed summary fetch must not leave a permanent fake-loading ellipsis — the metric shows an
// explicit "unavailable" state instead: a dash in place of the number and a label that says the count is unavailable.
test("dashboard metrics surface failure instead of loading forever", async () => {
  const src = await fs.readFile(dashboardPath, "utf8");
  assert.match(src, /const \[summaryFailed, setSummaryFailed\] = useState\(false\)/);
  assert.match(src, /setSummaryFailed\(true\)/);
  assert.match(src, /summaryFailed \? "—" : "…"/);
  assert.match(src, /summaryFailed && !summary \? "Decision count unavailable" : "Decisions searchable"/);
});

test("dashboard uses the simplified title without a redundant eyebrow", async () => {
  const src = await fs.readFile(dashboardPath, "utf8");

  assert.match(src, /<h1 className="page-title">Dashboard<\/h1>/);
  assert.doesNotMatch(src, /Judicial Dashboard|Chamber Overview/);
});

test("the Beedle AI brand is concise and links back to the dashboard", async () => {
  const appShell = await fs.readFile(appShellPath, "utf8");
  const layout = await fs.readFile(layoutPath, "utf8");

  assert.match(appShell, /const BrandLink = protectedAssistant \? "a" : Link/);
  assert.match(appShell, /<BrandLink href="\/dashboard" className="app-sidebar__brand" aria-label="Go to Beedle AI home">/);
  assert.match(appShell, /<p className="app-sidebar__title">Beedle AI<\/p>/);
  assert.match(layout, /title: "Beedle AI"/);
  assert.doesNotMatch(`${appShell}\n${layout}`, /Beedle AI Companion|Quiet Authority/);
});
