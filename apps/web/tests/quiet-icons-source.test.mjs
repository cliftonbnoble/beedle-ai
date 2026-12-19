// No decorative "AI" sparkle or chat-bubble icons, and the Uploads feature icons stay centred in their boxes.
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import path from "node:path";

const root = new URL("../src/", import.meta.url);
const read = (file) => fs.readFile(new URL(file, root), "utf8");

async function sourceFiles(dir = root) {
  const entries = await fs.readdir(dir, { withFileTypes: true });
  const files = await Promise.all(entries.map((entry) => {
    const url = new URL(entry.name + (entry.isDirectory() ? "/" : ""), dir);
    return entry.isDirectory() ? sourceFiles(url) : [url];
  }));
  return files.flat().filter((url) => /\.(tsx?|css)$/.test(path.extname(url.pathname)));
}

test("no sparkle icons anywhere in the web app", async () => {
  for (const file of await sourceFiles()) {
    assert.doesNotMatch(await fs.readFile(file, "utf8"), /\bSparkles?\b|\bWandSparkles\b|✨/, file.pathname);
  }
});

test("the search empty state and the Assistant's first screen are text, without icon tiles", async () => {
  const [search, assistant, css] = await Promise.all([read("app/search/page.tsx"), read("app/case-assistant/assistant-client.tsx"), read("app/globals.css")]);
  assert.doesNotMatch(search, /search-ready-card__icon/);
  assert.doesNotMatch(css, /search-ready-card__icon/);
  assert.doesNotMatch(assistant, /assistant-welcome__emblem|MessageSquareText|assistant-examples__icon/);
  assert.match(assistant, /<button key=\{question\} type="button"[^>]*>[\s\S]*?\{question\}\s*<\/button>/);
});

test("the Uploads description rule does not reach the icon box, which keeps its centring grid", async () => {
  const css = await read("app/globals.css");
  assert.doesNotMatch(css, /\.upload-portal-spec span\s*\{/);
  assert.match(css, /\.upload-portal-spec > div > span\s*\{\s*display: block;/);
  assert.match(css, /\.upload-portal-spec__icon\s*\{[^}]*display: grid;[^}]*place-items: center;/);
});
