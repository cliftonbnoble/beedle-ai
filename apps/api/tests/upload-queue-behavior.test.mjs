// Drives the upload queue's browser script against a minimal stand-in page. File names are invented.
import assert from "node:assert/strict";
import test from "node:test";
import { loadTs } from "./helpers/load-ts.mjs";

const { corpusUploadBatchClient } = loadTs("src/corpus-upload-batch-client.ts");
const { corpusUploadPage } = loadTs("src/corpus-upload-page.ts");

function element(tag) {
  const node = {
    tag, children: [], listeners: {}, attributes: {}, textContent: "", className: "", value: "", disabled: false, files: [],
    append(...nodes) { node.children.push(...nodes); },
    replaceChildren(...nodes) { node.children = nodes; },
    setAttribute(name, value) { node.attributes[name] = value; },
    addEventListener(type, listener) { (node.listeners[type] ??= []).push(listener); },
    dispatch(type) { for (const listener of node.listeners[type] ?? []) listener({ preventDefault() {} }); }
  };
  return node;
}
const walk = (node, out = []) => { out.push(node); for (const child of node.children) walk(child, out); return out; };

async function queueWith(names) {
  const page = Object.fromEntries(["upload-form", "decision-file", "upload-items", "submit-upload", "picker-summary"].map(id => [id, element(id)]));
  const store = new Map();
  globalThis.document = { getElementById: id => page[id], createElement: element };
  globalThis.sessionStorage = { getItem: key => store.get(key) ?? null, setItem: (key, value) => store.set(key, value) };
  const announced = [];
  const start = new Function(`return (${corpusUploadBatchClient})`)();
  start(512 * 1024, async () => { throw new Error("no network in this test"); }, message => announced.push(message));
  assert.equal(page["picker-summary"].textContent, "No files in the queue");
  page["decision-file"].files = names.map(name => new File(["# Findings of Fact\n\nA synthetic decision filed as " + name + "."], name, { type: "text/markdown" }));
  page["decision-file"].dispatch("change");
  for (let attempt = 0; attempt < 50 && !announced.length; attempt += 1) await new Promise(resolve => setTimeout(resolve, 10));
  await new Promise(resolve => setTimeout(resolve, 10));
  return { page, announced };
}

test("each queued file is one row with its title, case number and jurisdiction filled in, and the queue says how many files it holds", async () => {
  const { page } = await queueWith(["T000123 Decision.md", "l000456.md", "appeal notes.md"]);
  assert.equal(page["picker-summary"].textContent, "3 files in the queue");
  const rows = page["upload-items"].children;
  assert.equal(rows.length, 3);
  const values = rows.map(row => walk(row).filter(node => node.tag === "input").map(input => [input.name, input.value]));
  assert.deepEqual(values[0], [["title", "T000123 Decision"], ["citation", "T000123"], ["jurisdiction", "San Francisco Rent Board"], ["decisionDate", ""]]);
  assert.deepEqual(values[1].slice(1, 3), [["citation", "L000456"], ["jurisdiction", "San Francisco Rent Board"]]);
  assert.deepEqual(values[2].slice(1, 2), [["citation", ""]]);
  const state = row => walk(row).find(node => node.className === "upload-state").textContent;
  assert.equal(state(rows[0]), "Details filled from the file name. Check them before sending.");
  assert.equal(state(rows[2]), "Add the citation or case number.");
  // The row's name, status and actions share its first line.
  assert.deepEqual(rows[0].children.map(node => node.className), ["upload-row-head", "upload-details"]);
});

test("a number inside a longer number is not a case number", async () => {
  const { page } = await queueWith(["T0001234 notes.md", "XT000123.md"]);
  const citations = page["upload-items"].children.map(row => walk(row).find(node => node.name === "citation").value);
  assert.deepEqual(citations, ["", ""]);
});

test("the page labels the picker and points it at the queue size instead of the browser's own file text", async () => {
  const html = await corpusUploadPage(true, true, "/").text();
  assert.match(html, /<label class="file-picker__button">Choose original documents<input type="file" id="decision-file"[^>]*aria-describedby="picker-summary file-limit"/);
  assert.match(html, /<span id="picker-summary" class="file-picker__summary">No files in the queue<\/span>/);
  assert.doesNotMatch(html, /gradient/);
});
