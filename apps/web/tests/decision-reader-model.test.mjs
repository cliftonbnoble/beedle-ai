// Behaviour of the reader's layout model and the Markdown cleanup, on synthetic decisions.
// Every name, address and case number below is invented.
import test from "node:test";
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { loadTs } from "./support/load-ts.mjs";

const require = createRequire(import.meta.url);
const React = require("react");
const { renderToStaticMarkup } = require("react-dom/server");
const model = loadTs("src/lib/decision-reader-model.ts");
const { stripMarkdownResidue, repairDisplayText } = loadTs("src/app/search/text-cleanup.ts");
const { DecisionReader } = loadTs("src/app/search/decision/[documentId]/decision-reader.tsx");

let counter = 0;
function section(sectionId, heading, texts, matched = []) {
  return {
    sectionId,
    canonicalKey: String(heading || "").toLowerCase().replace(/[^a-z]+/g, "_"),
    heading,
    paragraphs: texts.map((text, index) => ({ key: `${sectionId}-p${index + 1}`, text, isMatched: matched.includes(index) }))
  };
}

function sampleDecision() {
  counter += 1;
  return [
    section("law_construed", "Law Construed", ["Ordinance Sections: 37.2(g)", "Index Code: G27"]),
    section("board", "RESIDENTIAL RENT STABILIZATION AND ARBITRATION BOARD", [
      "CITY AND COUNTY OF SAN FRANCISCO",
      "--- | ---",
      "IN RE: 100 EXAMPLE STREET, #1 | CASE NO. T000001",
      "PAT SAMPLE, | HEARING: JANUARY 2, 2020"
    ]),
    section("tenant_petitioner", "TENANT PETITIONER,", ["and |", "SAMPLE PROPERTIES LLC, )"]),
    section("introduction", "INTRODUCTION", ["The tenant filed a petition about a leaking window."]),
    section("findings_of_fact", "FINDINGS OF FACT", ["The window leaked from March to May.", "The landlord repaired it in June."], [0, 1]),
    section("finding_2", "2. The landlord received written notice of the leak on March 3.", ["Mold followed the leak."], [0]),
    section("page_4", "- PAGE 4-", ["The tenant used a fan."]),
    section("conclusions_of_law", "CONCLUSIONS OF LAW", ["The leak was a substantial decrease in housing services."]),
    section("order_1", "1. Petition T000001 is granted.", ["2. The landlord shall refund $120.00."]),
    section("signature", "Alex Q. Example", ["Dated: January 9, 2020"])
  ];
}

const words = (text) => (String(text).replace(/[|]/g, " ").match(/[A-Za-z0-9$%.,;:'’()#/&-]+/g) || []).filter((word) => !/^-+$/.test(word));

test("the caption is one block: no table pipes or rules, every caption word kept, links to each stored section still land", () => {
  const blocks = model.buildReaderBlocks(sampleDecision(), { authorName: "Alex Q. Example" });
  const [caption, lawConstrued] = blocks;
  assert.equal(caption.kind, "caption");
  assert.deepEqual(caption.sectionIds, ["board", "tenant_petitioner"]);
  const lines = caption.lines.map((line) => line.text);
  assert.ok(lines.every((line) => !line.includes("|") && !/-{3}/.test(line)), lines.join(" / "));
  assert.deepEqual(lines, [
    "RESIDENTIAL RENT STABILIZATION AND ARBITRATION BOARD",
    "CITY AND COUNTY OF SAN FRANCISCO",
    "IN RE: 100 EXAMPLE STREET, #1",
    "CASE NO. T000001",
    "PAT SAMPLE,",
    "HEARING: JANUARY 2, 2020",
    "TENANT PETITIONER,",
    "and",
    "SAMPLE PROPERTIES LLC,"
  ]);
  // The cover sheet's metadata follows the caption.
  assert.equal(lawConstrued.title, "Law Construed");
});

test("a list of index codes before the body is not mistaken for a caption", () => {
  const blocks = model.buildReaderBlocks([
    section("index_codes", "Index Codes", ["100"]),
    section("rules", "Rules", ["Rule 1.2"]),
    section("findings", "Findings of Fact", ["The tenant gave written notice."])
  ]);
  assert.deepEqual(blocks.map((block) => [block.kind, block.title]), [["section", "Index Codes"], ["section", "Rules"], ["section", "Findings of Fact"]]);
});

test("numbered paragraphs, page numbers and the judge's name stored as headings read as running text of the section above", () => {
  const blocks = model.buildReaderBlocks(sampleDecision(), { authorName: "Alex Q. Example" });
  const findings = blocks.find((block) => block.title === "Findings of Fact");
  assert.deepEqual(findings.parts.map((part) => [part.sectionId, part.lead]), [
    ["findings_of_fact", null],
    ["finding_2", "2. The landlord received written notice of the leak on March 3."],
    ["page_4", "- PAGE 4-"]
  ]);
  assert.equal(findings.matchedCount, 3);
  assert.ok(model.isPageMarker("- PAGE 4-"));
  assert.ok(!blocks.some((block) => block.title === "Alex Q. Example"), "the signature is not a section");
  assert.deepEqual(blocks.map((block) => block.title), ["Caption", "Law Construed", "Introduction", "Findings of Fact", "Conclusions of Law", "Order"]);
});

test("an order whose heading was lost opens its own Order section, and only then", () => {
  const blocks = model.buildReaderBlocks(sampleDecision(), { authorName: "Alex Q. Example" });
  const order = blocks.at(-1);
  assert.equal(order.title, "Order");
  assert.equal(order.id, "order_1");
  assert.deepEqual(order.parts.map((part) => part.sectionId), ["order_1", "signature"]);
  assert.deepEqual(model.orderSummary(blocks), {
    blockId: "order_1",
    paragraphs: ["1. Petition T000001 is granted.", "2. The landlord shall refund $120.00.", "Alex Q. Example", "Dated: January 9, 2020"]
  });
  assert.deepEqual(model.orderSummary(blocks, 40).paragraphs, ["1. Petition T000001 is granted."]);

  const withHeading = [...sampleDecision().slice(0, 8), section("order", "ORDER", ["The petition is granted."]), section("later", "1. Petition T000001 is granted.", ["More."])];
  const titles = model.buildReaderBlocks(withHeading).map((block) => block.title);
  assert.equal(titles.filter((title) => title === "Order").length, 1, titles.join(", "));
});

test("regrouping keeps every word of the decision", () => {
  const sections = sampleDecision();
  const blocks = model.buildReaderBlocks(sections, { authorName: "Alex Q. Example" });
  const shown = [];
  for (const block of blocks) {
    if (block.kind === "caption") { for (const line of block.lines) shown.push(...words(line.text)); continue; }
    for (const part of block.parts) {
      if (part.lead) shown.push(...words(part.lead));
      for (const item of part.items) {
        if (item.kind === "paragraph") shown.push(...words(item.text));
        else for (const row of [...item.headers, ...item.rows]) for (const cell of row.cells) shown.push(...words(cell.text));
      }
    }
  }
  const titled = new Set(blocks.filter((block) => block.kind === "section").map((block) => block.id));
  const expected = sections.flatMap((entry) => [...(titled.has(entry.sectionId) ? [] : words(entry.heading)), ...entry.paragraphs.flatMap((paragraph) => words(paragraph.text))]);
  // ")" is the edge of the caption's drawn box, the one mark left out.
  const missing = expected.filter((word) => word !== ")" && !shown.includes(word));
  assert.deepEqual(missing, []);
});

test("rent tables keep every figure under its column heading", () => {
  const rows = (texts) => texts.map((text, index) => ({ key: `t-p${index + 1}`, text, isMatched: index === 3 }));
  const [table] = model.buildReaderItems(rows([
    "--- | --- | ---",
    "ITEM | YEAR 1 | YEAR 2",
    "Garbage | $1,200.00 | $1,250.00",
    "Water | $900.00 | $950.00",
    "--- | --- | ---",
    "Total: | $2,200.00"
  ]));
  assert.equal(table.kind, "table");
  assert.equal(table.columns, 3);
  assert.deepEqual(table.headers.map((row) => row.cells.map((cell) => cell.text)), [["ITEM", "YEAR 1", "YEAR 2"]]);
  assert.deepEqual(table.rows.map((row) => row.cells.map((cell) => [cell.text, cell.span])), [
    [["Garbage", 1], ["$1,200.00", 1], ["$1,250.00", 1]],
    [["Water", 1], ["$900.00", 1], ["$950.00", 1]],
    [["Total:", 2], ["$2,200.00", 1]]
  ]);
  assert.deepEqual(table.rows.map((row) => row.ruled), [false, false, true]);
  assert.equal(table.rows[1].isMatched, true);
  assert.deepEqual(table.foldedAnchors, ["t-p1", "t-p5"]);

  // A heading that sits over the right-hand columns stays over them.
  const [split] = model.buildReaderItems(rows(["--- | ---", "YEAR 1 | YEAR 2", "Insurance | $500.00 | $510.00", "Taxes | $800.00 | $820.00"]));
  assert.deepEqual(split.headers.map((row) => row.cells.map((cell) => [cell.text, cell.span])), [[["", 1], ["YEAR 1", 1], ["YEAR 2", 1]]]);
  assert.equal(split.rows.length, 2);

  // The decision's own "header, rule, rows" shape.
  const [plain] = model.buildReaderItems(rows(["Effective Period | Amount of Increase", "--- | ---", "3/1/19 to 2/28/20 | 2.5%", "3/1/20 to 2/28/21 | 1.8%"]));
  assert.deepEqual(plain.headers[0].cells.map((cell) => cell.text), ["Effective Period", "Amount of Increase"]);
  assert.equal(plain.rows.length, 2);
  // Data rows are never promoted to a heading.
  const [data] = model.buildReaderItems(rows(["--- | ---", "3/1/19 | $1,000.00", "3/1/20 | $1,025.00"]));
  assert.equal(data.headers.length, 0);
});

test("a lone row is text, and an empty cell at one end is kept", () => {
  assert.deepEqual(model.splitTableCells("and |"), ["and", ""]);
  assert.deepEqual(model.splitTableCells("| $50.00"), ["", "$50.00"]);
  assert.deepEqual(model.splitTableCells("| a | b |"), ["a", "b"]);
  assert.equal(model.splitTableCells("No pipes here"), null);
  assert.equal(model.splitTableCells("A literal \\| pipe"), null);
  const items = model.buildReaderItems([{ key: "x-p1", text: "Unit 1 | $1,000.00", isMatched: false }, { key: "x-p2", text: "--- | ---", isMatched: false }]);
  assert.deepEqual(items, [{ kind: "paragraph", key: "x-p1", text: "Unit 1 | $1,000.00", isMatched: false }]);
  assert.ok(model.isNumericCell("$1,200.00") && model.isNumericCell("2.5%") && model.isNumericCell("$15.05\\*") && model.isNumericCell("N/A"));
  assert.ok(!model.isNumericCell("3/1/19 to 2/28/20") && !model.isNumericCell("$50 x 3 mos. ="));
});

test("only headings that are titles become sections", () => {
  for (const title of ["INTRODUCTION", "Findings of Fact", "Capital Improvements", "Table 1", "1635 Example Street"]) assert.ok(model.isSectionTitle(title), title);
  for (const text of ["1. The petition is granted.", "2. Petition T000002 is denied", "- PAGE 10-", "I know you’re busy,", "“Please call me back", "The landlord did not respond to the notice.", "A heading that is far too long to be a title of a section in a decision"])
    assert.ok(!model.isSectionTitle(text), text);
  assert.equal(model.readerSectionTitle("CONCLUSIONS OF LAW"), "Conclusions of Law");
  assert.equal(model.readerSectionTitle("Law construed"), "Law Construed");
  assert.equal(model.readerSectionTitle("BACKGROUND"), "Background");
});

test("next and previous stop once per matched passage, not once per paragraph", () => {
  const blocks = model.buildReaderBlocks(sampleDecision(), { authorName: "Alex Q. Example" });
  // Findings p1 and p2 are one passage; the run-in section's paragraph starts another.
  assert.deepEqual(model.matchedPassageStops(blocks), ["findings_of_fact-p1", "finding_2-p1"]);
});

test("Markdown left by the PDF conversion is removed and literal characters are kept", () => {
  assert.equal(stripMarkdownResidue("a tenant’s base rent *shall not* include"), "a tenant’s base rent shall not include");
  assert.equal(stripMarkdownResidue("to relive [*sic*] some"), "to relive [sic] some");
  assert.equal(stripMarkdownResidue("Maximum Base** **Rent"), "Maximum Base Rent");
  assert.equal(stripMarkdownResidue("CASE NO**.** T000001"), "CASE NO. T000001");
  assert.equal(stripMarkdownResidue("\\*Completed permits required.\\*"), "*Completed permits required.*");
  assert.equal(stripMarkdownResidue("Dated: October \\_\\_\\_, 2021"), "Dated: October ___, 2021");
  assert.equal(stripMarkdownResidue("* Unit Above. * Flooring."), "• Unit Above. • Flooring.");
  assert.equal(stripMarkdownResidue("Period | Amount --- | --- 3/1 | $5"), "Period | Amount  3/1 | $5");
  assert.equal(stripMarkdownResidue("A 3-4 range and a - dash"), "A 3-4 range and a - dash");
  assert.equal(repairDisplayText("*shall not*"), "shall not");
});

test("the reader renders every anchor, the outline, the order summary and quieter marks outside matched passages", () => {
  const blocks = model.buildReaderBlocks(sampleDecision(), { authorName: "Alex Q. Example" });
  const html = renderToStaticMarkup(React.createElement(DecisionReader, { blocks, query: "window", hasMatchedPassages: true }));
  for (const id of ["board", "tenant_petitioner", "introduction", "findings_of_fact", "finding_2", "page_4", "order_1", "signature", "findings_of_fact-p1", "board-p3", "tenant_petitioner-p1"])
    assert.match(html, new RegExp(`id="${id}"`), id);
  assert.match(html, /<nav aria-label="Matched passages"/);
  assert.match(html, /href="#findings_of_fact-p1"/);
  assert.match(html, /aria-label="Decision outline"/);
  assert.match(html, /The order, as written/);
  assert.match(html, /class="decision-reader__page-marker">PAGE 4</);
  assert.match(html, /class="decision-reader__paragraph-frame is-matched"/);
  // Strong marks in the matched passage, underlined marks in the introduction.
  const intro = html.slice(html.indexOf('id="introduction"'), html.indexOf('id="findings_of_fact"'));
  const findings = html.slice(html.indexOf('id="findings_of_fact"'), html.indexOf('id="finding_2"'));
  assert.match(intro, /<mark[^>]*box-shadow/);
  assert.match(findings, /<mark[^>]*background:rgba\(240, 206, 86/);
  assert.ok(!html.includes("|"), "no table markup reaches the page");

  const plain = renderToStaticMarkup(React.createElement(DecisionReader, { blocks, query: "", hasMatchedPassages: false }));
  assert.doesNotMatch(plain, /Matched passages/);
  assert.doesNotMatch(plain, /<mark/);
});
