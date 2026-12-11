/**
 * How the reader lays out a decision.
 *
 * The stored sections come from converting the decision's PDF, and three things in them are not how the decision
 * reads on paper:
 * - the caption (court, parties, case number) arrives as several "sections" whose headings are party names, with
 *   the pipes and rules of a Markdown table in the text;
 * - a numbered paragraph or a quoted line is sometimes stored as a section heading;
 * - tables of rent figures arrive as rows of pipe-separated text.
 *
 * This module turns sections and their paragraphs into blocks to render: one caption, titled sections that take in
 * the mis-detected ones as running text, and tables. It only regroups. Every word of the decision is still shown;
 * the only characters left out are the pipes and rules of table markup.
 */
export type ReaderParagraph = { key: string; text: string; isMatched: boolean };
export type ReaderSection = {
  sectionId: string;
  canonicalKey?: string | null;
  heading?: string | null;
  paragraphs: ReaderParagraph[];
};

/** A table cell. `span` is how many columns it covers, so every row fills the table's width. */
export type ReaderTableCell = { text: string; span: number };
/** `ruled` marks a row the decision drew a line above, such as a totals row. */
export type ReaderTableRow = { key: string; cells: ReaderTableCell[]; isMatched: boolean; ruled: boolean };
export type ReaderItem =
  | { kind: "paragraph"; key: string; text: string; isMatched: boolean }
  | {
      kind: "table";
      key: string;
      columns: number;
      headers: ReaderTableRow[];
      rows: ReaderTableRow[];
      /** Anchors of the rule rows that are not drawn, so a link to one still lands on the table. */
      foldedAnchors: string[];
    };
/** A stored section inside a titled block. `lead` is a stored heading that is really a paragraph of the decision. */
export type ReaderPart = { sectionId: string; lead: string | null; items: ReaderItem[] };
export type ReaderCaptionLine = { key: string; text: string; isMatched: boolean };
export type ReaderBlock =
  | { kind: "caption"; id: string; title: string; sectionIds: string[]; lines: ReaderCaptionLine[]; matchedCount: number }
  | { kind: "section"; id: string; title: string; parts: ReaderPart[]; matchedCount: number };
export type ReaderOptions = { authorName?: string | null };

const CAPTION_TITLE = "Caption";
const FALLBACK_TITLE = "Decision";
const BODY_HEADING = /^(?:introduction|findings?\s+of\s+fact|background|procedural|statement\s+of|conclusions?\s+of\s+law|orders?$|discussion|issues?(?:\s+presented)?$|summary|analysis)/i;
const LAW_CONSTRUED = /^law\s+construed$/i;
/** Words a caption carries and a list of index codes or rule numbers does not. */
const CAPTION_SIGNAL = /\b(?:rent stabilization|arbitration board|city and county of|case nos?\b|in re\b|petitioners?|respondents?)/i;
const ORDER_TITLE = /^orders?$/i;
/** How an order opens when the decision's "ORDER" heading was lost: "1. Petition T123456 is granted." */
const ORDER_OPENING = /^1[.)]\s+.*\bpetitions?\b.*\b(?:granted|denied|dismissed)\b/i;
const PAGE_MARKER = /^[-–—\s]*page\s+\d+[-–—\s]*$/i;
const SMALL_TITLE_WORDS = new Set(["a", "an", "and", "as", "at", "by", "for", "in", "of", "on", "or", "the", "to", "with"]);

const UNESCAPED_PIPE = /(?<!\\)\|/;

/** A Markdown table rule: "--- | ---", "|:---|---:|". */
export function isTableRule(text: string) {
  const value = String(text || "").trim();
  return /-{3,}/.test(value) && /^[\s|:-]+$/.test(value);
}

/** The cells of a pipe-separated row, or null when the text has no cell separator. */
export function splitTableCells(text: string): string[] | null {
  const value = String(text || "").trim();
  if (!UNESCAPED_PIPE.test(value)) return null;
  const cells = value.split(/(?<!\\)\|/).map((cell) => cell.trim());
  // "| a | b |" is wrapped in pipes. A pipe at one end only marks an empty cell ("and |", "| $50.00"), and
  // dropping that cell would move every figure in the row under the wrong column heading.
  if (cells.length > 2 && cells[0] === "" && cells[cells.length - 1] === "") {
    cells.shift();
    cells.pop();
  }
  return cells;
}

/** True when a stored heading is a section title, false when it is running text of the decision. */
export function isSectionTitle(heading: string | null | undefined) {
  const value = String(heading || "").trim();
  if (!value) return false;
  const words = value.split(/\s+/);
  if (/^\d+[.)]\s/.test(value)) return false; // a numbered paragraph ("1. The petition is granted.")
  if (/^[-–—\s]*page\s+\d+/i.test(value)) return false; // a page marker ("- PAGE 10-")
  if (value.length > 60 || words.length > 8) return false;
  if (/[,;]$/.test(value)) return false; // a line that goes on ("I know you’re busy,")
  if (/^[“"‘']/.test(value)) return false; // a quotation
  if (/[.!?]$/.test(value) && /[a-z]/.test(value) && words.length >= 4) return false; // a sentence
  return true;
}

/** The title shown for a section: the decision's own heading, in title case when the decision set it in capitals. */
export function readerSectionTitle(heading: string | null | undefined) {
  const value = String(heading || "").replace(/_+/g, " ").replace(/[:.]$/, "").trim();
  if (!value) return FALLBACK_TITLE;
  if (LAW_CONSTRUED.test(value)) return "Law Construed";
  if (value !== value.toUpperCase() || !/[A-Z]{2}/.test(value)) return value;
  return value
    .toLowerCase()
    .split(/\s+/)
    .map((word, index) => (index > 0 && SMALL_TITLE_WORDS.has(word) ? word : word.replace(/^[a-z]/, (char) => char.toUpperCase())))
    .join(" ");
}

function isBodyHeading(section: ReaderSection) {
  return BODY_HEADING.test(String(section.heading || "").trim());
}

function isLawConstrued(section: ReaderSection) {
  return section.canonicalKey === "law_construed" || LAW_CONSTRUED.test(String(section.heading || "").trim());
}

/** A caption is a handful of short lines. Anything longer is the decision itself. */
function isCaptionSized(section: ReaderSection) {
  return section.paragraphs.length <= 12 && section.paragraphs.every((paragraph) => paragraph.text.trim().length <= 200);
}

/** Drops what the table markup left on a caption line: outer pipes, and the ")" of a drawn box edge. */
function cleanCaptionText(text: string) {
  let value = String(text || "").trim();
  if (!value.includes("(")) value = value.replace(/[\s)]+$/, (tail) => (tail.includes(")") ? "" : tail));
  return value.trim();
}

function captionLines(sections: ReaderSection[]): ReaderCaptionLine[] {
  const lines: ReaderCaptionLine[] = [];
  const push = (key: string, text: string, isMatched: boolean) => {
    const cleaned = cleanCaptionText(text);
    if (cleaned) lines.push({ key, text: cleaned, isMatched });
  };
  for (const section of sections) {
    push(`${section.sectionId}-heading`, String(section.heading || ""), false);
    for (const paragraph of section.paragraphs) {
      if (isTableRule(paragraph.text)) continue;
      const cells = splitTableCells(paragraph.text) ?? [paragraph.text];
      cells.forEach((cell, index) => push(index === 0 ? paragraph.key : `${paragraph.key}-cell-${index}`, cell, paragraph.isMatched));
    }
  }
  return lines;
}

function plainParagraph(paragraph: ReaderParagraph): ReaderItem {
  const cells = splitTableCells(paragraph.text);
  return { kind: "paragraph", key: paragraph.key, text: cells ? cells.filter(Boolean).join(" | ") : paragraph.text, isMatched: paragraph.isMatched };
}

function hasDigits(text: string) {
  return /\d/.test(text);
}

/** A row of column names: no figures in it while the rows below have them, or capitals with no amount. */
function looksLikeHeaderRow(cells: string[], later: string[][]) {
  const text = cells.join(" ");
  if (!/[A-Za-z]/.test(text) || text.includes("$")) return false;
  if (!hasDigits(text) && later.some((row) => hasDigits(row.join(" ")))) return true;
  return text === text.toUpperCase() && /[A-Z]{3}/.test(text);
}

/**
 * Lays out a short row so that it stays under the right columns. In the decisions a short row is either part of a
 * heading that sits over the right-hand columns ("YEAR 1 | YEAR 2" over the two amount columns) or a total whose
 * label runs across the table and whose amount sits in the last column ("Total Capital Improvements: | $85.12").
 */
function layoutRow(cells: string[], columns: number, beforeFirstFullRow: boolean): ReaderTableCell[] {
  const missing = columns - cells.length;
  if (missing <= 0) return cells.map((text) => ({ text, span: 1 }));
  if (beforeFirstFullRow) return [{ text: "", span: missing }, ...cells.map((text) => ({ text, span: 1 }))];
  return cells.map((text, index) => ({ text, span: index === 0 ? missing + 1 : 1 }));
}

/** Groups runs of pipe-separated paragraphs into tables; everything else stays a paragraph. */
export function buildReaderItems(paragraphs: ReaderParagraph[]): ReaderItem[] {
  const items: ReaderItem[] = [];
  let index = 0;
  while (index < paragraphs.length) {
    const first = paragraphs[index];
    if (!first) break;
    let end = index;
    while (end < paragraphs.length) {
      const text = paragraphs[end]?.text ?? "";
      const cells = splitTableCells(text);
      if (!isTableRule(text) && !(cells && cells.length >= 2)) break;
      end += 1;
    }
    const run = paragraphs.slice(index, end);
    const dataRows = run.filter((paragraph) => !isTableRule(paragraph.text));
    if (dataRows.length < 2) {
      // One row is not a table: show it as text, without the rule.
      for (const paragraph of run.length > 0 ? dataRows : [first]) items.push(plainParagraph(paragraph));
      index = Math.max(end, index + 1);
      continue;
    }
    const parsed = run.map((paragraph, position) => ({
      paragraph,
      position,
      rule: isTableRule(paragraph.text),
      cells: isTableRule(paragraph.text) ? [] : (splitTableCells(paragraph.text) ?? [paragraph.text])
    }));
    const data = parsed.filter((entry) => !entry.rule);
    const columns = Math.max(...data.map((entry) => entry.cells.length));
    const firstFull = data.findIndex((entry) => entry.cells.length === columns);
    // Rows above the first full-width row are pieces of a heading. The first full-width row is a heading too when
    // the decision drew its rule under it, or when it reads as column names.
    let headerCount = firstFull;
    const fullEntry = data[firstFull];
    if (fullEntry) {
      const ruledBelow = parsed[fullEntry.position + 1]?.rule === true && data.length > firstFull + 1;
      const later = data.slice(firstFull + 1).map((entry) => entry.cells);
      if (ruledBelow || (later.length > 0 && looksLikeHeaderRow(fullEntry.cells, later))) headerCount = firstFull + 1;
    }
    if (headerCount >= data.length) headerCount = 0;
    const rows = data.map((entry, dataIndex) => ({
      key: entry.paragraph.key,
      cells: layoutRow(entry.cells, columns, dataIndex < firstFull),
      isMatched: entry.paragraph.isMatched,
      // A rule inside the body sets off the rows below it, such as a subtotal.
      ruled: dataIndex > headerCount && parsed[entry.position - 1]?.rule === true
    }));
    items.push({
      kind: "table",
      key: `${first.key}-table`,
      columns,
      headers: rows.slice(0, headerCount),
      rows: rows.slice(headerCount),
      foldedAnchors: parsed.filter((entry) => entry.rule).map((entry) => entry.paragraph.key)
    });
    index = end;
  }
  return items;
}

function countMatches(items: ReaderItem[]) {
  let count = 0;
  for (const item of items) {
    if (item.kind === "paragraph") count += item.isMatched ? 1 : 0;
    else count += [...item.headers, ...item.rows].filter((row) => row.isMatched).length;
  }
  return count;
}

function normalizedName(value: string | null | undefined) {
  return String(value || "").toLowerCase().replace(/[^a-z]+/g, " ").trim();
}

export function buildReaderBlocks(sections: ReaderSection[], options: ReaderOptions = {}): ReaderBlock[] {
  const blocks: ReaderBlock[] = [];
  const author = normalizedName(options.authorName);
  const hasOrderTitle = sections.some((section) => ORDER_TITLE.test(String(section.heading || "").trim()));
  // The judge's signature arrives as a section headed with the judge's name; it belongs to the section above it.
  const isTitle = (section: ReaderSection) =>
    isSectionTitle(section.heading) && !(author && normalizedName(section.heading) === author);
  let index = 0;

  // The metadata block ("Law Construed") comes first and stays a section of its own.
  const leading: ReaderSection[] = [];
  while (index < sections.length && isLawConstrued(sections[index] as ReaderSection)) leading.push(sections[index++] as ReaderSection);

  // The caption runs from there to the first heading of the body, as long as it is made of short lines.
  const firstBody = sections.findIndex((section, position) => position >= index && isBodyHeading(section));
  const caption: ReaderSection[] = [];
  if (firstBody > index) {
    const candidates = sections.slice(index, firstBody);
    const text = candidates.map((section) => [section.heading || "", ...section.paragraphs.map((paragraph) => paragraph.text)].join("\n")).join("\n");
    if (candidates.every(isCaptionSized) && CAPTION_SIGNAL.test(text)) {
      caption.push(...candidates);
      index = firstBody;
    }
  }

  const pushSection = (section: ReaderSection) => {
    const items = buildReaderItems(section.paragraphs);
    const current = blocks[blocks.length - 1];
    const heading = String(section.heading || "").trim();
    // Without its heading, the order starts at its first numbered item, which then also opens an "Order" section.
    const opensOrder = !hasOrderTitle && ORDER_OPENING.test(heading) && current?.kind === "section" && /^conclusions?\s+of\s+law/i.test(current.title) &&
      !blocks.some((block) => block.title === "Order");
    if (isTitle(section) || opensOrder || !current || current.kind !== "section") {
      const titled = isTitle(section);
      blocks.push({
        kind: "section",
        id: section.sectionId,
        title: titled ? readerSectionTitle(section.heading) : opensOrder ? "Order" : FALLBACK_TITLE,
        parts: [{ sectionId: section.sectionId, lead: titled ? null : String(section.heading || "").trim() || null, items }],
        matchedCount: countMatches(items)
      });
      return;
    }
    // A stored heading that is running text: the section continues the one before it.
    current.parts.push({ sectionId: section.sectionId, lead: String(section.heading || "").trim() || null, items });
    current.matchedCount += countMatches(items);
  };

  if (caption.length > 0) {
    const lines = captionLines(caption);
    blocks.push({
      kind: "caption",
      id: (caption[0] as ReaderSection).sectionId,
      title: CAPTION_TITLE,
      sectionIds: caption.map((section) => section.sectionId),
      lines,
      matchedCount: caption.reduce((total, section) => total + section.paragraphs.filter((paragraph) => paragraph.isMatched).length, 0)
    });
  }
  // The metadata block reads better under the caption than above it, as on the printed decision's cover sheet.
  for (const section of leading) pushSection(section);
  for (; index < sections.length; index += 1) pushSection(sections[index] as ReaderSection);
  return blocks;
}

/**
 * Where "next match" stops: the first paragraph (or table row) of each run of matched ones, in reading order.
 * A matched passage is usually several paragraphs, and stepping through each of them would be slow.
 */
export function matchedPassageStops(blocks: ReaderBlock[]): string[] {
  const stops: string[] = [];
  const walk = (entries: Array<{ key: string; isMatched: boolean; anchored: boolean }>) => {
    let inRun = false;
    for (const entry of entries) {
      if (entry.isMatched && !inRun && entry.anchored) stops.push(entry.key);
      if (entry.anchored) inRun = entry.isMatched;
    }
  };
  for (const block of blocks) {
    if (block.kind === "caption") {
      // Only the first cell of a caption row carries the paragraph's anchor.
      walk(block.lines.map((line) => ({ key: line.key, isMatched: line.isMatched, anchored: !/-(?:heading|cell-\d+)$/.test(line.key) })));
      continue;
    }
    for (const part of block.parts) {
      const entries: Array<{ key: string; isMatched: boolean; anchored: boolean }> = [];
      for (const item of part.items) {
        if (item.kind === "paragraph") entries.push({ key: item.key, isMatched: item.isMatched, anchored: true });
        else for (const row of [...item.headers, ...item.rows]) entries.push({ key: row.key, isMatched: row.isMatched, anchored: true });
      }
      walk(entries);
    }
  }
  return stops;
}

/** A cell that holds only an amount, a count or a percentage, which reads best right-aligned. */
export function isNumericCell(text: string) {
  const value = String(text || "").trim().replace(/(?:\\?[*+])+$/, "");
  return /^[($-]*\s*\d[\d,]*(?:\.\d+)?\s*%?\)?$/.test(value) || /^\$?\s*-0-$|^n\/a$/i.test(value);
}

/** A stored heading that is only a page number ("- PAGE 10-"), shown as a quiet marker rather than as text. */
export function isPageMarker(text: string | null | undefined) {
  return PAGE_MARKER.test(String(text || "").trim());
}

/**
 * The opening of the order, quoted word for word, for a summary above the decision: the first numbered items up to
 * about two sentences' worth. Null when the decision has no Order section.
 */
export function orderSummary(blocks: ReaderBlock[], maxLength = 420): { blockId: string; paragraphs: string[] } | null {
  const order = blocks.find((block) => block.kind === "section" && block.title === "Order");
  if (!order || order.kind !== "section") return null;
  const paragraphs: string[] = [];
  let length = 0;
  for (const part of order.parts) {
    const texts = [part.lead, ...part.items.map((item) => (item.kind === "paragraph" ? item.text : null))];
    for (const text of texts) {
      const value = String(text || "").trim();
      if (!value || isPageMarker(value)) continue;
      if (paragraphs.length > 0 && length + value.length > maxLength) return { blockId: order.id, paragraphs };
      paragraphs.push(value);
      length += value.length;
      if (length >= maxLength) return { blockId: order.id, paragraphs };
    }
    if (part.items.some((item) => item.kind === "table")) break;
  }
  return paragraphs.length > 0 ? { blockId: order.id, paragraphs } : null;
}
