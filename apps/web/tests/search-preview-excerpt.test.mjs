import test from "node:test";
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { loadTs } from "./support/load-ts.mjs";

const require = createRequire(import.meta.url);
const { createElement } = require("react");
const { renderToStaticMarkup } = require("react-dom/server");

const { buildPreviewExcerpt, PREVIEW_EXCERPT_LENGTH } = loadTs("src/app/search/preview-excerpt.ts");
const { locateFirstHighlight, renderHighlightedSearchText } = loadTs("src/app/search/highlighting.tsx");
const { passageSectionLabel } = loadTs("src/app/search/ui-helpers.ts");

// Synthetic text throughout: no party, address or case number from a real decision.
const FILLER = "The hearing officer reviewed the lease, the rent ledger and the notices that each side submitted before the hearing. ";
const rangeOf = (text, phrase) => {
  const start = text.indexOf(phrase);
  assert.ok(start >= 0, `fixture must contain "${phrase}"`);
  return { start, end: start + phrase.length };
};

test("a preview that fits is shown whole, with nothing to expand", () => {
  const short = "The landlord repaired the heater within a week of the written notice.";
  assert.deepEqual(buildPreviewExcerpt(short, rangeOf(short, "heater")), { text: short, shortened: false });

  // A few words over the limit are not worth a "show more".
  const nearLimit = `${FILLER.repeat(2)}The tenant asked for a rent reduction for the weeks without heat.`;
  assert.ok(nearLimit.length > PREVIEW_EXCERPT_LENGTH && nearLimit.length <= PREVIEW_EXCERPT_LENGTH + 60, `fixture length ${nearLimit.length}`);
  assert.deepEqual(buildPreviewExcerpt(nearLimit, rangeOf(nearLimit, "rent reduction")), { text: nearLimit, shortened: false });
  assert.deepEqual(buildPreviewExcerpt("", null), { text: "", shortened: false });
});

test("a long preview with an early match starts at the top and stops between words", () => {
  const text = `Mold on the bedroom window frame was reported in March. ${FILLER.repeat(6)}`.trim();
  const excerpt = buildPreviewExcerpt(text, rangeOf(text, "Mold"));
  assert.equal(excerpt.shortened, true);
  assert.ok(excerpt.text.endsWith(" …"), "says that the passage goes on");
  const shown = excerpt.text.slice(0, -2);
  assert.ok(text.startsWith(shown), "starts at the top of the passage");
  assert.ok(shown.length <= PREVIEW_EXCERPT_LENGTH && shown.length > PREVIEW_EXCERPT_LENGTH - 40, `shown length ${shown.length}`);
  assert.match(text.charAt(shown.length), /\s/, "the cut falls between two words");
  // Wherever the limit lands, the cut moves back to the end of a word.
  for (let limit = 120; limit <= 140; limit += 1) {
    const cut = buildPreviewExcerpt(text, rangeOf(text, "Mold"), limit).text.slice(0, -2);
    assert.ok(text.startsWith(cut) && cut.length <= limit, `limit ${limit}`);
    assert.match(text.charAt(cut.length), /\s/, `limit ${limit} cuts inside a word`);
    assert.doesNotMatch(cut, /\s$/, `limit ${limit} leaves a trailing space`);
  }
});

test("a long preview with a late match starts at the sentence that holds the match", () => {
  const sentence = "The tenant then photographed mold on the bedroom window frame and sent the pictures to the property manager.";
  const text = `${FILLER.repeat(5)}${sentence} ${FILLER.repeat(4)}`.trim();
  const excerpt = buildPreviewExcerpt(text, rangeOf(text, "mold"));
  assert.equal(excerpt.shortened, true);
  assert.ok(excerpt.text.startsWith("… The tenant then photographed mold on the bedroom window frame"), excerpt.text);
  assert.ok(excerpt.text.endsWith(" …"));
});

test("a period after a list number, an abbreviation or an initial does not start a new sentence", () => {
  const sentence = "4. Under Ordinance Sec. 37.2 and Regs. Sec. 10.10, the inspector J. Doe found mold in Unit No. 3 during the site visit.";
  const text = `${FILLER.repeat(5)}${sentence} ${FILLER.repeat(4)}`.trim();
  const excerpt = buildPreviewExcerpt(text, rangeOf(text, "mold"));
  assert.ok(excerpt.text.startsWith("… 4. Under Ordinance Sec. 37.2 and Regs. Sec. 10.10, the inspector J. Doe found mold in Unit No. 3"), excerpt.text);
});

test("a match far into a long sentence starts a few words before it instead of at the sentence", () => {
  const longSentence = `The record shows that ${"the parties exchanged letters about the schedule of the work, and ".repeat(5)}the tenant reported mold on the window frame before the repair began.`;
  const text = `${FILLER.repeat(3)}${longSentence} ${FILLER.repeat(3)}`.trim();
  const match = rangeOf(text, "mold");
  const excerpt = buildPreviewExcerpt(text, match);
  assert.ok(excerpt.text.startsWith("… "));
  const shown = excerpt.text.slice(2, excerpt.text.endsWith(" …") ? -2 : undefined);
  const shownAt = text.indexOf(shown);
  assert.ok(shownAt > text.indexOf("The record shows"), "does not go back to the start of the long sentence");
  assert.ok(match.start - shownAt <= 90, `starts ${match.start - shownAt} characters before the match`);
  assert.match(text.charAt(shownAt - 1), /\s/, "starts on a whole word");
  assert.ok(shown.includes("mold on the window frame"));
});

test("the matched phrase is never cut, however long it is", () => {
  const phrase = "substantial decrease in housing services without a corresponding reduction in rent";
  const text = `${FILLER.repeat(2)}The petition alleged a ${phrase} for the period at issue. ${FILLER.repeat(3)}`.trim();
  const excerpt = buildPreviewExcerpt(text, rangeOf(text, phrase), 60);
  assert.ok(excerpt.text.includes(phrase), excerpt.text);
  assert.ok(excerpt.text.startsWith("… The petition alleged a "));
});

test("a tail of a few words is shown rather than cut off", () => {
  const closing =
    "The tenant reported mold on the window frame twice in writing, the landlord did not answer either notice, the inspector confirmed the condition during a site visit, and the hearing officer found that it lasted from the first notice until the repair was finished in the first week of June.";
  assert.ok(closing.length > PREVIEW_EXCERPT_LENGTH && closing.length <= PREVIEW_EXCERPT_LENGTH + 30, `fixture length ${closing.length}`);
  const text = `${FILLER.repeat(5)}${closing}`;
  const excerpt = buildPreviewExcerpt(text, rangeOf(text, "mold"));
  assert.equal(excerpt.shortened, true);
  assert.ok(excerpt.text.startsWith("… The tenant reported mold"));
  assert.ok(excerpt.text.endsWith("in the first week of June."), "runs to the end of the passage with no trailing ellipsis");
});

test("with nothing highlighted the short preview is the top of the passage", () => {
  const text = FILLER.repeat(6).trim();
  const excerpt = buildPreviewExcerpt(text, null);
  assert.equal(excerpt.shortened, true);
  assert.ok(excerpt.text.endsWith(" …"));
  assert.ok(text.startsWith(excerpt.text.slice(0, -2)));
});

test("the short preview keeps the first highlighted words of the full preview", () => {
  const sentence = "The tenant then photographed mold on the bedroom window frame and sent the pictures to the property manager.";
  const text = `${FILLER.repeat(5)}${sentence} ${FILLER.repeat(4)}`.trim();
  const query = "mold in window";
  const located = locateFirstHighlight(text, query);
  assert.equal(located.text, text, "this fixture needs no cleanup");
  assert.equal(located.text.slice(located.firstMatch.start, located.firstMatch.end), "mold");

  const excerpt = buildPreviewExcerpt(located.text, located.firstMatch);
  const html = renderToStaticMarkup(createElement("p", null, renderHighlightedSearchText(excerpt.text, query)));
  assert.match(html, /<mark>mold<\/mark>/);
  assert.match(html, /<mark>window[^<]*<\/mark>/, "later matches inside the window are marked too");
  assert.ok(!html.includes("<mark>…"), "the ellipsis is never marked");
});

test("the place of the first highlight counts in the cleaned text the reader sees", () => {
  // The words arrive letter-spaced from extraction; the reader sees them joined.
  const raw = "Visible m o l d was documented on the w i n d o w frame.";
  const cleaned = "Visible mold was documented on the window frame.";
  assert.deepEqual(locateFirstHighlight(raw, "mold"), { text: cleaned, firstMatch: { start: 8, end: 12 } });
  // Nothing to mark: the text still comes back cleaned.
  assert.deepEqual(locateFirstHighlight(raw, "heater"), { text: cleaned, firstMatch: null });
  assert.deepEqual(locateFirstHighlight("", "mold"), { text: "", firstMatch: null });
});

test("a passage caption is a short label, never a sentence of the decision", () => {
  assert.equal(passageSectionLabel(["conclusions_of_law"]), "Conclusions of Law");
  assert.equal(passageSectionLabel([null, undefined, "  ", "findings_of_fact"]), "Findings of Fact");
  // Some passages carry a sentence as their section label; the next candidate is used instead.
  assert.equal(
    passageSectionLabel(["2. The petition is granted in part and denied in part as set out in the table below.", "analysis_reasoning"]),
    "Conclusions of Law"
  );
  assert.equal(passageSectionLabel(["The parties appeared and testified under oath about the condition of the unit."]), "Matched passage");
  assert.equal(passageSectionLabel([], "Passage"), "Passage");
  assert.equal(passageSectionLabel(["Witness Testimony"]), "Witness Testimony");
});

test("unquoted glue stays unmarked even on a verbatim hit, while quoted glue and inflections are visible", () => {
  const html = (text, query) => renderToStaticMarkup(createElement("p", null, renderHighlightedSearchText(text, query)))
    .replaceAll("<span>", "").replaceAll("</span>", "");
  assert.equal(html("mold in the kitchen windows", "mold in the kitchen windows"),
    "<p><mark>mold</mark> in the <mark>kitchen windows</mark></p>");
  assert.equal(html("the windows were also broken", "the windows were also broken"),
    "<p>the <mark>windows</mark> were also <mark>broken</mark></p>");
  assert.equal(html("the and for", "the and for"), "<p>the and for</p>");
  assert.match(html("Mold at the window", 'mold "the window"'), /<mark>the window<\/mark>/);
  assert.match(html("The owner is refusing entry.", "refused entry"), /<mark>refusing entry<\/mark>/);
  assert.equal(html("Windows in the kitchen. Kitchen, window.", '“kitchen window”'),
    "<p>Windows in the kitchen. <mark>Kitchen, window</mark>.</p>");
  assert.equal(html("Mildew and mold", '"mold"'), "<p>Mildew and <mark>mold</mark></p>");
  assert.equal(html("floor molding", "mold"), "<p>floor molding</p>");
});
