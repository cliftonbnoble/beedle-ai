import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import path from "node:path";

const globalsPath = path.resolve(process.cwd(), "src/app/globals.css");
const searchPagePath = path.resolve(process.cwd(), "src/app/search/page.tsx");

test("status pills keep their labels separate and wrap safely with page headers", async () => {
  const css = await fs.readFile(globalsPath, "utf8");

  assert.match(css, /\.page-hero\s*\{[\s\S]*flex-wrap: wrap;/);
  assert.match(css, /\.status-pill,\s*\n\.pill\s*\{[\s\S]*flex: 0 0 auto;/);
  assert.match(css, /\.status-pill,\s*\n\.pill\s*\{[\s\S]*white-space: nowrap;/);
  assert.match(css, /\.status-pill__label\s*\{[\s\S]*white-space: nowrap;/);
});

test("advanced search controls are hidden behind one reversible UI flag", async () => {
  const src = await fs.readFile(searchPagePath, "utf8");

  assert.match(src, /const SHOW_ADVANCED_SEARCH_FILTERS = false;/);
  assert.match(src, /\{SHOW_ADVANCED_SEARCH_FILTERS \? \(/);
  assert.match(src, /rulesSection: rulesSection \|\| undefined/);
  assert.match(src, /ordinanceSection: ordinanceSection \|\| undefined/);
  assert.match(src, /partyName: partyName \|\| undefined/);
  assert.match(src, /fromDate: fromDate \|\| undefined/);
  assert.match(src, /toDate: toDate \|\| undefined/);
  assert.match(src, /Index code filter/);
  assert.match(src, /Judge filter/);
});

test("primary search filters sit in a rail beside the results and fold away on a narrow screen", async () => {
  const [src, css] = await Promise.all([
    fs.readFile(searchPagePath, "utf8"),
    fs.readFile(globalsPath, "utf8")
  ]);

  // The rail is a landmark of its own, outside the search form, so its controls reach the form by id.
  assert.match(src, /<form id=\{SEARCH_FORM_ID\} onSubmit=\{onSubmit\} className="search-workbench">/);
  assert.match(src, /<aside className="search-filter-rail" aria-label="Search filters">/);
  assert.match(src, /<div id="search-filter-panel" className=\{`search-filter-bar\$\{filtersOpen \? " is-open" : ""\}`\}>/);
  assert.match(src, /className="search-filter-rail__toggle"\s+aria-expanded=\{filtersOpen\}\s+aria-controls="search-filter-panel"/);
  assert.match(src, /search-filter-card search-filter-card--limit/);
  assert.match(src, /<div\s+className="search-filter-card"/);
  assert.match(src, /search-filter-card search-series-filter/);
  assert.equal(src.match(/form=\{SEARCH_FORM_ID\}/g)?.length, 2, "the result-count field and the Apply button both submit the search form");
  assert.match(src, /type="submit"\s+form=\{SEARCH_FORM_ID\}\s+disabled=\{!canSubmit \|\| loading\}/);
  // Filters still take effect only when the search runs again, and the rail says so.
  assert.match(src, /const filtersPending = appliedFilterSignature !== null && appliedFilterSignature !== formFilterSignature;/);
  assert.match(src, /Filter changes apply when you search again\./);
  // The note sits under the button: appearing above it would move the button away from the pointer.
  assert.ok(src.indexOf("search-filter-rail__apply") < src.indexOf('className="search-filter-rail__pending"'));

  assert.match(css, /\.search-layout\s*\{[^}]*grid-template-columns: 16\.5rem minmax\(0, 1fr\);/);
  assert.match(css, /\.search-filter-rail\s*\{[^}]*position: sticky;[^}]*max-height: calc\(100vh - 2rem\);[^}]*overflow-y: auto;/);
  assert.match(css, /\.search-filter-bar\s*\{[^}]*grid-template-columns: minmax\(0, 1fr\);/);
  assert.match(css, /\.search-filter-rail__toggle\s*\{[^}]*display: none;/);
  assert.match(css, /\.search-filter-card__action\s*\{[^}]*min-height: 2\.25rem;/);
  // Below the desktop width the rail becomes one "Filters" button over a panel that opens on request.
  const narrow = css.slice(css.indexOf("@media (max-width: 1080px)"), css.indexOf("@media (max-width: 860px)"));
  assert.match(narrow, /\.search-layout\s*\{[^}]*grid-template-columns: minmax\(0, 1fr\);/);
  assert.match(narrow, /\.search-filter-rail\s*\{[^}]*position: static;[^}]*max-height: none;/);
  assert.match(narrow, /\.search-filter-rail__toggle\s*\{[^}]*display: flex;[^}]*min-height: 2\.75rem;/);
  assert.match(narrow, /\.search-filter-bar\s*\{[^}]*display: none;/);
  assert.match(narrow, /\.search-filter-bar\.is-open\s*\{[^}]*display: grid;[^}]*repeat\(2, minmax\(0, 1fr\)\);/);
  const phone = css.slice(css.indexOf("@media (max-width: 640px)"));
  assert.match(phone, /\.search-filter-bar\.is-open\s*\{[^}]*grid-template-columns: minmax\(0, 1fr\);/);
});

test("search results are compact rows whose short preview expands in place", async () => {
  const [src, css] = await Promise.all([
    fs.readFile(searchPagePath, "utf8"),
    fs.readFile(globalsPath, "utf8")
  ]);

  // The row leads with the decision, not with a relevance meter or an internal identifier; the match
  // percentage is a small note in the footer, after the preview.
  assert.doesNotMatch(src, /Best score|scoreRatio|formatScore|Lead decision/);
  assert.match(src, /<JudicialEvidence kind=\{group\.top\.judicialEvidence\}/);
  assert.match(src, /const match = group\.top\.judicialEvidence \? null : matchPercent\(group\.top\.score, bestScore\);/);
  assert.match(src, /const bestScore = useMemo\(\(\) => bestDecisionScore\(groupedByDecision\), \[groupedByDecision\]\);/);
  assert.ok(src.indexOf('className="search-result-card__footer"') > src.indexOf('className="search-result-card__body"'));
  assert.match(src, /<span className="search-result-card__match" title="Compared with the best match in this search">\s*\{match\}% match\s*<\/span>/);
  assert.match(css, /\.search-result-card__match\s*\{[^}]*margin-left: auto;[^}]*color: var\(--muted\);/);
  assert.match(src, /<h3 id=\{titleId\} className="search-result-card__title">/);
  assert.match(src, /\{showFull && canExpand \? <p className="search-document-id">Document ID \{group\.documentId\}<\/p> : null\}/);
  // The short preview is cut from the text the offsets were measured in.
  assert.match(src, /const short = queryMatch && group\.top\.matchedPassage\?\.snippet;/);
  assert.match(src, /firstMatchExcerpt\(editorialPreview\.previewText, response\.query\)/);
  assert.match(src, /const displayedPreview = locateFirstHighlight\(text, query\);/);
  assert.match(src, /return buildPreviewExcerpt\(displayedPreview\.text, displayedPreview\.firstMatch\);/);
  assert.match(src, /aria-expanded=\{expanded\}\s+aria-controls=\{previewId\}/);
  assert.match(src, /const PREVIEW_MODE_STORAGE_KEY = "beedle\.search\.previews";/);
  assert.match(src, /role="group" aria-label="Preview length"/);
  assert.match(src, /aria-pressed=\{previewMode === mode\}/);
  // Result changes are announced, and results being replaced are marked busy.
  assert.match(src, /<p className="sr-only" role="status">\s*\{resultsAnnouncement\}\s*<\/p>/);
  assert.match(src, /aria-busy=\{loading\}/);

  assert.match(css, /\.search-summary-bar\s*\{[^}]*position: sticky;[^}]*top: 0;/);
  const smallAt = css.indexOf("@media (max-width: 860px)");
  const small = css.slice(smallAt, css.indexOf("@media", smallAt + 1));
  assert.match(small, /\.search-summary-bar\s*\{[^}]*position: static;/, "a pinned header would cover the rows on a small screen");
  assert.match(small, /\.search-result-card\s*\{[^}]*scroll-margin-top: 0\.75rem;/);
  // Flat surfaces: rows are separated by a rule, and nothing on the page casts a card shadow.
  assert.match(css, /\.search-result-card\s*\{[^}]*border-top: 1px solid var\(--border-strong\);/);
  const searchCss = css.slice(css.indexOf(".page-search .page-hero"), css.indexOf("/* Decision Reader Header & Navigation */"));
  assert.doesNotMatch(searchCss, /linear-gradient|radial-gradient|box-shadow: 0 \d+px/);
});

test("index code and judge filters visibly default to all while requests stay unrestricted", async () => {
  const src = await fs.readFile(searchPagePath, "utf8");

  assert.match(src, /const ALL_SEARCH_INDEX_CODES = SEARCH_INDEX_CODE_OPTIONS\.map/);
  assert.match(src, /initialIndexCodes\.length > 0 \? initialIndexCodes : \[\.\.\.ALL_SEARCH_INDEX_CODES\]/);
  assert.match(src, /initialJudgeNames\.length > 0 \? initialJudgeNames : \[\.\.\.canonicalJudgeNames\]/);
  assert.match(src, /`All \$\{dedupedIndexCodeOptions\.length\} selected`/);
  assert.match(src, /`All \$\{canonicalJudgeNames\.length\} selected`/);
  assert.match(src, /const hasSearchableFilterSelection = indexCodes\.length > 0 && judgeNames\.length > 0;/);
  assert.match(src, /Select at least one index code and one judge to search\./);
  assert.match(src, /indexCodes\.length > 0 && indexCodes\.length < dedupedIndexCodeOptions\.length \? indexCodes : \[\]/);
  assert.match(src, /judgeNames\.length > 0 && judgeNames\.length < canonicalJudgeNames\.length \? judgeNames : \[\]/);
});

test("decision series uses an accessible reversible segmented control", async () => {
  const [src, css] = await Promise.all([
    fs.readFile(searchPagePath, "utf8"),
    fs.readFile(globalsPath, "utf8")
  ]);

  assert.match(src, /type DecisionSeriesFilter = "both" \| "T" \| "L";/);
  assert.match(src, /<legend>Decision series<\/legend>/);
  assert.match(src, /type="radio"/);
  assert.match(src, /name="decision-series"/);
  assert.match(src, /\["both", "Both"\]/);
  assert.match(src, /decisionSeries: decisionSeries === "both" \? undefined : decisionSeries/);
  assert.match(src, /if \(filters\.decisionSeries !== "both"\) params\.set\("decisionSeries", filters\.decisionSeries\)/);
  assert.match(src, /search-series-filter__options is-\$\{decisionSeries\.toLowerCase\(\)\}/);
  assert.match(css, /\.search-series-filter__options::before\s*\{[\s\S]*transition: transform/);
  assert.match(css, /\.search-series-filter__options\.is-t::before/);
  assert.match(css, /\.search-series-filter__options\.is-l::before/);
});
