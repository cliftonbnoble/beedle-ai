import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import path from "node:path";

const searchPagePath = path.resolve(process.cwd(), "src/app/search/page.tsx");
const decisionReaderPath = path.resolve(process.cwd(), "src/app/search/decision/[documentId]/decision-reader.tsx");
const highlightingPath = path.resolve(process.cwd(), "src/app/search/highlighting.tsx");
const globalsPath = path.resolve(process.cwd(), "src/app/globals.css");
const sharedConceptsPath = path.resolve(process.cwd(), "../../packages/shared/src/search-concepts.ts");

test("shared search highlighter prefers phrases and concept evidence without substring matches", async () => {
  const src = await fs.readFile(highlightingPath, "utf8");
  const concepts = await fs.readFile(sharedConceptsPath, "utf8");

  assert.match(src, /const HIGHLIGHT_STOPWORDS = new Set\(/);
  assert.match(src, /!HIGHLIGHT_STOPWORDS\.has\(term\.toLowerCase\(\)\)/);
  assert.match(src, /function highlightConceptVariantsForToken\(token: string\)/);
  assert.match(src, /conceptVariantsForToken\(normalized, "highlight"\)/);
  assert.match(concepts, /highlight: \["pipe", "pipes", "plumbing", "boiler", "radiator", "radiators", "steam heat", "heating system"\]/);
  assert.match(concepts, /highlight: \["noise", "noises", "noisy", "humming", "banging", "clanging", "gurgling", "hissing", "tapping"\]/);
  assert.match(concepts, /search: \["leak", "leaks", "leaky", "leaking", "leakage", "water intrusion", "water damage", "water"\]/);
  assert.match(concepts, /search: \["roof", "roofs", "ceiling", "ceilings", "exterior wall", "water intrusion"\]/);
  assert.match(concepts, /search: \["outlet", "outlets", "electrical outlet", "electrical outlets", "working electrical outlet", "working electrical outlets"\]/);
  assert.match(concepts, /search: \["rotten", "rotted", "rot", "dry rot", "soft", "damaged", "deteriorated"\]/);
  assert.match(src, /function conceptPhrasePatterns\(groups: string\[\]\[\]\)/);
  assert.match(src, /\(\?<!\[A-Za-z0-9\]\)/);
  assert.match(src, /\(\?!\[A-Za-z0-9\]\)/);
  assert.match(src, /new RegExp\(patterns\.join\("\|"\), "gi"\)/);

  const phrasePatternIndex = src.indexOf("patterns.push(boundedPhrasePattern(rawTerms));");
  const conceptPatternIndex = src.indexOf("patterns.push(...conceptPhrasePatterns(conceptGroups));");
  const termPatternIndex = src.indexOf("for (const term of conceptTerms)");
  assert.match(src, /rawTerms\.every\(term => !HIGHLIGHT_STOPWORDS\.has/);
  assert.ok(phrasePatternIndex > -1, "Expected phrase highlight pattern to be built from raw query terms");
  assert.ok(conceptPatternIndex > -1, "Expected concept phrase pattern fallback");
  assert.ok(termPatternIndex > -1, "Expected individual concept term fallback");
  assert.ok(phrasePatternIndex < conceptPatternIndex, "Literal phrase highlights should be registered first");
  assert.ok(conceptPatternIndex < termPatternIndex, "Concept phrase highlights should be registered before individual terms");
});

test("search result snippets and decision reader share concept-aware highlighting", async () => {
  const searchSrc = await fs.readFile(searchPagePath, "utf8");
  const decisionSrc = await fs.readFile(decisionReaderPath, "utf8");

  assert.match(searchSrc, /import \{ locateFirstHighlight, renderHighlightedSearchText \} from "\.\/highlighting"/);
  // The short preview goes through the same highlighter as the full one.
  assert.match(searchSrc, /renderHighlightedSearchText\(excerpt\.text, response\.query,/);
  assert.match(searchSrc, /renderHighlightedSearchText\(editorialPreview\.previewText, response\.query,/);
  // The API's composed top-level snippet leads (it embeds authority/fact layering and the quoted-
  // text visibility guarantee); the raw passages remain as fallbacks.
  assert.match(searchSrc, /renderHighlightedSearchText\(result\.snippet \|\| result\.primaryAuthorityPassage\?\.snippet \|\| result\.matchedPassage\?\.snippet \|\| "", response\.query,/);
  assert.match(decisionSrc, /import \{ renderHighlightedSearchText \} from "\.\.\/\.\.\/highlighting"/);
  assert.match(decisionSrc, /const highlightQuery = query\.length <= 2000 \? query : "";/);
  assert.match(decisionSrc, /renderHighlightedSearchText\(text, highlightQuery,/);
});

test("decision reader highlights phrase evidence without noisy substring matches", async () => {
  const src = await fs.readFile(highlightingPath, "utf8");

  assert.match(src, /function meaningfulHighlightTerms\(query: string\)/);
  assert.match(src, /\(\?<!\[A-Za-z0-9\]\)/);
  assert.match(src, /\(\?!\[A-Za-z0-9\]\)/);
  assert.match(src, /\.sort\(\(a, b\) => b\.length - a\.length\)/);
  assert.doesNotMatch(src, /\bindexOf\(/, "Highlighter should not rely on substring matching for evidence marks");
});

test("full decision reader shares the system typography without a font download", async () => {
  const css = await fs.readFile(globalsPath, "utf8");

  assert.match(css, /--font-ui: ui-sans-serif, system-ui,/);
  assert.doesNotMatch(css, /@import|@font-face|fonts\.google/);
  assert.match(css, /body\s*\{[\s\S]*font-family: var\(--font-ui\);/);
  assert.doesNotMatch(css, /body,\s*\nbutton,/, "The control font reset must not overwrite the body font");
  const paragraphRule = css.match(/\n\.decision-reader__paragraph \{([^}]*)\}/)?.[1] ?? "";
  assert.match(paragraphRule, /font-family: var\(--font-ui\);/);
  // About 70 characters a line: long enough to read in phrases, short enough to find the next line.
  assert.match(paragraphRule, /max-width: 64ch;/);
  assert.match(paragraphRule, /line-height: 1\.65;/);
  assert.match(paragraphRule, /text-rendering: optimizeLegibility;/);
});

test("search requests expanded conclusion previews and highlights them before opening", async () => {
  const src = await fs.readFile(searchPagePath, "utf8");

  assert.match(src, /const SEARCH_PREVIEW_MAX_LENGTH = 1200;/);
  assert.match(src, /snippetMaxLength: SEARCH_PREVIEW_MAX_LENGTH/);
  assert.match(src, /previewText\.length >= SEARCH_PREVIEW_MAX_LENGTH/);
  assert.match(src, /renderHighlightedSearchText\(editorialPreview\.previewText, response\.query,/);
});

test("ranked cards expose the matching excerpt, missing words and ordinary and mixed quote examples", async () => {
  const src = await fs.readFile(searchPagePath, "utf8");
  assert.match(src, /queryMatch && group\.top\.matchedPassage\?\.snippet/);
  assert.match(src, /queryMatch\.missing\.length > 0/);
  assert.match(src, /Missing from this passage/);
  assert.match(src, /const readerAnchor = group\.top\.evidenceParagraph \?\? group\.top\.paragraphAnchor/);
  assert.match(src, /encodeURIComponent\(readerAnchor\)/);
  assert.match(src, /mold in the kitchen windows/);
  assert.match(src, /“kitchen window” mold/);
  assert.match(src, /remove the quotes/);
  assert.doesNotMatch(src, /noisy junk/);
});
