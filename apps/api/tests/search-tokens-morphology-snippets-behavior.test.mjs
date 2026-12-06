import test from 'node:test';
import assert from 'node:assert/strict';
import { loadTs } from './helpers/load-ts.mjs';

const { meaningfulLexicalTokens } = loadTs('src/services/search-text.ts');
const { tokenSurfaceVariants, phraseConceptVariantsForToken } = loadTs('src/services/search-concepts.ts');
const { chooseSnippetForTargets } = loadTs('src/services/search-snippets.ts');

test('H2: meaningfulLexicalTokens retains 3-letter domain terms alongside longer words', () => {
  assert.ok(meaningfulLexicalTokens('rat in bathroom').includes('rat'));
  assert.ok(meaningfulLexicalTokens('dog noise eviction').includes('dog'));
  const bedBugTokens = meaningfulLexicalTokens('bed bug infestation');
  assert.ok(bedBugTokens.includes('bed') && bedBugTokens.includes('bug'));
  assert.ok(meaningfulLexicalTokens('hot water outage').includes('hot'));
  const agencyTokens = meaningfulLexicalTokens('DBI NOV habitability');
  assert.ok(agencyTokens.includes('dbi') && agencyTokens.includes('nov'));
  assert.ok(meaningfulLexicalTokens('OMI eviction').includes('omi'));
});

test('H3: tokenSurfaceVariants & concept expansion cover legal morphology without nonsense plurals', () => {
  const evicted = tokenSurfaceVariants('evicted');
  assert.ok(evicted.includes('evict'));
  assert.ok(evicted.includes('eviction'));
  assert.ok(!evicted.includes('evicteds'), 'must not generate nonsense plural evicteds');

  const moldy = phraseConceptVariantsForToken('moldy');
  assert.ok(moldy.includes('mold'));
  assert.ok(moldy.includes('mildew'));
  assert.ok(!moldy.includes('moldys'), 'must not generate nonsense plural moldys');

  const harassed = tokenSurfaceVariants('harassed');
  assert.ok(harassed.includes('harassment'));
  assert.ok(!harassed.includes('harasseds'));

  const uninhabitable = tokenSurfaceVariants('uninhabitable');
  assert.ok(uninhabitable.includes('habitability'));
});

test('H10: chooseSnippetForTargets snaps to word boundaries and prefers whole-word matches over substrings', () => {
  const longText =
    'Preliminary discussion regarding separate administrative rate calculations and procedural filing schedules over several prior years of tenancy. ' +
    'Additional background about administrative rates and ordinary notices sent by regular mail without dispute from either side. ' +
    'During the evidentiary hearing, the tenant testified that a rat entered the kitchen pantry and caused substantial habitability issues.';

  const snippet = chooseSnippetForTargets(longText, ['rat'], 140);
  assert.match(snippet, /\brat\b/i, 'should center on whole-word "rat" instead of substring "separate"/"rate"');
  assert.doesNotMatch(snippet, /^…?[a-z]{1,4}\s/, 'should not begin with a mid-word fragment');
  assert.ok(!snippet.endsWith('subst'), 'should not truncate mid-word');
});
