import test from 'node:test';
import assert from 'node:assert/strict';
import { loadTs } from './helpers/load-ts.mjs';

const { meaningfulLexicalTokens } = loadTs('src/services/search-text.ts');
const { tokenSurfaceVariants, phraseConceptVariantsForToken } = loadTs('src/services/search-concepts.ts');
const { chooseSnippetForTargets } = loadTs('src/services/search-snippets.ts');

test('H2 & Claude B3: meaningfulLexicalTokens retains 3-letter domain terms while rejecting generic 3-letter filler', () => {
  assert.ok(meaningfulLexicalTokens('rat in bathroom').includes('rat'));
  assert.ok(meaningfulLexicalTokens('dog noise eviction').includes('dog'));
  const bedBugTokens = meaningfulLexicalTokens('bed bug infestation');
  assert.ok(bedBugTokens.includes('bed') && bedBugTokens.includes('bug'));
  assert.ok(meaningfulLexicalTokens('hot water outage').includes('hot'));
  const agencyTokens = meaningfulLexicalTokens('DBI NOV habitability');
  assert.ok(agencyTokens.includes('dbi') && agencyTokens.includes('nov'));
  assert.ok(meaningfulLexicalTokens('OMI eviction').includes('omi'));

  // Claude B3: generic 3-letter filler ("new", "get", "you", "all", "any", "due") must NOT crowd out substantive terms
  const capTokens = meaningfulLexicalTokens('is a new roof a capital improvement');
  assert.ok(capTokens.includes('capital'), 'must keep capital');
  assert.ok(!capTokens.includes('new'), 'must not spend a slot on generic "new"');

  const depositTokens = meaningfulLexicalTokens('how do you get any deposit back due after move out');
  assert.ok(depositTokens.includes('deposit'));
  for (const filler of ['you', 'get', 'any', 'due', 'out']) {
    assert.ok(!depositTokens.includes(filler), `must exclude generic 3-letter filler "${filler}"`);
  }

  // Codex re-review P2 #3: filler-only queries must also be excluded when searched alone
  for (const filler of ['you', 'get', 'new', 'any', 'all', 'due']) {
    assert.deepEqual(meaningfulLexicalTokens(filler), [], `filler-only query "${filler}" must return empty lexical tokens`);
  }
  for (const domain of ['rat', 'dog', 'bed', 'bug', 'hot', 'dbi', 'nov', 'omi', 'awe', 'hud', 'adu', 'sro']) {
    assert.deepEqual(meaningfulLexicalTokens(domain), [domain], `domain 3-letter query "${domain}" must be retained`);
  }
});

test('H3 & Codex P2 #10: tokenSurfaceVariants covers legal morphology without nonsense plurals or opposite habitability findings', () => {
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
  assert.ok(!uninhabitable.includes('habitable'), 'uninhabitable must not match opposite finding habitable');
  assert.ok(!tokenSurfaceVariants('habitable').includes('uninhabitable'), 'habitable must not match uninhabitable');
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
