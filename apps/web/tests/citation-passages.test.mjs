import test from 'node:test';
import assert from 'node:assert/strict';
import { loadTs } from '../../api/tests/helpers/load-ts.mjs';
const { distinctCitedPassages } = loadTs('../web/src/lib/citation-passages.ts');

const passage = (chunkId, snippet, sectionLabel = 'Findings of Fact') => ({ chunkId, snippet, sectionLabel, paragraphAnchor: 'p1' });
const award = passage('c1', 'The tenant is granted a rent reduction of $150.00 per month. The reduction runs from March through August.', 'Order');
const notice = passage('c2', 'The landlord was notified in writing in March.');
const repair = passage('c3', 'The leak was repaired in August.', '');

test('a cited decision shows each excerpt once, in the existing order and with its own label', () => {
  assert.deepEqual(distinctCitedPassages({ additionalPassages: [repair], primaryAuthorityPassage: award, supportingFactPassage: notice }).map(row => [row.label, row.snippet]), [
    ['Excerpt', repair.snippet], ['Order', award.snippet], ['Findings of Fact', notice.snippet]]);
  // Saved chats can hold the lead passage again as an additional or supporting passage.
  assert.deepEqual(distinctCitedPassages({ additionalPassages: [award], primaryAuthorityPassage: award }).map(row => row.snippet), [award.snippet]);
  assert.deepEqual(distinctCitedPassages({ primaryAuthorityPassage: notice, supportingFactPassage: { ...notice, snippet: notice.snippet.replace(/ /g, '\n ') } }).length, 1);
  assert.deepEqual(distinctCitedPassages({ additionalPassages: [notice, notice, repair], primaryAuthorityPassage: award }).map(row => row.snippet), [notice.snippet, repair.snippet, award.snippet]);
});

test('an excerpt contained in another shown passage is left out, whichever comes first', () => {
  const sentence = passage('c1', 'The reduction runs from March through August.');
  assert.deepEqual(distinctCitedPassages({ additionalPassages: [sentence], primaryAuthorityPassage: award }).map(row => row.snippet), [award.snippet]);
  assert.deepEqual(distinctCitedPassages({ additionalPassages: [award], primaryAuthorityPassage: sentence, supportingFactPassage: notice }).map(row => row.snippet), [award.snippet, notice.snippet]);
});

test('missing and empty passages are skipped and keys stay unique', () => {
  assert.deepEqual(distinctCitedPassages({}), []);
  assert.deepEqual(distinctCitedPassages({ additionalPassages: [], primaryAuthorityPassage: { chunkId: 'c9', snippet: '   ' }, supportingFactPassage: undefined }), []);
  const rows = distinctCitedPassages({ additionalPassages: [passage('c1', 'First excerpt.'), passage('c1', 'Second excerpt.')], primaryAuthorityPassage: passage('c1', 'Third excerpt.') });
  assert.equal(new Set(rows.map(row => row.key)).size, 3);
});
