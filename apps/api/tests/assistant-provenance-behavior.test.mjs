import assert from 'node:assert/strict';
import test from 'node:test';
import { loadTs } from './helpers/load-ts.mjs';

const { assistantOwnExcerpt } = loadTs('src/services/assistant-provenance.ts');
const { assistantEvidence, extractiveAssistantClaims, parseAssistantClaims } = loadTs('src/services/assistant-evidence.ts');

const quotedAward = 'Additionally, a monthly rent reduction was granted for the damaged apartment door.';
const ownAward = 'The Board granted a rent reduction for the broken intercom.';
const historical = quotedAward + ' The tenants appealed the Decision in Case No. T950010. Administrative notice is taken of that decision.';
const chunk = historical + '\n\n' + ownAward;
const citation = 'T950011';
const passage = (snippet, chunkText, id) => ({
  snippet, chunkId: id, sectionLabel: 'Findings of Fact', paragraphAnchor: 'findings-p2',
  citationAnchor: citation + '#findings-p2', quoteSource: { chunkText, paragraphAnchor: 'findings-p2' }
});

test('a later same-paragraph attribution bars a clipped award in both model and extractive evidence', () => {
  const decisions = [{documentId: 'current', citation,
    primaryAuthorityPassage: passage(quotedAward, chunk, 'foreign'),
    matchedPassage: passage(quotedAward, chunk, 'duplicate'),
    additionalPassages: [passage(ownAward, chunk, 'own')]
  }];
  const evidence = assistantEvidence(decisions);
  assert.deepEqual(evidence.map(source => source.text), [ownAward]);
  assert.deepEqual(extractiveAssistantClaims(evidence).map(claim => claim.text), [ownAward]);
  assert.throws(() => parseAssistantClaims(JSON.stringify({claims: [{text:quotedAward, evidence:[{sourceId:'S1',quote:quotedAward}]}]}), evidence, decisions), /quote_not_in_evidence/);
});

test('anonymous additive continuations and direct prior decisions do not prove a current award', () => {
  assert.equal(assistantOwnExcerpt(quotedAward, citation, false)(quotedAward), false);
  assert.equal(assistantOwnExcerpt('In prior Case No. T950010, the Board granted a rent reduction.', citation, true)('the Board granted a rent reduction.'), false);
  assert.equal(assistantOwnExcerpt('In a prior decision the Board granted a rent reduction.', citation, false)('the Board granted a rent reduction.'), false);
  const own = 'Additionally, in this proceeding the Board grants a rent reduction for the broken intercom.';
  assert.equal(assistantOwnExcerpt(own, citation, false)(own), true);
  assert.equal(assistantOwnExcerpt(chunk, citation, false)(ownAward), true);
  assert.equal(assistantOwnExcerpt('In Case No. T950011, the Board granted a rent reduction.', citation, true)('the Board granted a rent reduction.'), true);
});

test('foreign attribution reaches adjacent continued passages until the text explicitly returns to the current case', () => {
  const lead = 'In prior Case No. T950010 the Board entered the following order:';
  const plainAward = 'A monthly rent reduction was granted for the damaged apartment door.';
  const continuation = 'Accordingly, the tenant was awarded an additional credit.';
  const current = 'In this proceeding, the Board granted a rent reduction for the broken intercom.';
  const history = [lead, quotedAward, continuation, current].join('\n\n');
  const fromChunk = assistantOwnExcerpt(history, citation, true);
  assert.equal(fromChunk(quotedAward), false);
  assert.equal(fromChunk(continuation), false);
  assert.equal(fromChunk(current), true);
  const reset = 'Additionally, in this proceeding the Board granted a repair credit.';
  assert.equal(assistantOwnExcerpt([lead, quotedAward, reset].join('\n\n'), citation, false)(reset), true);
  assert.equal(assistantOwnExcerpt([lead, plainAward].join('\n\n'), citation, false)(plainAward), false);
  const decisions = [{documentId: 'current', citation,
    primaryAuthorityPassage: passage(quotedAward, history, 'foreign'),
    matchedPassage: passage(current, history, 'own')
  }];
  assert.deepEqual(assistantEvidence(decisions).map(source => source.text), [current]);
});
