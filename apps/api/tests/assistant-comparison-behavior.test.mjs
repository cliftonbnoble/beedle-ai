import assert from 'node:assert/strict';
import test from 'node:test';
import { loadTs } from './helpers/load-ts.mjs';

const { asksAssistantDispositionComparison, assistantComparisonTopic, comparisonBasisExcerpt, completeAssistantComparison } = loadTs('src/services/assistant-comparison.ts');
const { assistantEvidence, parseAssistantClaims } = loadTs('src/services/assistant-evidence.ts');
const { anchorAssistantQuotes } = loadTs('src/services/assistant-quote-anchors.ts');

const question = 'Compare a case where loss of elevator service reduced the rent with one where the tenant lost that claim.';
const award = 'The Board awarded a rent reduction for the loss of elevator service.';
const denial = 'No rent reduction is warranted for the loss of elevator service.';

function decision(citation, ruling) {
  const chunkText = 'The record establishes an interruption.\n\n' + ruling;
  return { documentId: citation, citation, primaryAuthorityPassage: {
    chunkId: citation + '-chunk', sectionLabel: 'Conclusions of Law', snippet: chunkText,
    paragraphAnchor: 'conclusions-p1', citationAnchor: citation + '#conclusions-p1',
    quoteSource: { chunkText, paragraphAnchor: 'conclusions-p1', paragraphAnchorEnd: 'conclusions-p2' }
  }};
}

test('comparison completes a one-sided answer from the other original ruling and anchors both quotations', () => {
  assert.equal(asksAssistantDispositionComparison(question), true);
  assert.equal(assistantComparisonTopic(question), 'elevator service');
  const decisions = [
    decision('T950101', award),
    decision('T950102', 'The landlord’s contention concerning elevator service is rejected.'),
    decision('T950103', 'If elevator service is unavailable, the petition may be denied.'),
    decision('T950104', 'The Board denied a rent reduction for the security deposit.'),
    decision('T950105', denial)
  ];
  const modelClaims = parseAssistantClaims(JSON.stringify({claims: [{text: award, evidence: [{sourceId: 'S1', quote: award}]}]}), assistantEvidence(decisions), decisions);
  const onTopic = text => text.includes('elevator service');
  const selected = completeAssistantComparison(modelClaims, decisions, onTopic);
  assert.deepEqual(selected.missing, []);
  const spans = anchorAssistantQuotes(selected.claims, decisions).map(claim => claim.evidence[0]);
  assert.deepEqual(spans.map(span => [span.documentId, span.paragraphAnchor, span.quote]), [
    ['T950101', 'conclusions-p2', award], ['T950105', 'conclusions-p2', denial]
  ]);
  assert.equal(selected.claims[1].status, 'source_excerpt');
  const partial = completeAssistantComparison(modelClaims, decisions.slice(0, -1), onTopic);
  assert.deepEqual(partial.missing, ['unfavorable']);
  assert.equal(partial.claims.length, 1);
});

test('comparison keeps the complete factual finding and qualification attached to an express denial', () => {
  const finding = 'The Administrative Law Judge finds that elevator service was excluded from the rental agreement.';
  const bridge = 'This finding is not altered by the mistaken billing statement.';
  const ruling = 'Therefore, no rent reduction is warranted for the loss of elevator service.';
  const chunk = finding + '\n\n' + bridge + ' ' + ruling;
  const onTopic = text => text.includes('elevator service');
  const basis = comparisonBasisExcerpt(chunk, ruling, onTopic, 'T950105');
  assert.equal(basis, [finding, bridge, ruling].join(' '));
  assert.equal(comparisonBasisExcerpt(chunk.replace('This finding', 'The rent order'), ruling, onTopic, 'T950105'), undefined);
  assert.equal(comparisonBasisExcerpt(chunk.replace('The Administrative Law Judge finds', 'The landlord alleged'), ruling, onTopic, 'T950105'), undefined);
  assert.equal(comparisonBasisExcerpt(chunk.replace('elevator service was excluded', 'laundry service was excluded'), ruling, onTopic, 'T950105'), undefined);
  const denial = decision('T950105', ruling);
  denial.primaryAuthorityPassage.snippet = basis;
  denial.primaryAuthorityPassage.quoteSource.chunkText = chunk;
  const selected = completeAssistantComparison([], [denial], onTopic);
  assert.deepEqual(selected.missing, ['favorable']);
  const [span] = anchorAssistantQuotes(selected.claims, [denial])[0].evidence;
  assert.equal(span.quote, basis);
  assert.equal(span.paragraphAnchor, 'conclusions-p1');
});

test('a second distinct issue does not inherit the first comparison topic',()=>{
  const {assistantComparisonTopic}=loadTs('src/services/assistant-comparison.ts');
  assert.equal(assistantComparisonTopic('Compare a case where losing parking reduced the rent with one where the tenant lost that claim.'),'parking');
  assert.equal(assistantComparisonTopic('Compare a case where losing parking reduced the rent with one where a heating repair claim was denied.'),undefined);
});

test('two excerpts in one case cannot stand in for two compared decisions',()=>{
  const otherOutcome='The Board dismissed the elevator service claim for the following month.';
  const row=decision('T950104',award + ' ' + otherOutcome);
  const claims=parseAssistantClaims(JSON.stringify({claims:[{text:award,evidence:[
    {sourceId:'S1',quote:award},{sourceId:'S1',quote:otherOutcome}
  ]}]}),assistantEvidence([row]),[row]);
  const compared=completeAssistantComparison(claims,[row],text=>text.includes('elevator service'));
  assert.deepEqual(compared.missing,['unfavorable']);
  assert.equal(compared.claims.length,1);
});
