import assert from 'node:assert/strict';
import test from 'node:test';
import { loadTs } from './helpers/load-ts.mjs';

const { asksAssistantDispositionComparison, assistantComparisonTopic, comparisonBasisExcerpt, completeAssistantComparison, positiveRentExampleMatcher } = loadTs('src/services/assistant-comparison.ts');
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


test('an explicit positive example replaces a denial with a matching operative award',()=>{
  const onTopic=positiveRentExampleMatcher('Are there older decisions that reduced rent for mice or damaged laundry machines?');
  assert.equal(typeof onTopic,'function');
  const refused='No rent reduction is warranted for mice.';
  const granted='The Board awarded a rent reduction for the damaged laundry machines.';
  const decisions=[
    decision('T950106',refused),
    decision('T950107','The Board awarded a rent reduction for loss of parking.'),
    decision('T950108','If laundry machines are damaged, a rent reduction may be awarded.'),
    decision('T950110','The Board approved a rent increase for the damaged laundry machines.'),
    decision('T950109',granted)
  ];
  const denialClaims=parseAssistantClaims(JSON.stringify({claims:[{text:refused,evidence:[{sourceId:'S1',quote:refused}]}]}),assistantEvidence(decisions),decisions);
  const selected=completeAssistantComparison(denialClaims,decisions,onTopic,['favorable']);
  assert.deepEqual(selected.missing,[]);
  const [span]=anchorAssistantQuotes(selected.claims,decisions)[0].evidence;
  assert.equal(span.documentId,'T950109');
  assert.equal(span.quote,granted);
  assert.equal(span.excerpt.slice(span.start,span.end),granted);
  assert.equal(span.paragraphAnchor,'conclusions-p2');
  const absent=completeAssistantComparison(denialClaims,decisions.slice(0,-1),onTopic,['favorable']);
  assert.deepEqual(absent,{claims:[],missing:['favorable']});
  assert.equal(positiveRentExampleMatcher('Compare decisions where rent was reduced for mice with cases where that claim was denied.'),undefined);
});


test('positive examples match the affirmative reason and ignore contrasted conditions',()=>{
  const mice=positiveRentExampleMatcher('Are there cases where rent was reduced for mice?');
  const heat=positiveRentExampleMatcher('Are there decisions that reduced rent for heating loss?');
  const contrast='The Board awarded a rent reduction for heating loss rather than for mice.';
  assert.equal(mice(contrast),false);
  assert.equal(heat(contrast),true);
  assert.equal(mice('The Board awarded a rent reduction because of heating loss, but not for mice.'),false);
  assert.equal(mice('The Board awarded a rent reduction for heating loss, not mice.'),false);
  assert.equal(mice('The record describes mice. The Board awarded a rent reduction due to heating loss.'),false);
  assert.equal(mice('The Board awarded a rent reduction for heating loss until mice were removed.'),false);
  assert.equal(mice('Because of mice, the Board awarded a rent reduction.'),true);
  assert.equal(heat('The Board awarded a rent reduction for heating loss and mold.'),true);
  const candidate=decision('T950120',contrast);
  const selected=completeAssistantComparison([], [candidate],mice,['favorable']);
  assert.deepEqual(selected,{claims:[],missing:['favorable']});
});

test('a request for examples lists every decision with a matching ruling when the model supplies none',()=>{
  const mice=positiveRentExampleMatcher('Are there cases where rent was reduced for mice?');
  const first='The Board awarded a rent reduction for mice.';
  const second='A rent reduction is granted because of mice in the unit.';
  const third='The Board awarded a rent reduction for mice in the kitchen.';
  const twoRulings=decision('T950133',third);
  twoRulings.primaryAuthorityPassage.snippet+=' The Board awarded a further rent reduction for mice in the hallway.';
  twoRulings.primaryAuthorityPassage.quoteSource.chunkText+=' The Board awarded a further rent reduction for mice in the hallway.';
  const decisions=[
    decision('T950130','No rent reduction is warranted for mice.'),
    decision('T950131',first),
    decision('T950134','The Board awarded a rent reduction for loss of parking.'),
    decision('T950132',second),
    decision('T950135','If mice are present, a rent reduction may be awarded.'),
    twoRulings
  ];
  const selected=completeAssistantComparison([],decisions,mice,['favorable']);
  assert.deepEqual(selected.missing,[]);
  assert.deepEqual(selected.claims.map(claim=>claim.id),['C1','C2','C3']);
  assert.deepEqual(selected.claims.map(claim=>claim.status),['source_excerpt','source_excerpt','source_excerpt']);
  assert.deepEqual(selected.claims.map(claim=>claim.text),[`T950131: “${first}”`,`T950132: “${second}”`,`T950133: “${third}”`]);
  // One excerpt per decision, each quoted from its own decision.
  assert.deepEqual(selected.claims.map(claim=>claim.evidence.map(span=>span.documentId)),[['T950131'],['T950132'],['T950133']]);
  const anchored=anchorAssistantQuotes(selected.claims,decisions);
  for(const claim of anchored)for(const span of claim.evidence)assert.equal(span.excerpt.slice(span.start,span.end),span.quote);

  // A comparison still shows one ruling per side.
  const compared=completeAssistantComparison([],decisions,text=>/\bmice\b/.test(text));
  assert.deepEqual(compared.missing,[]);
  assert.deepEqual(compared.claims.map(claim=>claim.evidence[0].documentId),['T950131','T950130']);
});
