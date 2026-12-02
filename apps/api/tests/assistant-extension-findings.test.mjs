import test from 'node:test';
import assert from 'node:assert/strict';
import {loadTs} from './helpers/load-ts.mjs';
const {asksConstructionExtensionRuling,constructionExtensionFinding,requestedExtensionOutcome}=loadTs('src/services/assistant-extension-findings.ts');

test('construction time applications use the actual reasons and disposition',()=>{
  assert.equal(asksConstructionExtensionRuling('Why did the tribunal grant an extension of time for the construction?'),true);
  assert.equal(asksConstructionExtensionRuling('How long do I have to file an appeal?'),false);
  assert.equal(asksConstructionExtensionRuling('Why was additional time to appeal the construction decision granted?'),false);
  assert.equal(asksConstructionExtensionRuling('What did the tenant pay for additional time in temporary lodging?'),false);
  const text='The judge finds that the time estimate to complete the work was reasonable. The evidence showed that the damaged foundations delayed the work. The tenant filed unrelated claims.';
  assert.equal(constructionExtensionFinding(text,'CONCLUSIONS OF LAW','L200001').snippet,text.slice(0,text.indexOf(' The tenant')));
  const ruling='The landlord is granted an extension of time to complete the rehabilitation work.';
  assert.equal(constructionExtensionFinding(ruling,'ORDER','L200001').snippet,ruling);
  assert.equal(constructionExtensionFinding(ruling,'PARTIES’ CONTENTIONS','L200001'),undefined);
});

test('an earlier decision or a conditional requirement cannot supply this disposition',()=>{
  const prior='The decision in L190001 granted an extension of time to complete the work.';
  const rule='If the landlord needs more time to complete the work it shall file evidence of delay.';
  assert.equal(constructionExtensionFinding(prior,'ORDER','L200001'),undefined);
  assert.equal(constructionExtensionFinding('The previous case was L190001. The judge granted an extension of time to complete the work.','ORDER','L200001'),undefined);
  assert.equal(constructionExtensionFinding(rule,'CONCLUSIONS OF LAW','L200001'),undefined);
});

test('party opinions and fee awards cannot count as findings on an extension',()=>{
  for(const text of [
    'The landlord contends that additional time for construction is reasonable.',
    'The court awarded the filing fee because the construction time estimate was reasonable.',
    'Despite denying an extension of time for construction, the petition for costs is granted.'
  ]) assert.equal(constructionExtensionFinding(text,'CONCLUSIONS OF LAW','L200001'),undefined);
  const sentence='An extension of time to complete the work was denied because necessary permits were missing.';
  assert.equal(requestedExtensionOutcome('Why did the board grant more time for construction?'),'granted');
  assert.equal(constructionExtensionFinding(sentence,'ORDER','L200001').outcome,'denied');
});
