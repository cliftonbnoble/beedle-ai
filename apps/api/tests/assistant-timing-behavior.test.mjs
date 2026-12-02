import assert from 'node:assert/strict';
import test from 'node:test';
import { loadTs } from './helpers/load-ts.mjs';

const { assistantTimingClaims, assistantTimingExcerpts, assistantTimingIssue } = loadTs('src/services/assistant-timing.ts');
const { assistantOwnExcerpt } = loadTs('src/services/assistant-provenance.ts');

function decision(citation, snippet) {
  return { documentId:citation, citation, matchedPassage:{
    chunkId:citation, sectionLabel:'Conclusions of Law', snippet, paragraphAnchor:'conclusions-p4', citationAnchor:citation+'#conclusions-p4'
  }};
}

test('a restored heat example retains its own bounded earlier award and excludes unrelated work', () => {
  const issue=assistantTimingIssue('Does the rent reduction continue after they repair the furnace?');
  const earlier='The landlord is liable for rent reductions through March 7, 2024 when the repaired furnace was installed.';
  const restored='Since the furnace was repaired on March 7, 2024, no reduction in base rent is warranted after that date.';
  const distractor='Once the roof work is completed, the landlord must give notice before restoring the rent by the corresponding rent reduction.';
  const conditional='If the heating system is repaired, no reduction in base rent is warranted.';
  const differentObject='The landlord is liable for rent reductions through March 7, 2024 when the wall heater was installed.';
  const allegation='The landlord testified that the furnace was repaired on March 7, 2024, and no reduction in base rent is warranted after that date.';
  const selected=assistantTimingClaims(issue,[decision('T959001', distractor+' '+conditional+' '+allegation),decision('T959002',differentObject+' '+earlier+' '+restored)]);
  assert.deepEqual(selected.map(claim=>claim.text),[restored,earlier]);
  assert.deepEqual(selected.map(claim=>claim.evidence[0].documentId),['T959002','T959002']);
  assert.deepEqual(assistantTimingClaims(issue,[decision('T959003',differentObject+' '+restored)]).map(claim=>claim.text),[restored]);
  assert.deepEqual(assistantTimingClaims(issue,[decision('T959003',allegation)]),[]);
  assert.equal(assistantTimingIssue('Compare granted and denied ongoing rent reductions after a furnace was repaired.'),undefined);
  assert.equal(assistantTimingIssue('Has the Board granted and denied rent reductions after a furnace was repaired?'),undefined);
});

test('rescission after notice follows the actual disposition concerning recorded constraints', () => {
  const issue=assistantTimingIssue('May the owner withdraw an owner move-in eviction notice after the tenant left?');
  const rule='The only basis for rescission of recorded constraints is that the tenant did not vacate after the owner move-in eviction notice was served.';
  const ruling='The request to rescind the notice of constraints is denied.';
  const application='Since the tenant in fact vacated after service of the eviction notice, no basis for rescission was shown in this case.';
  const other='Since the tenant vacated for unpaid rent before the eviction notice date, the request for rescission was granted.';
  assert.deepEqual(assistantTimingClaims(issue,[decision('L959001',rule+' '+other)]),[]);
  assert.deepEqual(assistantTimingClaims(issue,[decision('L959001',application+' '+ruling)]),[]);
  assert.deepEqual(assistantTimingClaims(issue,[decision('L959001',rule),decision('L959002',application+' '+ruling)]),[]);
  const selected=assistantTimingClaims(issue,[decision('L959001',other),decision('L959002',rule+' '+application+' '+ruling)]);
  assert.deepEqual(selected.map(claim=>claim.text),[application,ruling]);
  const chunk='In prior Case No. L959001 the Board found as follows:\n\n'+application;
  assert.deepEqual(assistantTimingExcerpts(issue,chunk,'Conclusions of Law',assistantOwnExcerpt(chunk,'L959002',false)),[]);
  assert.equal(assistantTimingIssue('May an owner withdraw a rent increase notice after the tenant left?'),undefined);
  assert.equal(assistantTimingIssue('May an owner withdraw an owner move-in eviction notice before the tenant leaves?'),undefined);
});
