import assert from 'node:assert/strict';
import test from 'node:test';
import { loadTs } from './helpers/load-ts.mjs';

const { asksMixedExpenseCertification, mixedExpenseFinding } = loadTs('src/services/assistant-expense-findings.ts');

test('mixed expense questions retain a complete explanation of costs excluded and certified',()=>{
  assert.ok(asksMixedExpenseCertification('How did the judge allocate the invoice combining repairs and capital improvements?'));
  assert.equal(asksMixedExpenseCertification('What is the filing date for a capital improvement petition?'),false);
  assert.equal(asksMixedExpenseCertification('What rent increase was certified in this capital improvement case?'),false);
  const excluded='The combined $1,500 construction supervision fee is not certified because it includes repairs as well as capital improvements.';
  const eligible='Only the amount of $900 is certified, which represents the construction supervision fee for the required seismic work.';
  const finding=mixedExpenseFinding(`The landlord submitted an invoice.\n\n${excluded} ${eligible}`,'Conclusions of Law','L200323');
  assert.deepEqual(finding,{quote:`${excluded} ${eligible}`,rank:3,complete:true});
  const unrelated='Only the amount of $900 is certified, which represents the blueprints for required seismic work.';
  assert.deepEqual(mixedExpenseFinding(`${excluded} ${unrelated}`,'Conclusions of Law','L200323'),
    {quote:excluded,rank:2,complete:false});
  const denied='Since the landlord did not provide a breakdown of the repair charges, the entire invoice is denied.';
  assert.deepEqual(mixedExpenseFinding(`${excluded} ${denied}`,'Conclusions of Law','L200323'),
    {quote:`${excluded} ${denied}`,rank:4,complete:true});
  assert.equal(asksMixedExpenseCertification('How did L200323 allocate bills for repairs and capital improvements?'),false);
  assert.equal(asksMixedExpenseCertification('Compare decisions on allocating bills for repairs and capital improvements.'),false);
  assert.equal(asksMixedExpenseCertification('Were bills for repairs and capital improvements granted or denied certification?',false),false);
  assert.equal(asksMixedExpenseCertification('How did the judge allocate the invoice combining repairs and capital improvements?',true),false);
});

test('a blanket rule, hypothetical bill, foreign case, or detached dollar figure cannot establish the mixed-expense outcome',()=>{
  const counterexamples=[
    'The regulation states that the $1,500 fee is not certified because it includes repairs.',
    'If the fee includes repairs, the $1,500 amount is not certified because it is not a capital improvement.',
    'In the prior Decision in Case No. L200324, the $1,500 fee was not certified because it included repairs.',
    'A contractor submitted an invoice for $1,500. The repairs are not certified because they are not a capital improvement.',
    'The $1,500 fee is not certified. The tenant complained about the capital work.',
    'The $500 repair costs were not disallowed because the maintenance work was necessary.',
    'The $500 repair costs were never excluded from the certified costs because the maintenance work was necessary.',
    'The remaining $1,500 is listed in the certified capital improvement cost in Table 1.'
  ];
  for(const text of counterexamples)assert.equal(mixedExpenseFinding(text,'Conclusions of Law','L200323'),undefined,text);
});
