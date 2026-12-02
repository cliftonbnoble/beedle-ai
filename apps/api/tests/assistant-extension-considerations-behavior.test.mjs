import assert from 'node:assert/strict';
import test from 'node:test';
import { loadTs } from './helpers/load-ts.mjs';

const { asksConstructionExtensionConsiderations, constructionExtensionConsiderations } = loadTs('src/services/assistant-extension-findings.ts');
const { anchorAssistantQuotes } = loadTs('src/services/assistant-quote-anchors.ts');

const question='What factors did the Board consider when the landlord asked for more time for rehabilitation work?';
const reason='The Administrative Law Judge finds that the landlord’s time estimate of June 1, 2016 to complete the work is reasonable. The Administrative Law Judge determined that the landlord filed immediately after discovering unexpected delays in the construction.';
const order='The landlord is granted an extension of time to complete the rehabilitation work until June 1, 2016.';
const unrelatedOrder='The landlord is granted an extension of time to complete the rehabilitation work until July 1, 2016.';
const past='The landlord argued that the time estimate of June 1, 2016 to complete the work was reasonable.';
const fee='The landlord is granted reimbursement of legal fees for the extension petition by June 1, 2016.';

function passage(text,label,index) {
  const anchor='sec'+index+'-p0';
  const chunkText='The tribunal reviewed the record.\n\n'+text;
  return {chunkId:'chunk-'+index,sectionLabel:label,snippet:text,paragraphAnchor:anchor,citationAnchor:'test#'+anchor,
    quoteSource:{chunkText,paragraphAnchor:anchor,paragraphAnchorEnd:'sec'+index+'-p1'}};
}
function decision(reasonText=reason,orders=[order]) {
  return {documentId:'decision',citation:'L160100',primaryAuthorityPassage:passage(reasonText,'Conclusions of Law',1),
    additionalPassages:orders.map((text,i)=>passage(text,'ORDER',i+2))};
}

test('case-specific extension considerations preserve the exact finding and linked order',()=>{
  assert.equal(asksConstructionExtensionConsiderations(question),true);
  const cases=[decision(reason,[unrelatedOrder,order])];
  const result=constructionExtensionConsiderations(cases,question);
  assert.equal(result.complete,true);
  const claims=anchorAssistantQuotes(result.claims,cases);
  assert.deepEqual(claims.map(claim=>claim.text),[reason,order]);
  for(const {evidence:[span]} of claims)assert.equal(span.excerpt.slice(span.start,span.end),span.quote);
  assert.deepEqual(claims.map(claim=>claim.evidence[0].paragraphAnchor),['sec1-p1','sec3-p1']);
});

test('allegations and unrelated orders cannot complete the construction explanation',()=>{
  assert.deepEqual(constructionExtensionConsiderations([decision(past)],question),{claims:[],complete:false});
  for(const orders of [[unrelatedOrder],[fee],[order,order.replace('the rehabilitation work','a different rehabilitation project')]]) {
    const partial=constructionExtensionConsiderations([decision(reason,orders)],question);
    assert.equal(partial.complete,false);
    assert.deepEqual(partial.claims.map(claim=>claim.text),[reason]);
  }
  const sameDateOtherProperty=decision(reason.replace('complete the work','complete the work at 910 Pine Street'),
    [order.replace('rehabilitation work','rehabilitation work at 820 Pine Street')]);
  assert.equal(constructionExtensionConsiderations([sameDateOtherProperty],question).complete,false);
  const other={...decision(past),documentId:'different',citation:'L160200'};
  assert.equal(constructionExtensionConsiderations([decision(reason,[]),other],question).complete,false);
  assert.equal(asksConstructionExtensionConsiderations('Compare which factors the Board considered when the landlord asked for more time for rehabilitation work.'),false);
  assert.equal(asksConstructionExtensionConsiderations('What factors did L160100 consider when the landlord asked for more time for rehabilitation work?'),false);
  assert.equal(asksConstructionExtensionConsiderations(question,true),false);
});

test('location linkage requires normalized address and explicit-unit agreement',()=>{
  const atPine=reason.replace('complete the work','complete the work at 910 Pine Street');
  const pineOrder=location=>order.replace('rehabilitation work',`rehabilitation work ${location}`);
  for(const text of [pineOrder('at 820 Pine St.'),pineOrder('for 820 Pine Street'),order,pineOrder('at 820 Calle Real')]) {
    const partial=constructionExtensionConsiderations([decision(atPine,[text])],question);
    assert.equal(partial.complete,false,text);
    assert.equal(partial.claims.length,1);
  }
  assert.equal(constructionExtensionConsiderations([decision(reason,[pineOrder('at 910 Pine Street')])],question).complete,false);
  assert.equal(constructionExtensionConsiderations([decision(atPine,[pineOrder('for 910 Pine St.')])],question).complete,true);
  const atUnit=atPine.replace('Pine Street','Pine Street, unit #4');
  for(const text of [pineOrder('at 910 Pine Street unit #5'),pineOrder('at 910 Pine Street')]) {
    assert.equal(constructionExtensionConsiderations([decision(atUnit,[text])],question).complete,false);
  }
  assert.equal(constructionExtensionConsiderations([decision(atUnit,[pineOrder('for 910 Pine St., Apt. 4')])],question).complete,true);
});

test('a contiguous own finding and grant can complete an explanation without a one-sided address',()=>{
  const result=decision(reason,[order.replace('rehabilitation work','rehabilitation work at 910 Pine Street')]);
  const conclusion='Accordingly, the tenant’s objections do not defeat the present petition.';
  const ownGrant='The landlord’s petition for extension of time until June 1, 2016 to complete the rehabilitation work is therefore granted.';
  result.primaryAuthorityPassage.quoteSource.chunkText+=` ${conclusion} ${ownGrant}`;
  const selected=constructionExtensionConsiderations([result],question);
  assert.equal(selected.complete,true);
  const [span]=anchorAssistantQuotes(selected.claims,[result])[0].evidence;
  assert.equal(span.quote,`${reason} ${conclusion} ${ownGrant}`);
  assert.equal(span.excerpt.slice(span.start,span.end),span.quote);
  assert.equal(span.paragraphAnchor,'sec1-p1');
  result.primaryAuthorityPassage.quoteSource.chunkText=result.primaryAuthorityPassage.quoteSource.chunkText.replace(reason+' ',reason+'\n\n');
  assert.equal(constructionExtensionConsiderations([result],question).complete,false);
});
