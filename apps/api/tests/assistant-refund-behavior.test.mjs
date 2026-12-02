import assert from 'node:assert/strict';
import test from 'node:test';
import { loadTs } from './helpers/load-ts.mjs';

const { asksFocusedRefundOrder, refundOrderPassages } = loadTs('src/services/assistant-refund.ts');

const citation='T959501';
const lead='If the landlord does not refund the tenant within fifteen days of mailing this decision, the tenant may offset it against future rent.';
const civil='If the tenant cannot collect this amount through rent offsets, the tenant may bring an action in civil court.';
const alternative='Alternatively, if the landlord does not refund the tenant within fifteen days, the tenant may bring an action in civil court.';
const stay='However, if the landlord files a timely appeal, the tenant may not offset any overpayments or bring an action in civil court pending final action on the appeal.';
const boilerplate='3. The parties may file an appeal within fifteen days.';

function chunk(p,chunkText,{sectionLabel='Order',documentId=citation,rank=p}={}) {
  return {documentId,sectionLabel,chunkId:documentId+'-'+p,paragraphAnchor:'order-p'+p,paragraphAnchorEnd:'order-p'+p,orderRank:rank,chunkText};
}

test('a focused refund preserves an offset-first rule and its appeal stay in adjacent source evidence', () => {
  const first=chunk(4,'2. The landlord is liable for the sum of $900.00 for the broken heater. '+lead);
  const pending='All other aspects of the decision, including the monthly rent reduction of $200.00, shall remain in effect pending any appeal.';
  const next=chunk(5,'[Ordinance Section 37.8(e)(7)] '+civil+' '+stay+' '+pending+' '+boilerplate);
  const selected=refundOrderPassages([next,first],citation);
  assert.deepEqual(selected.map(item=>[item.row.paragraphAnchor,item.snippet]),[
    ['order-p4',first.chunkText],['order-p5','[Ordinance Section 37.8(e)(7)] '+civil+' '+stay+' '+pending]
  ]);
  assert.equal(asksFocusedRefundOrder('What did it say about a refund?',[citation]),true);
  assert.equal(Boolean(asksFocusedRefundOrder('What did it say about a refund?',['a','b'])),false);
});

test('an express refund directive remains express, and an alternative remedy keeps its own condition', () => {
  const directive='2. Within fifteen days of mailing, the landlord shall refund all rent paid above $500.00.';
  const selected=refundOrderPassages([chunk(6,directive+' '+lead+' '+alternative+' '+stay+' '+boilerplate)],citation);
  assert.equal(selected[0].snippet,directive+' '+lead+' '+alternative+' '+stay);
  assert.equal(refundOrderPassages([chunk(6,directive+' '+lead+' '+civil+' '+stay+' [Ordinance Section 37.8(f)(1)]'),chunk(7,boilerplate)],citation)[0].snippet,
    directive+' '+lead+' '+civil+' '+stay);
});

test('unrelated appeals, missing adjacency, and clipped qualifying text cannot authorize enforcement', () => {
  const first=chunk(4,'2. '+lead+' '+alternative);
  assert.equal(refundOrderPassages([first,chunk(5,boilerplate)],citation)[0].snippet,first.chunkText);
  assert.deepEqual(refundOrderPassages([first,chunk(6,boilerplate)],citation),[]);
  assert.deepEqual(refundOrderPassages([first,chunk(6,stay)],citation),[]);
  assert.deepEqual(refundOrderPassages([first,chunk(5,stay,{documentId:'other'})],citation),[]);
  assert.deepEqual(refundOrderPassages([chunk(4,lead+' '+alternative+' However, if an appeal is filed')],citation),[]);
  assert.deepEqual(refundOrderPassages([chunk(4,lead+' '+alternative+' '+stay,{sectionLabel:'Findings of Fact'})],citation),[]);
});

test('only refund remedy intent triggers, and a numbered boundary is required even after a stay', () => {
  assert.equal(asksFocusedRefundOrder('What did the court say about civil court jurisdiction?',[citation]),false);
  assert.equal(asksFocusedRefundOrder('What was the refund in T959501?',[citation]),false);
  assert.equal(asksFocusedRefundOrder('May I bring an action in civil court to collect rent overpayments?',[citation]),true);

  const starting=chunk(4,'2. '+lead+' '+alternative+' '+stay);
  assert.deepEqual(refundOrderPassages([starting,chunk(6,boilerplate)],citation),[]);
  const directive=chunk(4,'2. The landlord shall refund $900.00 within fifteen days.');
  assert.deepEqual(refundOrderPassages([directive],citation),[]);
  assert.deepEqual(refundOrderPassages([directive,chunk(5,'3. '+stay)],citation),[]);
  assert.deepEqual(refundOrderPassages([chunk(4,directive.chunkText+' 3. '+stay)],citation),[]);
  assert.deepEqual(refundOrderPassages([directive,chunk(5,boilerplate)],citation).map(item=>item.snippet),[directive.chunkText]);

  const pending='However, the reduced rent shall remain in effect pending any appeal.';
  assert.deepEqual(refundOrderPassages([chunk(4,'2. '+lead),chunk(5,civil),chunk(6,stay),chunk(7,pending),chunk(8,boilerplate)],citation),[]);
});

test('only proven original document end can close a complete unnumbered refund directive', () => {
  const directive='Within fifteen days of the mailing of this Decision, the landlord shall refund any amounts paid in excess of $500.00.';
  const unnumbered=chunk(5,directive);
  assert.deepEqual(refundOrderPassages([unnumbered],citation),[]);
  assert.equal(refundOrderPassages([{...unnumbered,isLastOriginalChunk:1}],citation)[0].snippet,directive);
  assert.deepEqual(refundOrderPassages([{...unnumbered,chunkText:directive+' However, if the landlord appeals',isLastOriginalChunk:1}],citation),[]);
  assert.deepEqual(refundOrderPassages([chunk(4,'2. '+lead),{...chunk(6,stay),isLastOriginalChunk:1}],citation),[]);
});
