import assert from 'node:assert/strict';
import test from 'node:test';
import {loadTs} from './support/load-ts.mjs';
const {evidenceView}=loadTs('src/app/case-assistant/evidence-reply.tsx');
const quote='The $300 requested by the applicant was not granted.';
const span={documentId:'one',evidenceId:'S1',chunkId:'a',paragraphAnchor:'a-p1',quote,excerpt:quote,
 occurrenceVerified:true,start:0,end:quote.length};
const source={documentId:'one',referenceNumber:1,citation:'Alpha'};
const fixture=(claims)=>({citations:[source],content:claims.map(c=>c.text+' [S1]').join('\n\n'),claims});
const claim={text:quote,status:'source_excerpt',evidence:[span]};
test('exact excerpts stay verbatim and appear once, retaining adjacent limitations',()=>{
 const message=fixture([claim,claim]);
 message.content+='\n\nThe retrieved passages did not establish the granted side of this comparison.';
 const {cases,remainder,notes}=evidenceView(message);
 assert.equal(notes.length,0);assert.equal(cases[0].passages.size,1);
 assert.equal([...cases[0].passages.values()][0].span.quote,quote);
 assert.equal(remainder,'The retrieved passages did not establish the granted side of this comparison.');
});
test('two notes can cite one passage, distinct offsets and other decisions are never merged',()=>{
 const claims=['Denied.','The request was for $300.'].map(text=>({...claim,status:'unverified',text}));
 const second={...claim,evidence:[{...span,chunkId:'b'}]};
 const {cases,notes}=evidenceView(fixture([...claims,second]));
 assert.equal(notes.length,2);assert.equal(cases[0].passages.size,2);
 assert.deepEqual([...cases[0].passages.values()][0].notes,new Set([1,2]));
});
test('mismatched, missing and tampered quotations withhold the affected note',()=>{
 for(const changed of [{documentId:'other'},{occurrenceVerified:false},{start:3},{excerpt:'Changed'}]){
  const message=fixture([{text:'A note',status:'unverified',evidence:[{...span,...changed}]}]);
  const view=evidenceView(message);
  assert.equal(view.cases.length,0);assert.equal(view.notes.length,0);
  assert.equal(view.incomplete,true);assert.equal(view.remainder,'');
 }
});
test('server labels on a refund order and evidence limitations survive compact rendering',()=>{
 const message=fixture([claim]);
 message.content='Refund order · Alpha\n'+message.content+'\n\nOne focused decision is missing.';
 const {cases,remainder}=evidenceView(message);
 assert.deepEqual([...cases[0].passages.values()][0].labels,new Set(['Refund order · Alpha']));
 assert.equal(remainder,'One focused decision is missing.');
});
