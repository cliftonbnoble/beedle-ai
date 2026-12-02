import test from 'node:test';
import assert from 'node:assert/strict';
import {loadTs} from './helpers/load-ts.mjs';

const {anchorAssistantQuotes,quoteSourceParagraph}=loadTs('src/services/assistant-quote-anchors.ts');
const {assistantEvidence,assistantQuoteChoices,parseAssistantClaims,resolveAssistantQuoteSelections}=loadTs('src/services/assistant-evidence.ts');
const first='The parties appeared for a scheduled hearing.';
const quote='The board found the repair notice was delivered.';
const last='The record included a copy of the receipt.';
const source={
  paragraphAnchor:'s1-p4',
  paragraphAnchorEnd:'s1-p6',
  chunkText:first+'\n\n'+quote.replace('notice was','notice\nwas')+'\n\n'+last
};

test('the original reader paragraph is found for wrapped and cross-paragraph quotes',()=>{
  assert.equal(quoteSourceParagraph(source,first),'s1-p4');
  assert.equal(quoteSourceParagraph(source,quote),'s1-p5');
  assert.equal(quoteSourceParagraph(source,quote+' '+last),'s1-p5');
  assert.equal(quoteSourceParagraph(source,last),'s1-p6');
});

test('a valid existing or wrapped Assistant reply changes only the reader anchor',()=>{
  const rows=[{documentId:'a',title:'Fixture decision',citation:'T-1',score:1,
    primaryAuthorityPassage:{chunkId:'chunk-a',paragraphAnchor:source.paragraphAnchor,citationAnchor:'T-1#s1-p4',
      sectionLabel:'Findings',snippet:first+' '+quote+' '+last,quoteSource:source}}];
  const evidence=assistantEvidence(rows);
  const choices=assistantQuoteChoices(evidence);
  const selected=choices.find(option=>option.text===quote);
  assert.equal(selected.quoteId,'S1.2');
  const legacy=JSON.stringify({claims:[{text:quote,evidence:[{sourceId:'S1',quote}]}]});
  const wrapped=JSON.stringify({claims:[{text:quote,evidence:[{quoteId:selected.quoteId}]}]});
  for(const response of [legacy,resolveAssistantQuoteSelections(wrapped,choices)]){
    const checked=parseAssistantClaims(response,evidence,rows);
    const anchored=anchorAssistantQuotes(checked,rows);
    const before=checked[0].evidence[0];
    assert.deepEqual(anchored[0].evidence[0],{...before,paragraphAnchor:'s1-p5'});
    assert.equal(anchored[0].evidence[0].excerpt.slice(before.start,before.end),quote);
    assert.equal(checked[0].evidence[0].paragraphAnchor,'s1-p4');
  }
});

test('repeat occurrences, unsupported range formats and missing metadata retain the original anchor',()=>{
  const lookups=[
    [{...source,chunkText:quote+'\n\n'+last+'\n\n'+quote},quote],
    [{...source,paragraphAnchor:'p4'},quote],
    [{...source,paragraphAnchorEnd:'s2-p6'},quote],
    [{...source,paragraphAnchorEnd:'s1-p9'},quote],
    [{...source,paragraphAnchorEnd:null},quote],
    [{...source,chunkText:source.chunkText+'x'.repeat(32_000)},quote],
    [source,'No such original quote exists.']
  ];
  const span={documentId:'a',chunkId:'chunk-a',paragraphAnchor:'s1-p4',quote};
  const claims=[{evidence:[span]}];
  assert.deepEqual(anchorAssistantQuotes(claims,[]),claims);
  for(const [invalid,match] of lookups){
    assert.equal(quoteSourceParagraph(invalid,match),undefined);
    const decisions=[{documentId:'a',primaryAuthorityPassage:{chunkId:'chunk-a',quoteSource:invalid}}];
    assert.deepEqual(anchorAssistantQuotes([{evidence:[{...span,quote:match}]}],decisions)[0].evidence[0],{...span,quote:match});
  }
  assert.deepEqual(anchorAssistantQuotes(claims,[{documentId:'different',matchedPassage:{chunkId:'chunk-a',quoteSource:source}}]),claims);
});
