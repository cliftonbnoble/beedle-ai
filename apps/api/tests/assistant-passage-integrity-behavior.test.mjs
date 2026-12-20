import test from 'node:test';
import assert from 'node:assert/strict';
import {loadTs} from './helpers/load-ts.mjs';
const {parseAssistantClaims}=loadTs('src/services/assistant-evidence.ts');
const decision={documentId:'fixture',title:'Test only',citation:'T990121'};
function check(text,source) {
  const evidence={id:'S1',documentId:'fixture',text:source,chunkId:'example',sectionLabel:'Findings',paragraphAnchor:'p1',citationAnchor:'p1'};
  return parseAssistantClaims(JSON.stringify({claims:[{text,evidence:[{sourceId:'S1',quote:source}]}]}),[evidence],[decision]);
}
const rise='The initial adjustment was $150.00 for replacement service. The approved recurring charge was $12.00 per month.';
const rule='If the owner complies, the reduction ends. The tenant may withhold the balance unless the order is stayed.';
const account='At the hearing, the tenant testified that she believed that the unit remained without heat after the inspection.';
for (const [title,source,altered,reason] of [
  ['amounts assigned across sentences',rise,rise.replace('$150.00','$12.00').replace('$12.00 per','$150.00 per'),'unmatched_number_or_provision'],
  ['one retained condition cannot replace a different exception',rule,rule.split(' unless')[0]+'.','qualifier_not_preserved'],
  ['a reported belief still needs its testimony attribution',account,'The tenant believed that the unit remained without heat after the inspection.','qualifier_not_preserved']
]) test(title,()=>{
  assert.equal(check(source,source).length,1);
  assert.throws(()=>check('In T990121, '+altered,source),error=>error.reason===reason);
});

test('retain exceptions on copied multi-sentence passages without penalizing independent support',()=>{
  const {losesPassageQualifier}=loadTs('src/services/assistant-claim-alignment.ts');
  const copy='If costs are documented the tenant may apply. The owner must refund the fee';
  for(const suffix of [' unless a stay is granted',', except for the filing fee',' subject to a credit',' only if ordered']){
    const passage='12. '+copy+suffix+'.';
    assert.equal(losesPassageQualifier('In T990121, '+copy+'.',[passage]),true);
    assert.equal(losesPassageQualifier(copy+'.',[passage,copy+'.']),false);
    assert.equal(losesPassageQualifier(copy+suffix+'.',[passage]),false);
  }
  assert.equal(losesPassageQualifier('The tenant reported that she believed that the unit remained without heat after the inspection.',[account]),false);
});
