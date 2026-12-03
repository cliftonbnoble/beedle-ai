import assert from 'node:assert/strict';
import test from 'node:test';
import { createPartitionFixture } from './helpers/corpus-partitions.mjs';
import { loadTs } from './helpers/load-ts.mjs';

const { assistantRefundSearchQuery, asksFocusedRefundOrder, asksUnlawfulIncreaseRefund, refundOrderPassages, unlawfulIncreaseRefundPassages } = loadTs('src/services/assistant-refund.ts');
const { default:worker } = loadTs('src/index.ts');
const { buildDocumentTextArtifactStatements } = loadTs('src/services/ingest.ts');
const { corpusPartitionIndex } = loadTs('src/services/corpus-partitions.ts');
const { resolveAssistantRetrieval } = loadTs('src/services/assistant-retrieval-plan.ts');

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

test('adverse, comparative, and multi-case questions skip the affirmative refund path',()=>{
  for(const question of [
    'Show me a case where the rent increase was lawful and the refund was denied.',
    'What did the decision show about the upheld rent increase and refund?',
    'Show me a case where the rent increase was void but the refund was not ordered.',
    'Show me two decisions where an unlawful rent increase led to a refund.',
    'Compare the refund in this decision with the refund from the first case.'
  ]) {
    assert.equal(asksUnlawfulIncreaseRefund(question,true),false,question);
    assert.equal(asksFocusedRefundOrder(question,[citation]),false,question);
  }
  assert.equal(asksFocusedRefundOrder('What if the landlord did not pay?',[citation]),false);
  assert.equal(asksFocusedRefundOrder('What if the landlord did not pay?',[citation],true),true);
  assert.equal(asksFocusedRefundOrder('What if the landlord did not pay the refund?',[citation]),true);
  const previous={scopeKey:'scope',subjectQuery:'unlawful rent increase and refund',activeDocumentIds:[citation],referenceDocumentIds:[citation]};
  const ask='What if the landlord did not pay?';
  assert.equal(resolveAssistantRetrieval(ask,{},'scope',previous,'What did the landlord have to refund?').resolution,'pronoun');
  assert.equal(resolveAssistantRetrieval(ask,{},'scope',previous,'When did the landlord have to repay the repair contractor?').resolution,'standalone');
});

test('only proven original document end can close a complete unnumbered refund directive', () => {
  const directive='Within fifteen days of the mailing of this Decision, the landlord shall refund any amounts paid in excess of $500.00.';
  const unnumbered=chunk(5,directive);
  assert.deepEqual(refundOrderPassages([unnumbered],citation),[]);
  assert.equal(refundOrderPassages([{...unnumbered,isLastOriginalChunk:1}],citation)[0].snippet,directive);
  assert.deepEqual(refundOrderPassages([{...unnumbered,chunkText:directive+' However, if the landlord appeals',isLastOriginalChunk:1}],citation),[]);
  assert.deepEqual(refundOrderPassages([chunk(4,'2. '+lead),{...chunk(6,stay),isLastOriginalChunk:1}],citation),[]);
});

const ruling='5. The monthly rent increase of $75.00 effective May 1, 2019 is null and void because no additional rent may be charged for additional occupants.';
const liability='2. The landlord respondents are liable to the tenant petitioners for the sum of $1,725.40 for rent overpayments for the period from May 1, 2019 to July 1, 2021.';
const collection='Because the tenants have vacated, if the landlords do not refund this amount within 10 calendar days of the date this Decision is mailed, the tenants may bring an action in civil court to collect the balance owed.';
const appeal='3. If the landlords file a timely appeal of this decision, the tenants may not bring an action in civil court to collect the balance owed pending final action on the appeal.';
const appealDeadline='4. The parties must file appeals no later than 30 calendar days from the mailing of this Decision.';

test('a plural liability award and numbered conditional collection stay do not absorb the appeal-filing deadline',()=>{
  const order=chunk(7,`${liability} ${collection}\n\n${appeal}\n\n${appealDeadline}`);
  const reason=chunk(3,`${ruling} [Ordinance Section 37.9(e)]`,{sectionLabel:'CONCLUSIONS OF LAW'});
  const overlap=chunk(4,`${reason.chunkText}\n\n6. The Board considered the calculation.`,{sectionLabel:reason.sectionLabel});
  assert.deepEqual(unlawfulIncreaseRefundPassages([order,reason,overlap],citation).map(row=>row.snippet),
    [ruling,`${liability} ${collection} ${appeal}`]);
  const otherPeriod=chunk(7,order.chunkText.replace('from May 1, 2019','from June 1, 2019'));
  assert.deepEqual(unlawfulIncreaseRefundPassages([otherPeriod,reason],citation),[]);
  const prior=chunk(3,`In the prior decision in case T959502, ${ruling.slice(3)}`,{sectionLabel:reason.sectionLabel});
  assert.deepEqual(unlawfulIncreaseRefundPassages([order,prior],citation),[]);
  assert.deepEqual(unlawfulIncreaseRefundPassages([order,{...reason,documentId:'unrelated'}].filter(row=>row.documentId===citation),citation),[]);
});

test('an explicit link cannot override a conflicting increase date, prior rent, or unit',()=>{
  const reason=chunk(3,'1. The rent increase from $450 to $525 for unit 2 effective May 1, 2019 was unlawful because additional rent cannot be charged for additional occupants.',
    {sectionLabel:'CONCLUSIONS OF LAW'});
  const directive='2. The landlord shall refund the rent paid in excess of $450.00 since May 1, 2019 for the unlawful rent increase for unit 2.';
  const order=text=>({...chunk(4,text),isLastOriginalChunk:1});
  assert.deepEqual(unlawfulIncreaseRefundPassages([reason,order(directive)],citation).map(item=>item.snippet),[reason.chunkText,directive]);
  for(const conflicting of [directive.replace('May 1','June 1'),directive.replace('$450.00','$475.00'),directive.replace('unit 2','unit 3')])
    assert.deepEqual(unlawfulIncreaseRefundPassages([reason,order(conflicting)],citation),[]);
  for(const [rulingUnit,sameUnit,otherUnit] of [['unit A','apt. #A','unit B'],['Apt. #A2','apartment A2','Apt. #B2'],['unit A-2','apt. #A-2','unit B-2']]) {
    const identifiedReason={...reason,chunkText:reason.chunkText.replace('unit 2',rulingUnit)};
    assert.equal(unlawfulIncreaseRefundPassages([identifiedReason,order(directive.replace('unit 2',sameUnit))],citation).length,2,`${rulingUnit} and ${sameUnit}`);
    assert.deepEqual(unlawfulIncreaseRefundPassages([identifiedReason,order(directive.replace('unit 2',otherUnit))],citation),[],`${rulingUnit} and ${otherUnit}`);
  }
  const mailing='2. The landlord shall refund rent overpayments for unit 2 within 10 days after the mailing of this decision on May 1, 2019.';
  assert.deepEqual(unlawfulIncreaseRefundPassages([reason,order(mailing)],citation),[]);
});

test('paraphrase normalization preserves the issue and only accepts a ruling grounded in that issue',()=>{
  const qualified='Show me a decision where a landlord improperly raised the rent for repairs and had to pay it back.';
  assert.equal(assistantRefundSearchQuery(qualified,qualified),qualified);
  const order=chunk(7,`${liability} ${collection}\n\n${appeal}\n\n${appealDeadline}`);
  const section={sectionLabel:'CONCLUSIONS OF LAW'};
  assert.deepEqual(unlawfulIncreaseRefundPassages([order,chunk(3,ruling,section)],citation,qualified),[]);
  const repairRuling=ruling.replace('no additional rent may be charged for additional occupants','the landlord did not complete the authorized repairs');
  assert.equal(unlawfulIncreaseRefundPassages([order,chunk(3,repairRuling,section)],citation,qualified)[0].snippet,repairRuling);
});

test('an exact repeated order paragraph proves the boundary after an inline authority and split next-item number',()=>{
  const order='2. The landlord shall refund to the tenant any rent paid in excess of $450.00 since May 1, 2019.';
  const offset='If the landlord does not refund this amount within fourteen days, the tenant may offset this amount against future rent.';
  const inlined=`${offset} [Ordinance Section 37.8(e)(7)] ${stay} [Ordinance Section 37.8(f)(1)] 3.`;
  const first={...chunk(4,`${order}\n\n${inlined}`),paragraphAnchorEnd:'order-p5'};
  const next={...chunk(5,`${inlined}\n\nThe parties must file appeals within 30 days.`),paragraphAnchorEnd:'order-p6'};
  assert.deepEqual(refundOrderPassages([first,next],citation).map(row=>row.snippet),[`${order} ${offset} [Ordinance Section 37.8(e)(7)] ${stay}`]);
  assert.deepEqual(refundOrderPassages([first,{...next,chunkText:next.chunkText.replace('fourteen','fifteen')}],citation),[]);
  assert.deepEqual(refundOrderPassages([first,{...next,chunkText:next.chunkText.replace('The parties must file appeals within 30 days.','However, the refund is stayed.')}],citation),[]);
});

test('the public Assistant quotes an unlawful charge and the same award in ordinary questions and follow-ups',async t=>{
  const fixture=await createPartitionFixture();
  t.after(()=>fixture.close());
  const add=async(id,title,sections)=>{
    const {DB,sqlite}=fixture.stores[await corpusPartitionIndex(id)];
    sqlite.prepare(`INSERT INTO documents(id,file_type,jurisdiction,title,citation,source_r2_key,source_link,created_at,updated_at,
      ingestion_state,ingestion_completed_at,expected_chunk_count,document_revision,published_revision,searchable_at)
      VALUES(?,'decision_docx','Test',?,?,'source','https://example.invalid','now','now','preparing','now',1,1,1,'now')`).run(id,title,id);
    const artifacts=buildDocumentTextArtifactStatements({DB},{documentId:id,citation:id,sections:sections.map(([canonicalKey,heading,paragraphs],order)=>({
      canonicalKey,heading,order,paragraphs:paragraphs.map((text,index)=>({anchor:`${canonicalKey}-p${index+1}`,order:index,text}))
    }))});
    await DB.batch(artifacts.statements);
    sqlite.prepare("UPDATE documents SET ingestion_state='ready',expected_chunk_count=? WHERE id=?").run(artifacts.chunkCount,id);
  };
  const caseId='T959503';
  await add(caseId,'Decision about rent overpayments',[
    ['findings','Findings of Fact',['The tenant alleged that the unlawful rent increase entitled the tenants to a refund of $5,400.00.']],
    ['conclusions','CONCLUSIONS OF LAW',[`${ruling} [Ordinance Section 37.9(e)]`]],
    ['order',`1. Petition ${caseId} is granted.`,[`${liability} ${collection}`,appeal,appealDeadline]]
  ]);
  await add('T959504','Unlawful Rent Increase Refund',[
    ['conclusions','CONCLUSIONS OF LAW',[`In the earlier decision in case ${caseId}, the rent increase was deemed unlawful and the landlord was ordered to refund $1,725.40.`]],
    ['order','ORDER',['The petition in this case is dismissed.']]
  ]);
  const manifest=JSON.parse(fixture.env.CORPUS_PARTITIONS_JSON);
  for(const partition of manifest.partitions){
    const {sqlite}=fixture.stores[partition.index];
    Object.assign(partition,sqlite.prepare('SELECT count(*) AS documents,count(published_revision) AS publishedDocuments FROM documents').get(),sqlite.prepare('SELECT revision FROM vector_lifecycle_epoch').get());
  }
  manifest.documents=manifest.partitions.reduce((n,p)=>n+p.documents,0);
  manifest.publishedDocuments=manifest.partitions.reduce((n,p)=>n+p.publishedDocuments,0);
  const origin='https://app.example';
  let modelCalls=0;
  const env={...fixture.env,CORPUS_PARTITIONS_JSON:JSON.stringify(manifest),APP_ENV:'production',DEPLOYMENT_READY:'true',
    CORS_ALLOWED_ORIGINS:origin,VECTOR_NAMESPACE:'beedle-docs',TELEMETRY_SUCCESS_SAMPLE_RATE:'0',
    LLM_RATE_LIMIT:{limit:async()=>({success:true})},SOURCE_BUCKET:{get(){assert.fail('Chat should use indexed source evidence');}},
    ASSISTANT_MODEL:{completePublicAssistant(){modelCalls++;throw Error('Unexpected model request');}}};
  const ask=async(messages,previousResearch)=>{
    const response=await worker.fetch(new Request('https://api.example/api/assistant/chat',{method:'POST',
      headers:{Origin:origin,'X-Beedle-Assistant':'1','content-type':'application/json'},body:JSON.stringify({messages,previousResearch})}),env,{});
    assert.equal(response.status,200);
    return response.json();
  };
  const user=content=>({role:'user',content});
  const verify=(response,expectRuling)=>{
    assert.equal(response.evidenceStatus,'retrieved_excerpts');
    assert.deepEqual(response.citations.map(({citation,referenceNumber})=>[citation,referenceNumber]),[[caseId,1]]);
    assert.deepEqual(response.claims.flatMap(claim=>claim.evidence.map(span=>[span.documentId,span.quote,span.occurrenceVerified])),
      [...(expectRuling?[[caseId,ruling,true]]:[]),[caseId,`${liability} ${collection} ${appeal}`,true]]);
    assert.match(response.answer,/Refund order/);
    assert.doesNotMatch(response.answer,/\$5,400|30 calendar days|offset/);
  };
  for(const question of [
    'Can you show me a case where a tenant was owed a refund because a rent increase was unlawful?',
    'Show me an actual decision where a landlord raised the rent improperly and had to pay it back. What made the increase invalid?',
    `What did ${caseId} decide about the rent increase and refund?`,
    `In ${caseId}, which rent increase did this decision invalidate, and which overpayments did it order refunded?`
  ])verify(await ask([user(question)]),true);
  const messages=[user('Can you show me a case where a tenant was owed a refund because a rent increase was unlawful?')];
  const first=await ask(messages);
  verify(await ask([...messages,{role:'assistant',content:first.answer},
    user('Why did the first decision say the increase was unlawful, and what did it order the landlord to repay?')],first.referenceContext),true);
  messages.push({role:'assistant',content:first.answer},user('Why was that increase unlawful, and what did the judge order the landlord to refund?'));
  const follow=await ask(messages,first.referenceContext);
  verify(follow,true);
  assert.equal(follow.retrievalContext.resolution,'pronoun');
  messages.push({role:'assistant',content:follow.answer},user('What if the landlord did not pay?'));
  const nonpayment=await ask(messages,follow.referenceContext);
  verify(nonpayment,false);
  assert.equal(nonpayment.retrievalContext.resolution,'pronoun');
  const offTopic=await ask([user('Show me a decision where a landlord improperly raised the rent for repairs and had to pay it back.')]);
  assert.equal(offTopic.evidenceStatus,'no_evidence');
  assert.deepEqual(offTopic.citations,[]);
  assert.equal(modelCalls,0);
  assert.equal(asksUnlawfulIncreaseRefund('Did the notation make the rent increase invalid?',true),false);
});
