const question='What kinds of repair problems have led to rent reductions?';
const quote='For the loss of heat, a monthly rent reduction of $80 is granted.';
const denial='The request for a reduction for the dripping faucet is denied.';
function citation(id:string,ref:number,title:string) {
 return {documentId:id,corpusTier:ref===2?'provisional':'trusted',referenceNumber:ref,citation:'Test 101',title,decisionDate:ref===1?'2024-02-29':'2023-02-29',authorName:null,sourceLink:'https://old.invalid/file'};
}
function claim(doc:string,seq:number,text:string,excerpt:string) {
 return {id:'C'+seq,text,status:text===excerpt?'source_excerpt':'unverified',flags:[],evidence:[
   {evidenceId:'S'+seq,documentId:doc,chunkId:'chunk'+seq,sectionLabel:'Order',citationAnchor:'P'+seq,paragraphAnchor:'order-p'+seq,
    quote:excerpt,excerpt,start:0,end:excerpt.length,offsetBasis:'normalized_retrieved_excerpt',occurrenceVerified:true}]};
}
const claims=[claim('alpha',1,'Loss of heat led to an $80 monthly reduction.',quote),claim('beta',2,denial,denial)];
const citations=[citation('alpha',1,'Heating service'),citation('beta',2,'Plumbing maintenance')];
const answer={answer:claims.map((row,i)=>row.text+' [S'+(i+1)+']').join('\n\n'),claims,citations,
 assessmentVersion:'claims-1',model:'fixture',scopeLabel:'All published decisions',evidenceStatus:'unverified_claims',
 retrievedCount:3,retrievedSources:[...citations,citation('gamma',3,'Also retrieved')],omittedClaims:[{reason:'possible_contradiction',count:1}],
 referenceContext:{version:'reference-context-1',scopeKey:'e'.repeat(64),subjectQuery:question,
   referenceDocumentIds:['alpha','beta','gamma'],activeDocumentIds:['alpha','beta']}};
const results=['Alpha','Beta'].map((name,i)=>({
 documentId:name,chunkId:name+'-chunk',title:'Fixture '+name,citation:'F-0'+i,authorName:null,decisionDate:null,
 fileType:'decision_docx',snippet:'Notice of repairs',sectionLabel:'Order',sourceFileRef:'source',sourceLink:'https://old.invalid/source',
 citationAnchor:'a',sectionHeading:'Order',paragraphAnchor:'p',score:10/(i+1),lexicalScore:1,vectorScore:0
}));
export {question,quote,denial,answer,results};
