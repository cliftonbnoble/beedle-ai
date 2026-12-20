import { assistantOwnExcerpt } from './assistant-provenance';
import { z } from "zod";
import { extractCitations } from "./legal-citations";
import { assistantCaseCitations } from "./assistant-retrieval-plan";
import type { AssistantChatResponse, SearchResponse } from "@beedle/shared";
import type { AssistantQuoteSource } from "./assistant-quote-anchors";
import { createClaimAligner, losesPassageQualifier, stripClaimLead } from "./assistant-claim-alignment";

type AssistantPassage = NonNullable<SearchResponse['results'][number]['matchedPassage']> & { quoteSource?: AssistantQuoteSource };
export type AssistantDecision = Pick<SearchResponse['results'][number],
 'documentId'|'title'|'citation'|'authorName'|'sourceLink'|'snippet'|'score'> & {
   decisionDate?: SearchResponse['results'][number]['decisionDate'];
   corpusTier?: SearchResponse['results'][number]['corpusTier'];
   primaryAuthorityPassage?: AssistantPassage;
   supportingFactPassage?: AssistantPassage;
   matchedPassage?: AssistantPassage;
   additionalPassages?: AssistantPassage[];
 };
export type AssistantEvidence = {id:string;documentId:string;chunkId:string;sectionLabel:string;citationAnchor:string;paragraphAnchor:string;text:string;kind:string};
const compact=(value:string)=>value.replace(/\s+/g,' ').trim();
const claimText=z.string().trim().min(1).max(1200);
const modelSchema=z.object({claims:z.array(z.object({text:claimText,
 evidence:z.array(z.object({sourceId:z.string().min(1).max(40),quote:z.string().trim().min(20).max(1200)}).strict()).min(1).max(3)}).strict()).max(8)}).strict();
const selectionSchema=z.object({claims:z.array(z.object({text:claimText,
 evidence:z.array(z.object({quoteId:z.string().min(1).max(40)}).strict()).min(1).max(3)}).strict()).max(8)}).strict();
const selectionEnvelope=z.object({claims:z.array(z.unknown()).max(8)}).strict();
export class AssistantEvidenceError extends Error {
 constructor(readonly reason:string,readonly omittedClaims?:AssistantChatResponse['omittedClaims']){super(reason);}
}

export type AssistantQuoteChoice = {quoteId:string; sourceId:string; text:string};

export function completeAssistantSentences(text:string) {
 const spans:Array<{start:number;end:number;text:string}>=[];
 const boundary=/[.!?]+["”’)]*(?=\s+(?:[A-Z0-9“"‘(])|$)/gu;
 const abbreviation=/(?:\b(?:mr|mrs|ms|dr|no|sec|ord|subd|art|ex|cf|cal|rev|subsec|jan|feb|mar|apr|jun|jul|aug|sep|oct|nov|dec)|\b(?:[a-z]\.)+[a-z])\.$/i;
 let start=0;
 for(const match of text.matchAll(boundary)) {
  const end=match.index+match[0].length;
  if(abbreviation.test(text.slice(Math.max(start,end-18),end)))continue;
  const local=text.slice(Math.max(start,end-28),end);
  if(/\b[A-Z]\.$/.test(local) && !/\b(?:schedule|table|exhibit|appendix|part|section|paragraph|unit|rule)\s+[A-Z]\.$/i.test(local)
      && !/^\s+(?:The|That|This|These|On|For|Under|It)\b/.test(text.slice(end)))continue;
  if(/^\d{1,3}\.$/.test(text.slice(start,end)))continue;
  spans.push({start,end,text:text.slice(start,end)});
  start=end+(text.slice(end).match(/^\s*/)?.[0].length??0);
 }
 return spans;
}

export function assistantPartyRequest(text:string) {
 return /\b(?:tenant|landlord|owner|appellant|petitioner|respondent|applicant)s?\b[^.!?]{0,65}\b(?:requested|requests?|ask(?:ed|s)?|sought|seeks?|petitioned|argu(?:ed|es)|alleg(?:ed|es)|contend(?:ed|s)|claim(?:ed|s))\b/i.test(text);
}

export function assistantGeneralProvision(text:string) {
 return /\b(?:rule|section|ordinance|statute|regulation)\b[^.!?]{0,45}\b(?:provides|requires|allows|authorizes|states|permits)\b/i.test(text);
}

export function isAssistantOrderSection(label:string) {
 return /^\s*(?:(?:decision and )?order\b|(?:\d+[.)]\s*)?petition\b.*\b(?:granted|denied)\b)/i.test(label);
}

export function assistantAdjudicatedOutcomes(text:string,order=false) {
 const outcomes=new Set<string>();
 const actor=/\b(?:the (?:board|appeal board|judge|hearing officer|administrative law judge|alj)|i|we)\s+(?:(?:hereby|has|have)\s+)?(?:grant(?:ed|s)?|den(?:ied|ies|y)|dismiss(?:ed|es)?|award(?:ed|s)?|approv(?:ed|es?)|authoriz(?:ed|es?)|reject(?:ed|s)?|reduc(?:ed|es?) the rent|affirm(?:ed|s)?|revers(?:ed|es))\b/gi;
 const passive=/\b(?:is|was|are|were)\s+(?:(?:hereby|partially|also|therefore|accordingly|thus|further)\s+)?(?:granted|denied|dismissed|awarded|approved|authorized|rejected|affirmed|reversed)\b/gi;
 const rentRelief=/\brent\s+(?:is|was|shall (?:continue to )?be|must be)\s+(?:hereby\s+)?reduced\b|\breduced (?:base )?rent\b[^.!?]{0,55}\b(?:is|shall be)\s+\$\d|\b(?:rent reduction|reduction (?:in|of) (?:base )?rent)\s+(?:is|was)\s+(?:hereby\s+)?(?:ordered|awarded|granted|warranted|appropriate)\b|\bconstitut(?:es?|ed)\b[^.!?]{0,120}\bwarranting (?:a\s+)?(?:rent reduction|reduction (?:in|of) (?:base )?rent)\b/i;
 const noRentRelief=/\bno\s+(?:ongoing |separate )?(?:rent reduction|reduction (?:in|of) (?:base )?rent)\b/i;
 const paymentOrder=/\b(?:tenant|landlord|owner)(?:[ -](?:petitioner|respondent))?\s+(?:shall\s+(?:pay|refund|reimburse)\b|is\s+liable\b[^.!?]{0,85}\$\d)/i;
 const normalized=compact(text);
 for(const sentence of completeAssistantSentences(/[.!?]["”’)]*$/.test(normalized) ? normalized : `${normalized}.`)) {
  if(assistantGeneralProvision(sentence.text) || /^(?:if|unless|whenever|in the event)\b/i.test(stripClaimLead(sentence.text)))continue;
  if(order && /^(?:\d+[.)]\s*)?the (?:tenant|owner|landlord) may (?:increase|collect|charge|impose|apply|offset)\b/i.test(sentence.text))outcomes.add('aut');
  if(/\b(?:notice|petition|order|service|rent increase)\b[^!?]{0,80}\b(?:is|was)\s+(?:found\s+)?(?:invalid|void|not (?:lawful|valid)|unlawful)\b/i.test(sentence.text)
      && !/^(?:an?|any)\s+(?:notice|petition|order|service)\b[^.!?]*\b(?:if|when|unless)\b/i.test(sentence.text))outcomes.add('inv');
  if(/\b(?:tenant|landlord|petitioner|respondent)\s+(?:cannot|could not|may not)\s+rescind\s+(?:this|the)\b/i.test(sentence.text)
      && !assistantPartyRequest(sentence.text))outcomes.add('inv');
  if(paymentOrder.test(sentence.text) && !assistantPartyRequest(sentence.text))outcomes.add('pay');
  if(noRentRelief.test(sentence.text))outcomes.add('den');
  else if(rentRelief.test(sentence.text)
      && !/\b(?:may|might|can|could|would|does not|did not|some circumstances)\b|\b(?:tenant|petitioner)\b[^.!?]{0,50}\bfailed to (?:prove|show|establish|meet)\b/i.test(sentence.text))outcomes.add('red');
  for(const match of [...sentence.text.matchAll(actor),...sentence.text.matchAll(passive)]) {
   const before=sentence.text.slice(0,match.index);
   if(noRentRelief.test(before))continue;
   if(assistantPartyRequest(before) && !/(?:\bbut|\bhowever|,\s*and)\s*,?\s*$/i.test(before))continue;
   const verb=match[0].toLowerCase().replace(/ the rent$/,'').split(/\s+/).at(-1)!;
   outcomes.add(verb.slice(0,3));
  }
 }
 return outcomes;
}

/**
 * True when an excerpt begins inside a sentence: after an ellipsis, at a comma or closing bracket, or at a lowercase
 * word that is not a list marker ("i)", "a."). Its first "sentence" is then the tail of one, not a sentence.
 */
export function startsMidSentence(text:string) {
 const value=text.trimStart();
 return /^(?:…|\.{3})/u.test(value) || /^[,;:)\]]/.test(value) || (/^[a-z]/.test(value) && !/^[a-z]{1,4}[.)]\s/.test(value));
}

export function assistantQuoteChoices(evidence:AssistantEvidence[]):AssistantQuoteChoice[] {
 return evidence.flatMap(source=>{
  // Keep decimals and section numbers inside their sentence. Attach short
  // fragments to a neighbor so each source word only travels to the model once.
  // A quotation is offered as a complete sentence, so the tail of one at the start of the excerpt is left out.
  const sentences=completeAssistantSentences(source.text).filter(sentence=>sentence.start>0 || !startsMidSentence(source.text));
  const spans:string[]=[];
  let pending='';
  for(const sentence of sentences){
   pending=pending ? pending+' '+sentence.text : sentence.text;
   if(pending.length>=20){spans.push(pending);pending='';}
  }
  if(pending && spans.length && /[.!?]["”’)]*$/u.test(pending))spans[spans.length-1]+=' '+pending;
  const quotes=[...new Set(spans)].filter(text=>text.length<=1200);
  return quotes.map((text,index)=>({quoteId:`${source.id}.${index+1}`,sourceId:source.id,text}));
 });
}

export function resolveAssistantQuoteSelections(content:string,choices:AssistantQuoteChoice[]) {
 let selection:z.infer<typeof selectionSchema>;
 try {selection=selectionSchema.parse(JSON.parse(content));}catch{throw new AssistantEvidenceError('invalid_claim_structure');}
 const known=new Map(choices.map(choice=>[choice.quoteId,choice]));
 return JSON.stringify({claims:selection.claims.map(claim=>({text:claim.text,evidence:claim.evidence.map(({quoteId})=>{
  const choice=known.get(quoteId);
  if(!choice)throw new AssistantEvidenceError('unknown_evidence_id');
  return {sourceId:choice.sourceId,quote:choice.text};
 })}))});
}

export function validateAssistantQuoteClaims(content:string,choices:AssistantQuoteChoice[],evidence:AssistantEvidence[],decisions:AssistantDecision[]) {
 let selection:z.infer<typeof selectionEnvelope>;
 try {selection=selectionEnvelope.parse(JSON.parse(content));}catch{throw new AssistantEvidenceError('invalid_claim_structure');}

 const claims:AssistantChatResponse['claims']=[];
 let rejection:AssistantEvidenceError|undefined;
 const omitted:string[]=[];
 for(const candidate of selection.claims) {
  try {
   const resolved=resolveAssistantQuoteSelections(JSON.stringify({claims:[candidate]}),choices);
   const [claim]=parseAssistantClaims(resolved,evidence,decisions);
   if(claim)claims.push({...claim,id:`C${claims.length+1}`});
  } catch(error) {
   if(!(error instanceof AssistantEvidenceError))throw error;
   rejection ??= error;
   omitted.push(error.reason);
  }
 }
 if(rejection && !claims.length)throw new AssistantEvidenceError(rejection.reason,assistantOmittedClaims(omitted));
 return {claims,partial:Boolean(rejection),omittedClaims:assistantOmittedClaims(omitted)};
}

/** How many generated claims each evidence check left out, in the order the checks first failed. */
export function assistantOmittedClaims(reasons:string[]) {
 const counts=new Map<string,number>();
 for(const reason of reasons)counts.set(reason,(counts.get(reason)??0)+1);
 return [...counts].map(([reason,count])=>({reason,count}));
}

export function assistantEvidence(decisions:AssistantDecision[], onePerChunk=true):AssistantEvidence[] {
 const evidence:AssistantEvidence[]=[];const seen=new Set<string>();
 for(const decision of decisions) {
  for(const [kind,passage] of [['authority_candidate',decision.primaryAuthorityPassage],['fact_candidate',decision.supportingFactPassage],['retrieved_match',decision.matchedPassage],...(decision.additionalPassages||[]).map(passage=>['additional_match',passage] as const)] as const) {
   if(!passage?.snippet)continue;
   if(!assistantOwnExcerpt(passage.quoteSource?.chunkText ?? passage.snippet,decision.citation,isAssistantOrderSection(passage.sectionLabel))(passage.snippet))continue;
   const text=compact(passage.snippet);
   const key=JSON.stringify([decision.documentId,passage.chunkId,onePerChunk ? null : text]);if(seen.has(key))continue;seen.add(key);
   evidence.push({id:`S${evidence.length+1}`,documentId:decision.documentId,chunkId:passage.chunkId,
    sectionLabel:passage.sectionLabel,citationAnchor:passage.citationAnchor,paragraphAnchor:passage.paragraphAnchor,
    text,kind});
  }
 }
 return evidence;
}
const stopWords=new Set(['the','and','for','that','this','with','from','was','were','are','has','had','have','which','their','there','these','those']);
const words=(text:string)=>new Set((text.toLowerCase().match(/[a-z]{3,}/g)||[]).filter(word=>!stopWords.has(word)));
const negative=(text:string)=>/\b(not|never|without|cannot|denied|deny|failed|fails)\b|\bno\b(?!\.?\s*(?:\d|#|[a-z]{1,3}\d{3,}))(?!\s+(?:later|sooner|earlier)\s+than\b)|n['’]t\b/i.test(text);
const polarityStopWords=new Set(['not','never','without','cannot','denied','deny','failed','fails','no','did','does','was','were','is','are','has','had','have']);
const polarityTopicWords=(text:string)=>new Set([...words(text)].filter(word=>!polarityStopWords.has(word)));
const clauseVerbOrNeg=/\b(?:is|was|are|were|be|been|did|does|do|has|had|have|can|could|may|might|must|shall|should|will|would|not|never|no|denied|deny|failed|fails|dismissed|rejected|granted|awarded|ordered|required|refund|refunded|reimburse|paid|pay|attend|attended|appeared|found|proved|established|violated|reduced|increased|authorized|approved)\b|n['’]t\b/i;
const finiteClauseVerb=/\b(?:is|was|are|were|did|does|has|had|can|could|may|might|must|shall|should|will|would|denied|failed|dismissed|rejected|granted|awarded|ordered|required|sought|requested|refunded|reimbursed|paid|attended|appeared|found|proved|established|violated|reduced|increased|authorized|approved|owed)\b|n['’]t\b/i;
const nonSubjectClauseStart=/^(?:to|not|never|also|then|thereby|refund|repair|pay|reimburse|credit|provide|maintain|restore|reduce|increase|grant|deny|dismiss)\b/i;
// "did not prove that A and B": the negation still governs B, so the two conjuncts stay one clause.
const negatedComplement=/(?:\b(?:not|never|cannot|fail(?:ed|s)?\s+to|unable\s+to|no\s+evidence|insufficient\s+evidence)\b|n['’]t\b)[^,;]*\b(?:that|whether)\b[^,;]*$/i;
// "did not credit X and found Y", "is not liable and was awarded costs": a new finite verb starts a predicate with its own polarity.
const freshAuxiliary=/^(?:(?:also|then|therefore)\s+)?(?:is|was|are|were|has|have|had|did|does|shall|will|must|may|can|could|would|should)\b/i;
const doSupportNegation=/\b(?:did|does|do)\s+not\b|\b(?:did|does|do)n['’]t\b/i;
const freshPastVerb=/^(?:(?:also|then|therefore)\s+)?(?:found|held|concluded|determined|ordered|awarded|granted|denied|dismissed|ruled|reduced|increased|paid|refunded|rejected|approved|authorized)\b/i;
type CurrencyMention={raw:string;cents:number;start:number;end:number};
const currencyScaleFactors:Record<string,number>={
 hundred:100,thousand:1_000,k:1_000,million:1_000_000,m:1_000_000,mn:1_000_000,
 billion:1_000_000_000,b:1_000_000_000,bn:1_000_000_000,trillion:1_000_000_000_000,t:1_000_000_000_000
};
const currencyPattern=
 /(?:\b(?:USD|US\$)\s*|\$\s*)(?:(\d+(?:,\d{3})*(?:\.\d{1,6})?)|(\.\d{1,6}))(?:\s+(hundred|thousand|million|billion|trillion)\b|(k|m|mn|b|bn|t)\b)?(?!(?:\.\d|\d))|\b(\d+(?:,\d{3})*(?:\.\d{1,6})?)(?:\s+(hundred|thousand|million|billion|trillion)\b|(k|m|mn|b|bn|t)\b)?\s*(USD|dollars?|cents?)\b/gi;
const spelledSmallWords:Record<string,number>={
 zero:0,a:1,an:1,one:1,two:2,three:3,four:4,five:5,six:6,seven:7,eight:8,nine:9,
 ten:10,eleven:11,twelve:12,thirteen:13,fourteen:14,fifteen:15,sixteen:16,seventeen:17,eighteen:18,nineteen:19,
 twenty:20,thirty:30,forty:40,fifty:50,sixty:60,seventy:70,eighty:80,ninety:90
};
const spelledScaleWords:Record<string,number>={
 hundred:100,thousand:1_000,million:1_000_000,billion:1_000_000_000,trillion:1_000_000_000_000
};
const spelledNumberWord='(?:a|an|zero|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen|twenty|thirty|forty|fifty|sixty|seventy|eighty|ninety|hundred|thousand|million|billion|trillion|half|quarter|several|multiple)';
const spelledCurrencyPattern=new RegExp(
 `\\b(${spelledNumberWord}(?:[\\s-]+(?:and[\\s-]+)?${spelledNumberWord})*)[\\s-]+(?:US\\s+)?(dollars?|cents?|bucks?)\\b`,
 'gi'
);
function parseSpelledCurrencyToCents(phrase:string,unit:string):number|null {
 const tokens=phrase.toLowerCase().replace(/-/g,' ').split(/\s+/).filter(w=>w && w!=='and');
 if(!tokens.length)return null;
 // Reject lone article ("a dollar") only if it is purely "a"/"an" with no scale/number unless exact;
 // actually "a dollar" = 100 cents, "a million dollar" = 100_000_000 cents!
 let total=0;
 let current=0;
 for(const tok of tokens) {
  if(tok in spelledSmallWords) {
   current+=spelledSmallWords[tok]!;
  } else if(tok==='hundred') {
   current=(current||1)*100;
  } else if(tok in spelledScaleWords) {
   total+=(current||1)*spelledScaleWords[tok]!;
   current=0;
  } else {
   return null;
  }
 }
 const value=total+current;
 if(!Number.isSafeInteger(value)||value<0)return null;
 const cents=/^cents?$/i.test(unit) ? value : value*100;
 return Number.isSafeInteger(cents)?cents:null;
}
function parseCurrencyToCents(rawNumber:string,scale?:string,unit?:string):number|null {
 const clean=rawNumber.replace(/,/g,'');
 const factor=scale ? currencyScaleFactors[scale.toLowerCase()] : 1;
 if(!factor)return null;
 if(unit && /^cents?$/i.test(unit)) {
  if(scale || !/^\d+$/.test(clean))return null;
  const cents=Number(clean);
  return Number.isSafeInteger(cents)?cents:null;
 }
 const match=/^(\d*)(?:\.(\d{1,6}))?$/.exec(clean);
 if(!match || (!match[1] && !match[2]))return null;
 const frac=match[2]??'';
 if(!scale && frac.length>2)return null;
 const whole=match[1]?Number(match[1]):0;
 const scaled=Math.round((whole+Number(`0.${frac||'0'}`))*factor*100);
 return Number.isSafeInteger(scaled)?scaled:null;
}
function extractCurrencyMentions(text:string):{mentions:CurrencyMention[];unparsed:string[]} {
 const mentions:CurrencyMention[]=[];
 const unparsed:string[]=[];
 for(const match of text.matchAll(currencyPattern)) {
  const rawNum=match[1]??match[2]??match[5];
  const scale=match[3]??match[4]??match[6]??match[7];
  const unit=match[8];
  if(!rawNum)continue;
  const cents=parseCurrencyToCents(rawNum,scale,unit);
  if(cents===null){unparsed.push(match[0]);continue;}
  const start=match.index??0;
  mentions.push({raw:match[0],cents,start,end:start+match[0].length});
 }
 for(const match of text.matchAll(spelledCurrencyPattern)) {
  const start=match.index??0;
  const end=start+match[0].length;
  if(mentions.some(m=>start<m.end && end>m.start))continue;
  const cents=parseSpelledCurrencyToCents(match[1]!,match[2]!);
  if(cents===null){unparsed.push(match[0]);continue;}
  mentions.push({raw:match[0],cents,start,end});
 }
 mentions.sort((a,b)=>a.start-b.start);
 return {mentions,unparsed};
}
const splitPolarityClauses=(text:string)=>{
 const sents=completeAssistantSentences(/[.!?]["”’)]*$/.test(text)?text:`${text}.`).map(span=>span.text);
 const out:string[]=[];
 for(const sent of (sents.length?sents:[text])) {
  for(const semi of sent.split(/;\s+/).map(part=>part.trim()).filter(Boolean)) {
   const contrastParts:string[]=[];
   let cursor=0;
   for(const match of semi.matchAll(/\s*,?\s+\b(?:but|however|while|whereas|although|because)\b\s+|\s*,\s+so\s+(?!long\b|that\b)/gi)) {
    const idx=match.index??0;
    const left=semi.slice(cursor,idx).trim();
    const right=semi.slice(idx+match[0].length).trim();
    if(left && right && !/\bnot\s+only\b[^,;]{0,40}$/i.test(left) && polarityTopicWords(left).size>=2 && clauseVerbOrNeg.test(right)) {
     contrastParts.push(left);
     cursor=idx+match[0].length;
    }
   }
   contrastParts.push(semi.slice(cursor).trim());
   for(const part of contrastParts.filter(Boolean)) {
    let andCursor=0;
    const andParts:string[]=[];
    for(const match of part.matchAll(/\s*,?\s+\band\b\s+/gi)) {
     const idx=match.index??0;
     const left=part.slice(andCursor,idx).trim();
     const right=part.slice(idx+match[0].length).trim();
     // Split at "and" when the right side carries an explicit subject phrase before its
     // first finite verb (covering pronouns, roles, "counsel", and proper witness names)
     // while keeping coordinated VPs ("not required to repair ... and refund ...") intact.
     const firstFinite=finiteClauseVerb.exec(right);
     const subjectPrefix=firstFinite ? right.slice(0,firstFinite.index).trim() : '';
     const ownSubject=Boolean(firstFinite && firstFinite.index>0 && /[a-z]/i.test(subjectPrefix) && !nonSubjectClauseStart.test(subjectPrefix));
     const ownPredicate=freshAuxiliary.test(right) || (doSupportNegation.test(left) && freshPastVerb.test(right));
     const sharedNegation=!match[0].includes(',') && negatedComplement.test(left);
     if(left && right && polarityTopicWords(left).size>=2 && finiteClauseVerb.test(left) && !sharedNegation && (ownSubject || ownPredicate)) {
      andParts.push(left);
      andCursor=idx+match[0].length;
     }
    }
    andParts.push(part.slice(andCursor).trim());
    out.push(...andParts.filter(Boolean));
   }
  }
 }
 return out.length?out:[text];
};
const polarityTopicTokens=(text:string)=>{
 const tokens=polarityTopicWords(text);
 for(const mention of extractCurrencyMentions(text).mentions)tokens.add(`cur:${mention.cents}`);
 for(const num of text.match(/\b\d+(?:,\d{3})*(?:\.\d+)*(?:\([a-z0-9]+\))*/gi)||[]) {
  tokens.add(`num:${num.toLowerCase().replace(/,/g,'')}`);
 }
 return tokens;
};
const normalizeClauseText=(text:string)=>compact(text).toLowerCase().replace(/[.!?]+$/,'');
const amountRoleStopWords=new Set([...stopWords,'monthly','per','month','months','year','years','total','amount','sum','dollars','dollar','cents','cent','usd']);
const partyNounPattern=/\b(master\s+tenant|subtenant|tenant|landlord|owner|petitioner|respondent|appellant|applicant)\b/gi;
const namedTransferRole=/petitioner|respondent|appellant/;
const transferRole='(master\\s+tenant|subtenant|tenant|landlord|owner|petitioner|respondent|appellant)s?';
const transferPattern=(source:string)=>new RegExp(source.replaceAll('ROLE',transferRole).replaceAll('NOPARTY','(?:(?!\\b(?:tenant|landlord|owner|petitioner|respondent|appellant)s?\\b)[^.;,])'),'i');
// Each entry is [pattern, true when the first party named is the one who receives].
const transferPatterns:Array<[RegExp,boolean]>=[
 [transferPattern('\\bROLE\\b[^.;,]{0,30}\\b(?:(?:is|was|are|were)\\s+)?(?:awarded|owed|due|refunded|reimbursed|paid|credited)\\b[^.;,]{0,35}\\b(?:from|by)\\s+(?:the\\s+)?ROLE\\b'),true],
 [transferPattern('\\bROLE\\b[^.;,]{0,40}\\b(?:(?:is|are|was|were)\\s+entitled\\s+to|(?:shall|will|should|must)\\s+receive|received|receives)\\b[^.;,]{0,60}\\b(?:from|by)\\s+(?:the\\s+)?ROLE\\b'),true],
 [transferPattern('\\b(?:refund|payment|reimbursement|credit)\\b[^.;,]{0,25}\\bto\\s+(?:the\\s+)?ROLE\\b[^.;,]{0,25}\\b(?:from|by)\\s+(?:the\\s+)?ROLE\\b'),true],
 [transferPattern('\\b(?:refund|payment|reimbursement|credit)\\b[^.;,]{0,25}\\b(?:from|by)\\s+(?:the\\s+)?ROLE\\b[^.;,]{0,25}\\bto\\s+(?:the\\s+)?ROLE\\b'),false],
 [transferPattern('\\bROLE\\bNOPARTY{0,40}?\\bliable\\s+to\\s+(?:the\\s+)?ROLE\\b'),false],
 [transferPattern('\\bROLE\\b[^.;,]{0,40}\\b(?:(?:shall|must|is\\s+required\\s+to|was\\s+required\\s+to|ordered\\s+to|to)\\s+)?(?:pay|paid|refund|refunded|reimburse|reimbursed|credit|credited|owe|owes|owed|return|returned)\\b[^.;,]{0,35}\\b(?:to\\s+)?(?:the\\s+)?ROLE\\b'),false]
];
// "Owner" and "landlord" name the same party in these decisions.
const transferRoleName=(role:string)=>{const name=role.toLowerCase().replace(/\s+/g,' ');return name==='owner'?'landlord':name;};
function extractExplicitTransferDirection(segment:string):string|null {
 // An amount's own comma and decimal point must not end the window between the verb and the parties.
 const text=segment.replace(/(?:USD\s*|US\$\s*|\$\s*)\d[\d,]*(?:\.\d+)?/gi,'$N');
 for(const [pattern,firstReceives] of transferPatterns) {
  const match=pattern.exec(text);
  if(!match?.[1] || !match[2])continue;
  const first=transferRoleName(match[1]),second=transferRoleName(match[2]);
  if(first!==second)return firstReceives ? `${second}->${first}` : `${first}->${second}`;
 }
 return null;
}
function extractPartyDirection(segment:string):string|null {
 const explicit=extractExplicitTransferDirection(segment);
 if(explicit)return explicit;
 const seen:string[]=[];
 for(const match of segment.matchAll(partyNounPattern)) {
  const role=match[1]!.toLowerCase().replace(/\s+/g,'_');
  if(seen.at(-1)!==role)seen.push(role);
 }
 if(seen.length>=2 && seen[0]!==seen[1])return `${seen[0]}>${seen[1]}`;
 return null;
}
const amountContextTokens=(segment:string)=>{
 const tokens=new Set((segment.toLowerCase().match(/[a-z]{3,}/g)||[]).filter(word=>!amountRoleStopWords.has(word)));
 const dir=extractPartyDirection(segment);
 if(dir)tokens.add(`party:${dir}`);
 return tokens;
};
const amountPrepBefore=(text:string,start:number)=>
 /\b(from|to|by|of|for|at)\s+(?:the\s+|a\s+|an\s+)?$/i.exec(text.slice(Math.max(0,start-20),start))?.[1]?.toLowerCase()??null;
function currencyMentionContexts(text:string,mentions:CurrencyMention[]) {
 const sepRe=/[;,]|(?:\s+\b(?:and|or|but|while|whereas)\b\s+)/gi;
 const sentenceSpans=completeAssistantSentences(/[.!?]["”’)]*$/.test(text)?text:`${text}.`);
 return mentions.map((mention,index)=>{
  const sent=sentenceSpans.find(span=>mention.start>=span.start && mention.start<=span.end) ?? {start:0,end:text.length};
  let left=sent.start;
  let right=sent.end;
  const prev=mentions[index-1];
  if(prev && prev.end>=sent.start) {
   const between=text.slice(prev.end,mention.start);
   let lastSepEnd=-1;
   for(const m of between.matchAll(sepRe))lastSepEnd=(m.index??0)+m[0].length;
   if(lastSepEnd>=0)left=prev.end+lastSepEnd;
  }
  const next=mentions[index+1];
  if(next && next.start<=sent.end) {
   const between=text.slice(mention.end,next.start);
   const firstSep=sepRe.exec(between);
   sepRe.lastIndex=0;
   if(firstSep && firstSep.index!==undefined)right=mention.end+firstSep.index;
  }
  let segment=text.slice(left,right);
  // If a coordinated tail has no finite verb of its own (e.g. "The Board ordered a $100
  // tenant refund and a $500 owner credit" or "...ordered the owner to pay the tenant $100
  // and the tenant to pay the owner $500"), inherit ONLY the governing subject+verb
  // ("The Board ordered") without copying the first payment's payer/payee over the second.
  if(left>sent.start && !finiteClauseVerb.test(segment)) {
   const firstInSent=mentions.find(m=>m.start>=sent.start && m.start<=sent.end);
   const beforeFirst=firstInSent ? text.slice(sent.start,firstInSent.start).trim() : '';
   const govMatch=/^([^.;,]{0,60}?\b(?:ordered|awarded|granted|directed|required|found|held|ruled))\b/i.exec(beforeFirst);
   const lead=govMatch
    ? govMatch[1]!.trim()
    : (!extractPartyDirection(beforeFirst) && finiteClauseVerb.test(beforeFirst) ? beforeFirst : '');
   if(lead)segment=`${lead} ${segment}`;
  }
  const prep=amountPrepBefore(text,mention.start);
  const tokens=amountContextTokens(segment);
  if(prep && (prep==='from' || prep==='to'))tokens.add(`prep:${prep}`);
  const partyDir=extractPartyDirection(segment);
  return {cents:mention.cents,tokens,prep,partyDir};
 });
}
const provisionCue=/\b(?:section|sec\.?|rule|rules|ordinance|ord\.?|subdivision|subd\.?|part|chapter|ch\.?|article|art\.?|code)\s*$|§\s*$/i;
const decisionGeneralizations = [
 /\b(?:all|every|most|many|few|(?<!\bin\s)no)\s+(?:(?:of\s+)?the\s+)?(?:published\s+|similar\s+)?(?:cases?|decisions?|rulings?|petitions?)\b/i,
 /(?:%|\bper\s?cent|\bpercentage|\bmajority|\bminority)\s+of\s+(?:the\s+)?(?:cases|decisions|rulings|petitions)\b/i,
 /\b(?:the\s+board|the\s+tribunal|the\s+alj)\s+(?:(?:has|had)\s+)?(?:always|usually|typically|generally|routinely|never)\b/i
];

// An order is stronger than a request or a finding that relief would be
// appropriate. Check the governing clause so "heat was not restored" later in
// the sentence cannot suppress the test for an affirmative order.
function ordersRentReduction(text:string) {
 const sentence=stripClaimLead(compact(text));
 const active=/\b(?:board|judge|hearing officer|alj|court|i|we)\s+(?:(?:has|have|hereby|therefore|also)\s+){0,2}order(?:s|ed)?\s+(?:(?:an?|the|monthly|ongoing|temporary|base|\$[\d.,]+)\s+){0,5}(?:rent reduction|reduction (?:in|of) (?:base )?rent)\b/i;
 const passive=/\b(?:rent reduction|reduction (?:in|of) (?:base )?rent)\s+(?:is|was)\s+(?:hereby\s+)?ordered\b/i;
 const order=active.exec(sentence) ?? passive.exec(sentence);
 if(!order)return false;
 const lead=sentence.slice(0,order.index);
 return !assistantPartyRequest(lead) && !assistantGeneralProvision(lead) &&
   !/\b(?:if|unless|whether|might|would|could|alleged|asserted|testified|believed|reported|claimed|denied|refused|not|never|no)\b/i.test(lead);
}

export function parseAssistantClaims(content:string,evidence:AssistantEvidence[],decisions:AssistantDecision[]):AssistantChatResponse['claims'] {
 let parsed:z.infer<typeof modelSchema>;
 try {parsed=modelSchema.parse(JSON.parse(content));}catch{throw new AssistantEvidenceError('invalid_claim_structure');}
 const known=new Map(evidence.map(source=>[source.id,source]));
 return parsed.claims.map((claim,index)=>{
  const spans=claim.evidence.map(item=>{
   const source=known.get(item.sourceId);if(!source)throw new AssistantEvidenceError('unknown_evidence_id');
   const quote=compact(item.quote);const start=source.text.indexOf(quote);
   if(start<0)throw new AssistantEvidenceError('quote_not_in_evidence');
   return {evidenceId:source.id,documentId:source.documentId,chunkId:source.chunkId,sectionLabel:source.sectionLabel,
    citationAnchor:source.citationAnchor,paragraphAnchor:source.paragraphAnchor,quote,excerpt:source.text,start,end:start+quote.length,
    offsetBasis:'normalized_retrieved_excerpt' as const,occurrenceVerified:true as const};
  }).filter((span,index,all)=>all.findIndex(other=>other.evidenceId===span.evidenceId && other.start===span.start && other.end===span.end)===index);
  if(decisionGeneralizations.some(pattern=>pattern.test(claim.text)))throw new AssistantEvidenceError('claim_not_related_to_quotes');
  const attributed = /^(?:in|case|decision|ruling)\s+(?:case |decision |ruling )?(?:no\.?\s+)?([^\s,;:]+)/i.exec(claim.text);
  const direct = /^([^\s,;:]+)\s*:/.exec(claim.text)?.[1]?.toUpperCase();
  const namedDecision = assistantCaseCitations(attributed?.[1] ?? '')[0]
   ?? (direct && assistantCaseCitations(direct).includes(direct) ? direct : undefined);
  if(namedDecision && !decisions.some(decision => spans.some(span => span.documentId === decision.documentId)
      && assistantCaseCitations(decision.citation).includes(namedDecision)))throw new AssistantEvidenceError('claim_not_related_to_quotes');
  const quotes=spans.map(span=>span.quote).join(' ');
  for(const match of claim.text.matchAll(/\[([^\]]+)\]/g)) {
   if(quotes.includes(match[0]))continue; // An original footnote is excerpt text, not a new source ID.
   if(match[1]!.split(',').some(id=>!spans.some(span=>span.evidenceId===id.trim())))throw new AssistantEvidenceError('unknown_evidence_id');
  }
  const claimWords=words(claim.text),sourceWords=words(quotes);
  const common=[...claimWords].filter(word=>sourceWords.has(word));
  if(common.length<Math.min(3,claimWords.size)||common.length/Math.max(claimWords.size,1)<0.35)throw new AssistantEvidenceError('claim_not_related_to_quotes');
  const sentences=completeAssistantSentences(claim.text);
  const tail=claim.text.slice(sentences.at(-1)?.end ?? 0).trim();
  for(const sentence of [...sentences.map(span=>span.text),tail].filter(Boolean)) {
   const sentenceWords=words(sentence),overlap=[...sentenceWords].filter(word=>sourceWords.has(word)).length;
   if(overlap<Math.min(3,sentenceWords.size)||overlap/Math.max(sentenceWords.size,1)<0.35)throw new AssistantEvidenceError('claim_not_related_to_quotes');
  }
  // A sentence that restates its sources almost word for word is settled by lining the two up. Only real
  // paraphrases go on to the clause, amount-role and outcome heuristics below, which compare bags of words.
  const sentenceTexts=(text:string)=>{
   const parts=completeAssistantSentences(/[.!?]["”’)]*$/.test(text)?text:`${text}.`).map(span=>span.text);
   return parts.length?parts:[text];
  };
  const citedDecisions=decisions.filter(decision=>spans.some(span=>span.documentId===decision.documentId));
  const citationsOf=(documentId:string)=>citedDecisions.filter(decision=>decision.documentId===documentId)
   .flatMap(decision=>[decision.citation,...assistantCaseCitations(decision.citation)]);
  if (losesPassageQualifier(claim.text,spans.map(span=>span.quote))) throw new AssistantEvidenceError('qualifier_not_preserved');
  const claimsOrder=sentenceTexts(claim.text).some(ordersRentReduction);
  if(claimsOrder) {
   const eligible=citedDecisions.filter(d=>!namedDecision || assistantCaseCitations(d.citation).includes(namedDecision));
   if(eligible.length!==1 || !spans.some(s=>s.documentId===eligible[0]!.documentId &&
      sentenceTexts(s.quote).some(ordersRentReduction)))throw new AssistantEvidenceError('claim_not_related_to_quotes');
  }
  const aligner=createClaimAligner(spans.flatMap(span=>sentenceTexts(span.quote).map(text=>({text,citations:citationsOf(span.documentId)}))));
  let alignmentRejection:AssistantEvidenceError|undefined;
  const paraphrased:string[]=[];
  for(const part of [...sentences.map(span=>span.text),tail].filter(Boolean).flatMap(aligner.split)) {
   const verdict=aligner.align(part);
   if(verdict.kind==='anchored')continue;
   if(verdict.kind==='violation')alignmentRejection??=new AssistantEvidenceError(verdict.reason);
   paraphrased.push(part);
  }
  const paraphrase=paraphrased.join(' ');
  const quoteClauses=spans.flatMap(span=>splitPolarityClauses(span.quote));
  const claimClauses=paraphrase?splitPolarityClauses(paraphrase):[];
  for(const claimClause of claimClauses) {
   const normalizedClaimClause=normalizeClauseText(claimClause);
   const exactQuoteClause=quoteClauses.find(qc=>normalizeClauseText(qc)===normalizedClaimClause);
   const claimNeg=negative(claimClause);
   if(exactQuoteClause) {
    if(negative(exactQuoteClause)!==claimNeg)throw new AssistantEvidenceError('possible_contradiction');
    continue;
   }
   const claimTopic=polarityTopicTokens(claimClause);
   const scored=quoteClauses.map(qc=>{
    const qt=polarityTopicTokens(qc);
    let overlap=0;
    for(const w of claimTopic)if(qt.has(w))overlap++;
    return {overlap,neg:negative(qc)};
   });
   const best=Math.max(0,...scored.map(item=>item.overlap));
   if(best===0) {
    if(claimNeg!==negative(quotes))throw new AssistantEvidenceError('possible_contradiction');
    continue;
   }
   const exactBest=scored.filter(item=>item.overlap===best);
   if(exactBest.some(item=>item.neg!==claimNeg))throw new AssistantEvidenceError('possible_contradiction');
   if(best<3 && scored.some(item=>item.overlap>=Math.max(1,best-1) && item.overlap>0 && item.neg!==claimNeg)) {
    throw new AssistantEvidenceError('possible_contradiction');
   }
  }
  const provisions=extractCitations(claim.text).filter(citation=>citation.canonical);
  const sourceProvisions=extractCitations(quotes);
  if(provisions.some(citation=>!sourceProvisions.some(source=>source.context===citation.context && source.canonical===citation.canonical && source.part===citation.part))) {
   throw new AssistantEvidenceError('provision_not_in_quotes');
  }
  const metadata=citedDecisions.map(decision=>`${decision.title} ${decision.citation}`).join(' ');
  // A case or appeal number in the claim must belong to a cited decision or stand in one of its quotations.
  const knownIdentifiers=`${quotes} ${metadata}`.toUpperCase();
  for(const match of claim.text.matchAll(/\b(?!USD)[A-Za-z]{1,3}\d{4,}[A-Za-z]{0,2}\b/g)) {
   if(!knownIdentifiers.includes(match[0].toUpperCase()))throw new AssistantEvidenceError('claim_not_related_to_quotes');
  }
  const sourceCurrencyMentions=spans.flatMap(span=>extractCurrencyMentions(span.quote).mentions.map(mention=>({...mention,quote:span.quote})));
  const sourceCurrencySet=new Set(sourceCurrencyMentions.map(mention=>mention.cents));
  const claimCurrencyResult=extractCurrencyMentions(claim.text);
  const claimCurrencyMentions=claimCurrencyResult.mentions;
  const loweredQuotes=quotes.toLowerCase();
  for(const rawUnparsed of claimCurrencyResult.unparsed) {
   if(!loweredQuotes.includes(rawUnparsed.toLowerCase()))throw new AssistantEvidenceError('unmatched_number_or_provision');
  }
  for(const mention of claimCurrencyMentions) {
   if(!sourceCurrencySet.has(mention.cents))throw new AssistantEvidenceError('unmatched_number_or_provision');
  }
  const sourceContexts=spans.flatMap(span=>currencyMentionContexts(span.quote,extractCurrencyMentions(span.quote).mentions));
  // Enforce payer->payee transfer direction on EVERY claimed transfer (including single-amount
  // and non-monetary transfer claims) so "landlord shall pay tenant $100" can never flip to
  // "tenant shall pay landlord $100".
  const sourceTransferDirs=new Set<string>();
  for(const qc of quoteClauses) {
   const dir=extractExplicitTransferDirection(qc);
   if(dir)sourceTransferDirs.add(dir);
  }
  for(const sc of sourceContexts) {
   if(sc.partyDir && sc.partyDir.includes('->'))sourceTransferDirs.add(sc.partyDir);
  }
  for(const cc of claimClauses) {
   const claimDir=extractExplicitTransferDirection(cc);
   // "Petitioner pays respondent" cannot be checked against "landlord pays tenant": the excerpt does not say who is who.
   if(claimDir && !sourceTransferDirs.has(claimDir)
     && (!sourceTransferDirs.size || [...sourceTransferDirs].some(dir=>namedTransferRole.test(dir)===namedTransferRole.test(claimDir)))) {
    throw new AssistantEvidenceError('unmatched_number_or_provision');
   }
  }
  const paraphraseCurrencyMentions=extractCurrencyMentions(paraphrase).mentions;
  if(sourceCurrencySet.size>=2 && paraphraseCurrencyMentions.length>0) {
   const claimContexts=currencyMentionContexts(paraphrase,paraphraseCurrencyMentions);
   for(const cm of claimContexts) {
    const scoreOverlap=(src:{tokens:Set<string>})=>{
     let count=0;
     for(const token of cm.tokens)if(src.tokens.has(token))count++;
     return count;
    };
    const sameSources=sourceContexts.filter(src=>src.cents===cm.cents);
    const otherSources=sourceContexts.filter(src=>src.cents!==cm.cents);
    const sameBest=Math.max(0,...sameSources.map(scoreOverlap));
    const otherBest=Math.max(0,...otherSources.map(scoreOverlap));
    // Require strictly positive, unambiguous (non-tied) association between the claimed amount
    // and its governing action/parties; reject empty or tied associations so the caller falls
    // back to quoting the original clause.
    if(cm.tokens.size===0 || sameBest===0 || otherBest>=sameBest) {
     throw new AssistantEvidenceError('unmatched_number_or_provision');
    }
    if(cm.partyDir) {
     const sameHasDir=sameSources.some(src=>src.partyDir===cm.partyDir);
     const sameHasOtherDir=sameSources.some(src=>src.partyDir && src.partyDir!==cm.partyDir);
     if(!sameHasDir && sameHasOtherDir) {
      throw new AssistantEvidenceError('unmatched_number_or_provision');
     }
    }
    if(cm.prep && (cm.prep==='from' || cm.prep==='to')) {
     const sameHasPrep=sameSources.some(src=>src.prep===cm.prep);
     const sameHasOpposite=sameSources.some(src=>src.prep && src.prep!==cm.prep);
     const otherHasPrep=otherSources.some(src=>src.prep===cm.prep);
     if(!sameHasPrep && sameHasOpposite && otherHasPrep) {
      throw new AssistantEvidenceError('unmatched_number_or_provision');
     }
    }
   }
  }
  const numberPattern=/\b\d+(?:,\d{3})*(?:\.\d+)*(?:\([a-z0-9]+\))*/gi;
  const sourceNumbers=new Set<string>();
  const sourceProvisionBases=new Set<string>();
  for(const value of `${quotes} ${metadata}`.match(numberPattern)||[]) {
   const normalized=value.toLowerCase().replace(/,/g,'');
   sourceNumbers.add(normalized);
   if(/^\d+\.0+$/.test(normalized))sourceNumbers.add(normalized.replace(/\.0+$/,''));
   const baseSection=normalized.match(/^(\d+(?:\.\d+)+)\([a-z0-9]+\)/)?.[1];
   if(baseSection)sourceProvisionBases.add(baseSection);
  }
  // Every number in an aligned sentence was matched to its source position, so only paraphrased sentences are read here.
  for(const match of paraphrase.matchAll(numberPattern)) {
   const raw=match[0];
   const start=match.index ?? 0;
   const end=start+raw.length;
   if(paraphraseCurrencyMentions.some(mention=>start>=mention.start && end<=mention.end))continue;
   const before=paraphrase.slice(Math.max(0,start-24),start);
   const after=paraphrase.slice(end,end+14);
   if(/(?:\$|\bUSD\b|\bUS\$)\s*\.?$/i.test(before) || /^\s*(?:USD|dollars?|cents?)\b/i.test(after)) {
    throw new AssistantEvidenceError('unmatched_number_or_provision');
   }
   const normalized=raw.toLowerCase().replace(/,/g,'');
   const isProvision=provisionCue.test(before);
   const matched=sourceNumbers.has(normalized)
    || (/^\d+\.0+$/.test(normalized) && sourceNumbers.has(normalized.replace(/\.0+$/,'')))
    || (/^\d+$/.test(normalized) && (sourceNumbers.has(`${normalized}.00`) || sourceNumbers.has(`${normalized}.0`)))
    || (isProvision && sourceProvisionBases.has(normalized));
   if(!matched)throw new AssistantEvidenceError('unmatched_number_or_provision');
  }
  const outcomes=paraphrase?assistantAdjudicatedOutcomes(paraphrase):new Set<string>();
  if(outcomes.size) {
   const supported=new Set(spans.flatMap(span => [...assistantAdjudicatedOutcomes(span.quote,isAssistantOrderSection(span.sectionLabel))]));
   if(/\brent reduction\b/i.test(claim.text) && supported.has('red'))supported.add('gra');
   if(claimsOrder)supported.add('red'); // Independently matched an active or passive order above.
   if([...outcomes].some(outcome=>!supported.has(outcome)))throw new AssistantEvidenceError('claim_not_related_to_quotes');
  }
  if(alignmentRejection)throw alignmentRejection;
  return {id:`C${index+1}`,text:claim.text,status:'unverified' as const,flags:['semantic_support_unverified'],evidence:spans};
 });
}

export function extractiveAssistantClaims(evidence:AssistantEvidence[], onePerDecision=true):AssistantChatResponse['claims'] {
 const seen=new Set<string>();
 return evidence.filter(source=>{if(onePerDecision && seen.has(source.documentId))return false;seen.add(source.documentId);return true;}).slice(0,5).map((source,index)=>({
  id:`C${index+1}`,text:source.text,status:'source_excerpt' as const,flags:['relevance_requires_review'],evidence:[{
   evidenceId:source.id,documentId:source.documentId,chunkId:source.chunkId,sectionLabel:source.sectionLabel,citationAnchor:source.citationAnchor,
   paragraphAnchor:source.paragraphAnchor,quote:source.text,excerpt:source.text,start:0,end:source.text.length,
   offsetBasis:'normalized_retrieved_excerpt' as const,occurrenceVerified:true as const
  }]
 }));
}
export function renderAssistantClaims(claims:AssistantChatResponse['claims'],extractive:boolean,scopeLabel:string) {
 if(!claims.length)return `No source excerpts supported an answer in this bounded search. Scope searched: ${scopeLabel}. Try adjusting the question or filters to look for other decisions.`;
 return [extractive?'Retrieved excerpts for review. Their relevance to your question has not been verified.':'Generated research notes — unverified. Check each claim against its quoted passage and the original decision.',
  ...claims.map(claim=>`${claim.text} [${[...new Set(claim.evidence.map(span=>span.evidenceId))].join(', ')}]`)].join('\n\n');
}
