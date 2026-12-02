import type { AssistantChatResponse } from '@beedle/shared';
import { assistantAdjudicatedOutcomes, assistantEvidence, assistantGeneralProvision, assistantPartyRequest,
    assistantQuoteChoices, completeAssistantSentences, isAssistantOrderSection, parseAssistantClaims, AssistantEvidenceError, type AssistantDecision } from './assistant-evidence';
import { assistantCaseCitations } from './assistant-retrieval-plan';
import { isConclusionsLikeSectionLabel, isFindingsLikeSectionLabel } from './search-query-analysis';

const favorable = /\b(?:granted|awarded|approved|reduced (?:the |their |his |her )?rent|led to (?:a )?rent reduction|rent (?:was |is )?reduced|won (?:the|that|their) claim)\b/i;
const unfavorable = /\b(?:denied|dismissed|rejected|lost (?:the|that|their|his|her) (?:claim|case|petition))\b/i;

export function asksAssistantDispositionComparison(question:string) {
    return favorable.test(question) && unfavorable.test(question)
        && /\b(?:compare|contrast|both)\b|\b(?:granted|denied)\s+(?:and|or|versus)\s+(?:granted|denied)\b/i.test(question);
}

export function assistantComparisonTopic(question:string) {
    if (!asksAssistantDispositionComparison(question)) return undefined;
    // A second example referring to "that claim" shares the first example's issue.
    return /^(?:compare|contrast) (?:a|one) (?:case|decision|ruling) (?:where|in which) (.+?)\s+(?:reduced (?:the |their |his |her )?rent|led to (?:a )?rent reduction)\s+(?:with|and|against|versus)\s+(?:(?:one|another|a case)\s+(?:where|in which)\s+)?(?:(?:the )?(?:tenant|petitioner|applicant|landlord|owner)\s+lost\s+(?:the same|that) (?:case|claim|petition)|(?:that|the same) (?:case|claim|petition) was (?:denied|dismissed|rejected))[.!?]?$/i.exec(question.trim())?.[1]
        ?.replace(/^(?:losing|loss of)\s+/i,'');
}

export type ComparisonSide = 'favorable'|'unfavorable';

export function assistantComparisonSide(text:string):ComparisonSide|undefined {
    const outcomes=assistantAdjudicatedOutcomes(text);
    const positive=['gra','awa','app','red'].some(outcome=>outcomes.has(outcome));
    const negative=['den','dis','rej','inv'].some(outcome=>outcomes.has(outcome));
    if(positive===negative || (positive && /\b(?:and|but|while|whereas)\b[^.!?]*\b(?:denied|dismissed|rejected)\b/i.test(text))
        || (negative && /\b(?:and|but|while|whereas)\b[^.!?]*\b(?:granted|approved|awarded)\b/i.test(text)))return undefined;
    return positive ? 'favorable' : 'unfavorable';
}

export function assistantOwnComparisonSide(text:string):ComparisonSide|undefined {
    if(assistantGeneralProvision(text) || assistantPartyRequest(text)
        || /\b(?:if|unless|alleged|argued|testified|contended|claimed|contention|argument)\b/i.test(text))return undefined;
    if (/\bno\s+(?:ongoing |separate )?(?:rent reduction|reduction (?:in|of) (?:base )?rent)\b/i.test(text)
        && !/\b(?:is|was) (?:hereby )?(?:warranted|ordered|awarded|granted|appropriate|allowed|justified)|\b(?:shall|will) be (?:ordered|awarded|granted|allowed)\b/i.test(text))return undefined;
    return assistantComparisonSide(text);
}

// Keep the tribunal's own application and ruling together when an express
// conclusion refers back to a finding in the same retrieved passage.
export function comparisonBasisExcerpt(chunk:string,ruling:string,onTopic:(text:string)=>boolean,citation:string) {
    if(!/^(?:therefore|accordingly|consequently|thus|for (?:this|that) reason)[, ]/i.test(ruling)
        || !assistantOwnComparisonSide(ruling) || !onTopic(ruling) || /\|[^|\n]+\|/.test(chunk))return undefined;
    const compact=(text:string)=>text.replace(/\s+/g,' ').trim();
    const paragraphs=chunk.split(/\n{2,}/u).map(compact);
    const paragraph=paragraphs.findIndex(text=>text.includes(ruling));
    if(paragraph<0 || paragraphs.slice(paragraph+1).some(text=>text.includes(ruling)))return undefined;
    const current=paragraphs[paragraph]!;
    const previous=paragraphs[paragraph-1];
    const text=[previous,current].filter(Boolean).join(' ');
    const position=text.indexOf(ruling);
    if(text.indexOf(ruling,position+1)>=0)return undefined;
    const sentences=completeAssistantSentences(text);
    const index=sentences.findIndex(sentence=>sentence.start===position && sentence.text===ruling);
    if(index<1)return undefined;
    const bridge=sentences[index-1]!;
    const earlier=sentences[index-2];
    const hasBridge=/^this (?:finding|conclusion|determination)\b/i.test(bridge.text);
    const finding=hasBridge ? earlier : bridge;
    if(!finding || (previous && finding.start<previous.length && !(hasBridge && bridge.start===previous.length+1))
        || !onTopic(finding.text)
        || !/\b(?:i|we|(?:the |undersigned )(?:[a-z-]+ ){0,4}(?:judge|board|alj|hearing officer))\s+(?:finds?|found|concludes?|concluded|determines?|determined)\b/i.test(finding.text)
        || (hasBridge && assistantAdjudicatedOutcomes(bridge.text).size))return undefined;
    const combined=text.slice(finding.start,sentences[index]!.end);
    if(combined.length>1200 || /\b(?:if|unless|would|might|hypothetically|argued|alleged|testified|contended)\b/i.test(combined)
        || assistantCaseCitations(combined).some(id=>!assistantCaseCitations(citation).includes(id)))return undefined;
    return combined;
}

export function completeAssistantComparison(claims:AssistantChatResponse['claims'],decisions:AssistantDecision[],onTopic:(text:string)=>boolean) {
    const evidence=assistantEvidence(decisions);
    const sources=new Map(evidence.map(source=>[source.id,source]));
    const rulings=assistantQuoteChoices(evidence).flatMap(choice=>{
        const source=sources.get(choice.sourceId)!;
        const decision=decisions.find(row=>row.documentId===source.documentId)!;
        const explicitFindingRuling=isFindingsLikeSectionLabel(source.sectionLabel)
            && /\b(?:the (?:board|appeal board|judge|hearing officer|administrative law judge|alj)|i|we)\s+(?:(?:hereby|has|have)\s+)?(?:granted|awarded|approved|denied|dismissed|rejected)\b/i.test(choice.text);
        if(!isAssistantOrderSection(source.sectionLabel) && !isConclusionsLikeSectionLabel(source.sectionLabel) && !explicitFindingRuling)return [];
        if(!onTopic(choice.text)
            || assistantCaseCitations(choice.text).some(id=>!assistantCaseCitations(decision.citation).includes(id)))return [];
        const side=assistantOwnComparisonSide(choice.text);
        const basis=side ? comparisonBasisExcerpt(source.text,choice.text,onTopic,decision.citation) : undefined;
        return side ? [{choice,source,decision,side,basis}] : [];
    });
    const verified=claims.filter(claim=>claim.status==='unverified');
    const chosen:AssistantChatResponse['claims']=[];
    const representedSides=new Set<ComparisonSide>();
    for(const side of ['favorable','unfavorable'] as const) {
        const represented=new Set(chosen.flatMap(claim=>claim.evidence.map(span=>span.documentId)));
        const candidates=rulings.filter(item=>item.side===side && !represented.has(item.source.documentId));
        const existing=verified.find(claim=>assistantComparisonSide(claim.text)===side && !chosen.includes(claim)
            && claim.evidence.every(span=>span.documentId===claim.evidence[0]?.documentId)
            && claim.evidence.some(span=>candidates.some(item=>item.source.id===span.evidenceId && item.choice.text===span.quote)));
        const withBasis=candidates.find(item=>item.basis);
        if(existing && !withBasis) {
            chosen.push(existing);
            representedSides.add(side);
            continue;
        }
        for(const {choice,source,decision,basis} of withBasis ? [withBasis,...candidates.filter(item=>item!==withBasis)] : candidates) {
            const quote=basis ?? choice.text;
            try {
                const [claim]=parseAssistantClaims(JSON.stringify({claims:[{text:quote,evidence:[{sourceId:source.id,quote}]}]}),evidence,decisions);
                if(!claim)continue;
                chosen.push({...claim,text:`${decision.citation}: “${quote}”`,status:'source_excerpt',flags:['relevance_requires_review']});
                representedSides.add(side);
                break;
            } catch(error) {
                if(!(error instanceof AssistantEvidenceError))throw error;
            }
        }
    }
    const missing=(['favorable','unfavorable'] as const).filter(side=>!representedSides.has(side));
    return {claims:chosen.map((claim,index)=>({...claim,id:`C${index+1}`})),missing};
}
