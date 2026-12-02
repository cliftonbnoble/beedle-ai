import { asksAssistantDispositionComparison } from './assistant-comparison';
import { assistantGeneralProvision, assistantPartyRequest, completeAssistantSentences, isAssistantOrderSection } from './assistant-evidence';
import { assistantOwnExcerpt } from './assistant-provenance';
import { assistantCaseCitations } from './assistant-retrieval-plan';
import { isConclusionsLikeSectionLabel } from './search-query-analysis';

const maintenance = /\b(?:repairs?|maintenance)\b/i;
const capitalWork = /\b(?:capital improvements?|capital work|capital costs?|seismic (?:work|retrofit|construction))\b/i;
const money = /\$\d/;
const exclusion = /\b(?:not certified|not allowed|disallowed|excluded from (?:the )?(?:certified )?costs?)\b/i;
const negatedExclusion = /(?:\b(?:not|never|neither)|n['’]t)\s+(?:[\w-]+\s+){0,3}(?:disallowed|excluded|denied)\b/i;

export function asksMixedExpenseCertification(question:string,focused=false) {
    return !focused && !assistantCaseCitations(question).length && !/[“”"]/u.test(question)
        && !asksAssistantDispositionComparison(question) && !/\b(?:compare|contrast|versus)\b/i.test(question) && maintenance.test(question) && capitalWork.test(question)
        && /\b(?:bill(?:s|ed|ing)?|charges?|costs?|expenses?|invoices?)\b/i.test(question)
        && /\b(?:certif(?:y|ied|ication)|allocat(?:e|ed|ion)|separat(?:e|ed|ion)|deduct(?:ed|ion)|pass(?:ed)? (?:on|through)|allow(?:ed|able)|disallow(?:ed)?)\b/i.test(question);
}

export function mixedExpenseFinding(chunk:string,label:string,citation:string) {
    const order=isAssistantOrderSection(label);
    if(!order && !isConclusionsLikeSectionLabel(label))return;
    const own=assistantOwnExcerpt(chunk,citation,order);
    const text=chunk.replace(/\s+/g,' ').trim();
    const sentences=completeAssistantSentences(text);
    for(const [index,{text:sentence,start}] of sentences.entries()){
        const disposition=exclusion.exec(sentence);
        if(!disposition || negatedExclusion.test(sentence) || assistantPartyRequest(sentence) || assistantGeneralProvision(sentence)
            || /\b(?:alleged|argued|testified|if|unless|would)\b/i.test(sentence))continue;
        const expense=sentence.slice(0,disposition.index);
        const reason=/\b(?:because|since|due to)\b\s+(.+)$/i.exec(sentence.slice(disposition.index+disposition[0].length))?.[1];
        if(!money.test(expense) || !/\b(?:amounts?|fees?|costs?|charges?|expenses?|invoice|work)\b/i.test(expense)
            || !reason || !(maintenance.test(reason) || capitalWork.test(reason)) || !own(sentence))continue;
        const next=sentences[index+1];
        const subjectPhrases=expense.toLowerCase().match(/\b[a-z-]{4,} (?:fees?|charges?|costs?|expenses?)\b/g) ?? [];
        const certified=next && /^only (?:the )?(?:amount|cost|fee)\b/i.test(next.text) && money.test(next.text)
            && /\bis certified\b/i.test(next.text) && capitalWork.test(next.text)
            && subjectPhrases.some(phrase=>next.text.toLowerCase().includes(phrase));
        const unitemizedDenial=next && !negatedExclusion.test(next.text) && /^(?:since|because)\b/i.test(next.text)
            && /\b(?:did not provide|no)\b[^.!?]{0,100}\b(?:breakdown|itemization)\b/i.test(next.text)
            && /\b(?:entire|whole) (?:invoice|charge|fee)\b[^.!?]{0,60}\b(?:denied|disallowed|not certified)\b/i.test(next.text);
        if(next && (certified || unitemizedDenial)){
            const pair=text.slice(start,next.end);
            if(pair.length<=1200 && own(pair))return {quote:pair,rank:unitemizedDenial ? 4 : 3,complete:true};
        }
        const quote=sentence.replace(/\s+\d+[.)]$/,'');
        return quote.length<=1200 ? {quote,rank:maintenance.test(reason) && capitalWork.test(reason) ? 2 : 1,complete:false} : undefined;
    }
}
