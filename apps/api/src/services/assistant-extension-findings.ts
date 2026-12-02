import { assistantCaseCitations } from './assistant-retrieval-plan';
import { assistantPartyRequest, completeAssistantSentences, isAssistantOrderSection } from './assistant-evidence';
import { isConclusionsLikeSectionLabel } from './search-query-analysis';

const project = /\b(?:construction|rehabilitation|building work|capital improvements?|complete (?:the |this |its )?work|work (?:will|would|could|cannot|couldn't) (?:take|be completed))\b/i;
const extension = /\b(?:extensions? of time|extend(?:ed|ing)? (?:the )?(?:time|deadline)|(?:additional|extra|more) time|time estimate)\b/i;
const partyPosition = /\b(?:argu(?:ed|es)|alleg(?:ed|es)|testifi(?:ed|es)|contend(?:ed|s)?|assert(?:ed|s)?|claim(?:ed|s)?|believ(?:ed|es)|opin(?:ed|es))\b/i;
const application = /\bextension of time\b[^.;]{0,135}\b(?:is|was)\s+(?:(?:therefore|hereby|accordingly)\s+)?(granted|denied)\b/i;
const directOrder = /\b(?:is|was)\s+(granted|given|denied)\s+(?:an? |the )?(?:additional )?extension of time\b/i;
const estimateFinding = /\b(?:estimate|time(?:line|table)?)\b.{0,140}\b(?:is|was|were)\s+(?:found to be |determined to be )?(?:not )?(?:reasonable|unreasonable)\b/i;
type ExtensionOutcome = 'granted'|'denied';
export function requestedExtensionOutcome(question:string):ExtensionOutcome|undefined {
    const grant=/\b(?:grant(?:ed|s)?|approve[d]?)\b/i.test(question);
    const deny=/\b(?:den(?:y|ied|ials?)|reject(?:ed)?)\b/i.test(question);
    return grant===deny ? undefined : grant ? 'granted' : 'denied';
}

export function asksConstructionExtensionRuling(question:string) {
    const proceduralDeadline = /\b(?:time|deadline)\s+to\s+(?:file|appeal|respond|answer|serve|pay)\b/i;
    return !/["“”]/.test(question) && !proceduralDeadline.test(question) && extension.test(question) && project.test(question)
        && /\b(?:consider(?:ed)?|weigh(?:ed)?|decid(?:e|ed)|rul(?:e|ed|ing)|grant(?:ed)?|den(?:y|ied)|reason(?:s)?|grounds|factors?|outcomes?|examples?)\b/i.test(question);
}

// Keep the court's application to the requested work in a contiguous passage.
// Boilerplate about filing a future petition does not establish what happened.
export function constructionExtensionFinding(chunk:string, label:string, citation:string) {
    const order = isAssistantOrderSection(label);
    if (!order && !isConclusionsLikeSectionLabel(label)) return;
    const text = chunk.replace(/\s+/g,' ').trim();
    const sentences = completeAssistantSentences(text);
    const foreignCase = (value:string) => assistantCaseCitations(value).some(other => other !== citation.toUpperCase());
    let best: {snippet:string; rank:number; order:boolean; outcome:ExtensionOutcome|undefined} | undefined;
    for (const [index, sentence] of sentences.entries()) {
        if (!extension.test(sentence.text) || !project.test(sentence.text) || partyPosition.test(sentence.text) || assistantPartyRequest(sentence.text)) continue;
        const applied=application.exec(sentence.text);
        const singleApplication=applied && !/[,;]|\b(?:but|whereas|although|fees?|costs?|refund|petition|request|reimbursement)\b/i.test(applied[0]);
        const verb=(directOrder.exec(sentence.text)?.[1] ?? (singleApplication ? applied[1] : undefined))?.toLowerCase();
        const outcome:ExtensionOutcome|undefined=verb==='denied' ? 'denied' : verb ? 'granted' : undefined;
        const factFinding=estimateFinding.test(sentence.text)
            && (/\b(?:judge|board|tribunal)\s+(?:further\s+)?(?:finds?|found|determin(?:es|ed))\b/i.test(sentence.text)
              || /^\s*(?:\d+[.)]\s*)?(?:the (?:landlord[’']s|tenant[’']s) (?:time )?estimate|the (?:project|construction) timeline)\b/i.test(sentence.text));
        if (!outcome && !factFinding) continue;
        if (/\b(?:if|shall determine|shall render|may grant|previously|previous|prior decision|argu(?:es|ed)|alleg(?:es|ed)|testifi(?:ed|es)|requested that)\b/i.test(sentence.text)) continue;
        const preceding = sentences[index - 1]?.text ?? '';
        if (foreignCase(sentence.text) || (foreignCase(preceding) && /\b(?:prior|earlier|previous|that case)\b/i.test(preceding))) continue;
        const context = [sentence];
        for (const adjacent of sentences.slice(index + 1,index + 4)) {
            if (adjacent.end - sentence.start > 1100 || /^\s*\d+[.)]\s/.test(adjacent.text)
                || partyPosition.test(adjacent.text) || assistantPartyRequest(adjacent.text) || foreignCase(adjacent.text)
                || !/\b(?:delay|delays|inspection|inspections|permit|permits|evidence|immediately|because|since|on the grounds|reasonable|work)\b/i.test(adjacent.text)) break;
            context.push(adjacent);
        }
        const snippet = text.slice(sentence.start,context.at(-1)!.end);
        if (snippet.length > 1200) continue;
        const reason = /\b(?:because|given the|evidence showed|failed to|unexpected delays|unable to|on the grounds)\b/i.test(snippet);
        const rank = (reason ? 4 : 0) + (order ? 2 : 1);
        if (!best || rank > best.rank) best = {snippet,rank,order,outcome};
    }
    return best;
}
