import { assistantCaseCitations } from './assistant-retrieval-plan';
import { assistantEvidence, assistantPartyRequest, completeAssistantSentences, extractiveAssistantClaims, isAssistantOrderSection, type AssistantDecision, type AssistantEvidence } from './assistant-evidence';
import { assistantOwnExcerpt } from './assistant-provenance';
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


export function asksConstructionExtensionConsiderations(question:string, focused=false) {
    return !focused && !assistantCaseCitations(question).length
        && !/\b(?:compare|contrast|versus|granted and denied|granted or denied)\b/i.test(question)
        && asksConstructionExtensionRuling(question)
        && /\b(?:what|which)\b[^?.!]*\b(?:consider(?:ed)?|weigh(?:ed)?|reasons?|grounds|factors?)\b/i.test(question);
}

const date = String.raw`(?:January|February|March|April|May|June|July|August|September|October|November|December) \d{1,2},? \d{4}`;
const estimateDate = new RegExp(String.raw`\b(?:estimate|time(?:line|table)?) (?:of|to) (${date})\b`, 'i');
const orderDate = new RegExp(String.raw`\b(?:until|through|by) (${date})\b`, 'i');
const normalizeDate = (value?:string) => value?.toLowerCase().replaceAll(',','');
const streetTypes:Record<string,string>={street:'st',st:'st',avenue:'ave',ave:'ave',road:'rd',rd:'rd',
    boulevard:'blvd',blvd:'blvd',drive:'dr',dr:'dr',lane:'ln',ln:'ln',court:'ct',ct:'ct',
    place:'pl',pl:'pl',terrace:'ter',ter:'ter',way:'way',circle:'cir',cir:'cir'};
const streetAddress = /\b(\d{1,6}(?:-\d{1,6})?)\s+([a-z0-9.-]+(?:\s+[a-z0-9.-]+){0,4}?)\s+(street|st|avenue|ave|road|rd|boulevard|blvd|drive|dr|lane|ln|court|ct|place|pl|terrace|ter|way|circle|cir)\b/gi;
const likelyAddress = /\b(?:at|for)\s+\d{1,6}(?:-\d{1,6})?\s+(?!(?:minutes?|hours?|days?|weeks?|months?|years?|a\.?m\.?|p\.?m\.?)\b)[a-z]/gi;
const unitNumber = /\b(?:unit|apt|apartment|suite)\.?\s*#?\s*(\d[a-z0-9-]*|[a-z](?:-?\d+[a-z]?)?)\b|#\s*([a-z0-9][a-z0-9-]*)\b/gi;

function projectLocation(text:string) {
    const addresses=[...text.matchAll(streetAddress)];
    const address=new Set(addresses.map(match=>`${match[1]} ${match[2]!.toLowerCase().replaceAll('.','')} ${streetTypes[match[3]!.toLowerCase()]}`));
    const unit=new Set([...text.matchAll(unitNumber)].map(match=>(match[1] ?? match[2])!.toLowerCase()));
    const uncertain=address.size>1 || unit.size>1 || [...text.matchAll(likelyAddress)].some(hint=>
        !addresses.some(found=>found.index>=hint.index && found.index<hint.index+hint[0].length));
    return {address:[...address][0],unit:[...unit][0],uncertain};
}

function sameProject(left:ReturnType<typeof projectLocation>,right:ReturnType<typeof projectLocation>) {
    return !left.uncertain && !right.uncertain && left.address===right.address && left.unit===right.unit;
}

function extensionOrderSentences(text:string) {
    const sentences=completeAssistantSentences(text);
    const merged:typeof sentences=[];
    for(const sentence of sentences) {
        const previous=merged.at(-1);
        // A dotted street or apartment abbreviation is not the end of an order sentence.
        if(previous && /\b(?:st|ave|rd|blvd|dr|ln|ct|pl|ter|cir|apt)\.$/i.test(previous.text)
            && /^(?:unit\b|apt\b|apartment\b|suite\b|#|\d)/i.test(sentence.text)) {
            previous.end=sentence.end;
            previous.text=text.slice(previous.start,previous.end);
        } else merged.push({...sentence});
    }
    return merged;
}

function grantInFinding(source:AssistantEvidence,chunk:string,citation:string,snippet:string,target:string|undefined,requested?:ExtensionOutcome) {
    if(!target)return [];
    const own=assistantOwnExcerpt(chunk,citation,false);
    if(!own(snippet))return [];
    const paragraph=chunk.split(/\n{2,}/u).map(text=>text.replace(/\s+/g,' ').trim()).find(text=>text.includes(snippet));
    if(!paragraph)return [];
    const start=paragraph.indexOf(snippet);
    const end=start+snippet.length;
    for(const sentence of completeAssistantSentences(paragraph)) {
        if(sentence.start<end || sentence.start-end>180)continue;
        const gap=paragraph.slice(end,sentence.start).trim();
        if(gap && !/^(?:accordingly|therefore|thus),?[^.!?]*[.!?]$/i.test(gap))return [];
        const ruling=constructionExtensionFinding(sentence.text.replace(/(\b\w+ \d{1,2}), (\d{4}\b)/g,'$1 $2'),source.sectionLabel,citation);
        if(!gap && !ruling?.outcome && /^(?:accordingly|therefore|thus),?[^.!?]*[.!?]$/i.test(sentence.text))continue;
        const combined=paragraph.slice(start,sentence.end);
        if(!ruling?.outcome || (requested && requested!==ruling.outcome)
            || normalizeDate(orderDate.exec(sentence.text)?.[1])!==target
            || !/\b(?:accordingly|therefore|thus)\b/i.test(gap+' '+sentence.text)
            || /\b(?:fees?|reimbursement)\b/i.test(gap+' '+sentence.text)
            || !sameProject(projectLocation(snippet),projectLocation(gap+' '+sentence.text))
            || combined.length>1200 || !own(combined))return [];
        return exactExtensionClaim({...source,text:combined},combined);
    }
    return [];
}

function exactExtensionClaim(source:AssistantEvidence,quote:string) {
    const start=source.text.indexOf(quote);
    if(start<0 || source.text.indexOf(quote,start+1)>=0)return [];
    return extractiveAssistantClaims([source]).map(claim=>({...claim,text:quote,
        evidence:claim.evidence.map(span=>({...span,quote,start,end:start+quote.length}))}));
}

export function constructionExtensionConsiderations(decisions:AssistantDecision[],question:string) {
    const evidence=assistantEvidence(decisions);
    const requested=requestedExtensionOutcome(question);
    const alternatives=decisions.flatMap(decision=>{
        const own=evidence.filter(source=>source.documentId===decision.documentId);
        const reasons=own.flatMap(source=>{
            if(!isConclusionsLikeSectionLabel(source.sectionLabel))return [];
            const finding=constructionExtensionFinding(source.text,source.sectionLabel,decision.citation);
            const first=finding && completeAssistantSentences(finding.snippet)[0]?.text;
            if(!finding || !first || !estimateFinding.test(first) || /\b(?:legal fees|attorney['’]s fees|reimbursement)\b/i.test(first))return [];
            const target=normalizeDate(estimateDate.exec(first)?.[1]);
            const claims=exactExtensionClaim(source,finding.snippet);
            const passage=[decision.primaryAuthorityPassage,decision.supportingFactPassage,decision.matchedPassage,...(decision.additionalPassages ?? [])]
                .find(item=>item?.chunkId===source.chunkId && item.quoteSource);
            const complete=passage?.quoteSource ? grantInFinding(source,passage.quoteSource.chunkText,decision.citation,finding.snippet,target,requested) : [];
            return claims.length ? [{claims,target,location:projectLocation(finding.snippet),complete,rank:finding.rank}] : [];
        });
        const orders=own.flatMap(source=>{
            if(!isAssistantOrderSection(source.sectionLabel))return [];
            return extensionOrderSentences(source.text).flatMap(({text})=>{
                const ruling=constructionExtensionFinding(text,source.sectionLabel,decision.citation);
                const target=normalizeDate(orderDate.exec(text)?.[1]);
                if(!ruling?.outcome || !target || (requested && requested!==ruling.outcome)
                    || /\b(?:fees?|reimbursement)\b/i.test(text))return [];
                const claims=exactExtensionClaim(source,text);
                return claims.length ? [{claims,target,location:projectLocation(text)}] : [];
            });
        });
        return reasons.map(reason=>{
            if(reason.complete.length)return {claims:reason.complete,complete:true,rank:reason.rank};
            const matchingOrders=orders.filter(candidate=>reason.target===candidate.target && sameProject(reason.location,candidate.location));
            const order=matchingOrders.length===1 ? matchingOrders[0] : undefined;
            return {claims:[...reason.claims,...(order?.claims ?? [])],complete:Boolean(order),rank:reason.rank};
        });
    }).sort((a,b)=>Number(b.complete)-Number(a.complete)||b.rank-a.rank);
    const selected=alternatives[0];
    return {claims:(selected?.claims ?? []).map((claim,index)=>({...claim,id:`C${index+1}`})),complete:Boolean(selected?.complete)};
}
