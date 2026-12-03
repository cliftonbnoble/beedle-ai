import { assistantGeneralProvision, assistantPartyRequest, completeAssistantSentences, isAssistantOrderSection } from './assistant-evidence';
import { assistantAsksForRefund, assistantCaseCitations, assistantRefundNonpaymentFollowup, withoutAssistantCaseCitations } from './assistant-retrieval-plan';
import { assistantOwnExcerpt } from './assistant-provenance';
import { tokenSurfaceVariants } from './search-concepts';
import { isConclusionsLikeSectionLabel } from './search-query-analysis';
import { containsWholeWord, normalize, STOPWORD_TOKENS, tokenize } from './search-text';
import type { ChunkRow } from './search-types';

const comparativeQuestion=/\b(?:compar(?:e|ed|ing|ison)|contrast|versus|differences? between|similarities between)\b/i;
const adverseIncrease=/\b(?:upheld|upholding)\b|\bincreases? (?:was |were |is |are )?(?:held |found )?(?:lawful|valid|authorized|approved)\b|\b(?:lawful|valid|authorized|approved) rent increases?\b/i;
const adverseRefund=/\b(?:no refund|not owed a refund|not entitled to a refund|refunds? (?:was |were |is |are )?(?:denied|rejected|refused|not (?:ordered|awarded|granted))|(?:did not|didn['’]t|refused to) (?:order|award|grant) (?:an? |the )?refund)\b/i;
const multipleExamples=/\b(?:more|several|multiple|two|three|other|additional|both)\s+(?:cases?|decisions?|examples?|rulings?)\b|\b(?:show (?:me )?|find |give (?:me )?)(?:some |any )?(?:cases|decisions|examples|rulings)\b/i;
const excludedBasis=/\b(?:other than|except for|not (?:about|because|for|from|involving))\b/i;
const refundQuestionWords=new Set([
    'about','actual','amount','awarded','back','became','because','board','case','cases','collect','collection','could','court',
    'decide','decided','decision','decisions','did','due','eighth','example','examples','explain','fifth','find','first','fourth','give',
    'had','has','have','how','illegal','improper','improperly','increase','increased','increases','increasing','invalid','invalidate','invalidated',
    'judge','landlord','landlords','last','led','made','me','money','must','one','order','ordered','outcome','overpaid','overpayment','overpayments','owed','owner','owners','paid','pay',
    'payment','please','published','raised','raising','reason','refund','refunded','refunding','refunds','rent','repay','repayment',
    'respondent','respondents','resulted','ruling','rulings','said','say','second','seventh','show','similar','sixth','tenant','tenants','them','third',
    'unlawful','void','were','what','where','why','would','wrongly','you'
]);

function asksForOtherOutcome(question:string) {
    return comparativeQuestion.test(question) || adverseIncrease.test(question) || adverseRefund.test(question) || multipleExamples.test(question);
}

export function asksFocusedRefundOrder(question: string, documentIds: string[] | undefined, refundContext=false) {
    if(documentIds?.length!==1 || asksForOtherOutcome(question) || excludedBasis.test(question))return false;
    if(assistantCaseCitations(question).length===1 && /^\s*(?:what|how much) (?:was|is) (?:the )?refund (?:in|for)\s*(?:(?:case|decision)\s*)?[?.!]*$/i
        .test(withoutAssistantCaseCitations(question)))return false;
    return assistantAsksForRefund(question) || /\b(?:rent offsets?|offset (?:it|the amount|(?:future )?rents?))\b/i.test(question)
        || /\b(?:collect|repay(?:ment)?)\b[^.!?]{0,45}\b(?:overpaid rent|rent overpayments?|(?:refund|unpaid) balance)\b/i.test(question)
        || (refundContext && assistantRefundNonpaymentFollowup(question));
}

export function asksUnlawfulIncreaseRefund(question:string,focused:boolean) {
    return (focused || /\b(?:an?|one)\s+(?:(?:actual|published|similar)\s+)?(?:case|decision|example|ruling)\b/i.test(question))
        && !asksForOtherOutcome(question) && !excludedBasis.test(question)
        && (/\b(?:rent increases?|(?:raised|increased|raising|increasing) (?:the |their |a )?rent|rent was increased)\b/i.test(question)
            || (focused && /\b(?:this|that|the) increase\b/i.test(question)))
        && assistantAsksForRefund(question);
}

function refundIssueTerms(question:string) {
    return [...new Set(tokenize(withoutAssistantCaseCitations(question)))]
        .filter(term=>!STOPWORD_TOKENS.has(term) && !refundQuestionWords.has(term));
}

export function assistantRefundSearchQuery(question:string,query:string) {
    if(refundIssueTerms(question).length || (/\brent increases?\b/i.test(query) && /\brefund\b/i.test(query)))return query;
    return 'a tenant was owed a refund because a rent increase was unlawful';
}

const compact=(text:string)=>text.replace(/\s+/gu,' ').trim();
const withoutLeadingCitations=(text:string)=>text.replace(/^\s*(?:\[[^\]]+\]\s*)+/u,'');
function refundSentences(text:string) {
    // Separate a complete order sentence from bracketed authorities without
    // shifting offsets or altering the original substring used as evidence.
    const masked=text.replace(unit,(label:string,identifier:string)=>{
        const neutral=label.replace(/\bapt\./i,'Apt ');
        return /^[a-z]$/i.test(identifier) ? `${neutral.slice(0,-1)}0` : neutral;
    }).replace(/(?<=[.!?])(?:\s+\[[^\]]+\])+/gu, citations=>' '.repeat(citations.length)).trimEnd();
    return completeAssistantSentences(masked).map(({start,end})=>({start,end,text:text.slice(start,end)}));
}
const onlyOwnCitations=(text:string,citation:string)=>{
    const own=assistantCaseCitations(citation);
    return assistantCaseCitations(text).every(id=>own.includes(id));
};
const directRefund=/\b(?:landlords?|owners?|respondents?)\b[^.!?]{0,90}\b(?:shall|must|(?:is|are) ordered to) refund\b/i;
const missedRefund=/\bif\b[^.!?]{0,45}\b(?:landlords?|owners?|respondents?)\b[^.!?]{0,45}\b(?:does not|do not|fails? to|has not|have not)\s+refund\b/i;
const offset=/\boffset\b[^.!?]{0,120}\b(?:future rents?|rent payments?)\b/i;
const civil=/\b(?:action|sue)\b[^.!?]{0,55}\bcivil court\b/i;
const stay=/\b(?:if|when)\b[^.!?]{0,100}\btimely appeal\b[^.!?]{0,150}\b(?:may not|shall not|cannot)\b/i;
const pendingRent=/\b(?:rent|rent reduction)\b.{0,100}\bshall remain in effect pending\b[^.!?]*\bappeal\b/i;
const award=/^(?:\d+[.)]\s*)?The (?:landlords?|owners?|respondents?)(?: respondents?)? (?:is|are) liable (?:to the (?:tenants?(?: petitioners?)?|petitioners?) )?for (?:the (?:sum|amount) of )?\$[\d,.]+\b/i;
const orderStart=/^\s*(\d+)[.)]\s+/;
const endAnchor=/^(.*)-p(\d+)$/;

export function isRefundOrderLead(row:ChunkRow) {
    return isAssistantOrderSection(row.sectionLabel) && row.orderRank!==undefined && row.orderRank<999999
        && (missedRefund.test(compact(row.chunkText)) || directRefund.test(compact(row.chunkText)));
}

export type RefundSourceRow=ChunkRow & { isLastOriginalChunk?: number };

type RefundPassage={row:ChunkRow;snippet:string};

function continuationOffset(a:ChunkRow,b:ChunkRow) {
    const end=endAnchor.exec(a.paragraphAnchorEnd ?? a.paragraphAnchor);
    const start=endAnchor.exec(b.paragraphAnchor);
    if(!end || !start || a.documentId!==b.documentId || a.sectionLabel!==b.sectionLabel ||
        a.orderRank===undefined || a.orderRank+1!==b.orderRank || end[1]!==start[1])return undefined;
    if(Number(end[2])+1===Number(start[2]))return 0;
    if(end[2]!==start[2])return undefined;
    const previous=a.chunkText.split(/\n{2,}/u).map(compact).filter(Boolean);
    const next=b.chunkText.split(/\n{2,}/u).map(compact).filter(Boolean);
    const overlap=previous.at(-1);
    return overlap && next.length>1 && overlap===next[0] ? overlap.length+1 : undefined;
}

function refundPart(text:string) {
    // An inline ordinance citation can precede the next complete sentence.
    const words=withoutLeadingCitations(text).replace(orderStart,'');
    if(assistantPartyRequest(words) || assistantGeneralProvision(words))return undefined;
    if (directRefund.test(words) && !/\b(?:if|unless)\b/i.test(words))return 'directive';
    if (missedRefund.test(words) && offset.test(words))return 'offset';
    if (stay.test(words) && (offset.test(words) || civil.test(words) || /\boffset any\b/i.test(words)))return 'stay';
    if (civil.test(words) && (missedRefund.test(words) || (/^(?:alternatively[, ]|if\b)/i.test(words)
        && /\b(?:cannot|unable to) collect\b[^.!?]*\boffsets?\b/i.test(words))))return 'civil';
    if (pendingRent.test(words))return 'pending';
}

export function refundOrderPassages(rows:RefundSourceRow[],citation:string):RefundPassage[] {
    const order=rows.filter(row=>isAssistantOrderSection(row.sectionLabel)).sort((a,b)=>(a.orderRank ?? Infinity)-(b.orderRank ?? Infinity));
    const bundles:RefundPassage[][]=[];
    for (const [rowIndex,row] of order.entries()) {
        const text=compact(row.chunkText);
        if(!missedRefund.test(text) && !directRefund.test(text))continue;
        const own=assistantOwnExcerpt(row.chunkText,citation,true);
        const sentences=refundSentences(text);
        const start=sentences.findIndex(({text})=>own(text) && (refundPart(text)==='directive' || refundPart(text)==='offset'
            || (refundPart(text)==='civil' && missedRefund.test(text))));
        if(start<0)continue;
        const first=sentences[start]!;
        const directive=refundPart(first.text)==='directive';
        const previous=sentences[start-1];
        const awardLine=!orderStart.test(first.text) && previous && award.test(withoutLeadingCitations(previous.text)) && own(previous.text) ? previous : undefined;
        const before=awardLine?.start ?? first.start;
        const passages:RefundPassage[]=[];
        let current=row;
        const orderItem=orderStart.exec(first.text)?.[1] ?? (awardLine ? orderStart.exec(awardLine.text)?.[1] : undefined);
        let currentOrderItem=orderItem ? Number(orderItem) : undefined;
        const nextOrderItem=(value:string)=>{
            const line=withoutLeadingCitations(value);
            const number=orderStart.exec(line);
            if(!number || currentOrderItem===undefined || Number(number[1])!==currentOrderItem+1)return false;
            const firstSentence=refundSentences(line.slice(number[0].length))[0]?.text;
            return Boolean(firstSentence
                && !/\b(?:refund\w*|offsets?|overpayments?|civil court|collection of (?:the|this) (?:award|amount|balance))\b/i.test(firstSentence)
                && !/^(?:however|except|unless|subject to|notwithstanding|provided that)\b/i.test(firstSentence));
        };
        let closed=false;
        for (let index=rowIndex; index<Math.min(order.length,rowIndex+4); index++) {
            const piece=order[index]!;
            const resume=index===rowIndex ? 0 : continuationOffset(current,piece);
            if(resume===undefined)break;
            current=piece;
            const body=compact(piece.chunkText);
            const checks=assistantOwnExcerpt(piece.chunkText,citation,true);
            const sequence=index===rowIndex ? sentences.slice(start) : refundSentences(body.slice(resume));
            const from=index===rowIndex ? before : resume;
            const run=sequence.findIndex(({text},offset)=>{
                const part=refundPart(text);
                if(!part || !checks(text))return true;
                const marker=orderStart.exec(withoutLeadingCitations(text));
                if(marker && !(index===rowIndex && offset===0)) {
                    const number=Number(marker[1]);
                    if(part==='directive' || (currentOrderItem!==undefined && number!==currentOrderItem+1))return true;
                    currentOrderItem=number;
                }
                return false;
            });
            const selected=run<0 ? sequence : sequence.slice(0,run);
            if(!selected.length) {
                closed=nextOrderItem(body.slice(resume));
                break;
            }
            if(index===rowIndex+3)break;
            const end=resume+selected.at(-1)!.end;
            const excerpt=body.slice(from,end);
            if(excerpt.length>1200 || !checks(excerpt) || !onlyOwnCitations(excerpt,citation))break;
            passages.push({row:piece,snippet:excerpt});
            if(run>=0) {
                closed=nextOrderItem(sequence[run]!.text);
                break;
            }
            // A chopped continuation cannot establish the full restrictions.
            const tail=withoutLeadingCitations(body.slice(end)).trim();
            if(tail) {
                const next=order[index+1];
                const nextOffset=next && continuationOffset(piece,next);
                // Native chunks may repeat the paragraph ending in a list number.
                // Verify the resumed paragraph before using it as a stopping boundary.
                if(/^\d+[.)]$/.test(tail) && next && nextOffset!==undefined)
                    closed=nextOrderItem(`${tail} ${compact(next.chunkText).slice(nextOffset)}`);
                break;
            }
            if(piece.isLastOriginalChunk===1) {
                closed=true;
                break;
            }
        }
        if(!closed)continue;
        if(!awardLine && !directive && orderItem && passages.length) {
            // A numbered award that immediately precedes the numbered refund
            // item can supply the amount. Individual component lines cannot.
            const prefix=Number(orderItem)-1;
            const matching=order.slice(0,rowIndex).flatMap(previous=>{
                if(previous.sectionLabel!==row.sectionLabel) return [];
                const snippet=compact(previous.chunkText).split(/(?<!\d):(?=\s|$)/u)[0] ?? '';
                return orderStart.exec(snippet)?.[1]===String(prefix) && award.test(snippet)
                    && /\bfor rent reductions?\b/i.test(snippet)
                    && assistantOwnExcerpt(previous.chunkText,citation,true)(snippet) && onlyOwnCitations(snippet,citation)
                    ? [{row:previous,snippet}] : [];
            });
            if(matching.length===1) {
                const amount=matching[0]!;
                const terminator=compact(amount.row.chunkText).charAt(amount.snippet.length);
                const exact=terminator===':' ? amount.snippet+terminator : amount.snippet;
                if(exact.length<=1200)passages.unshift({...amount,snippet:exact});
            }
        }
        if(passages.length)bundles.push(passages);
    }
    const unique=[...new Map(bundles.map(bundle=>[bundle.map(item=>item.snippet).join(' '),bundle])).values()];
    return unique.length===1 ? unique[0]! : [];
}

const unlawfulIncrease=/\b(?:the|this|that|such)\s+(?:(?:monthly|annual|challenged|subject|purported)\s+){0,3}rent increase\b[^!?]{0,160}\b(?:is|was)\s+(?:hereby\s+)?(?:unlawful|illegal|invalid|null and void|void|not (?:lawful|authorized))\b/i;
const reasonMarker=/\b(?:because(?: of)?|since(?= (?:the|this|that|there|it|no|a|an)\b)|due to|on the ground that|as a result of)\s+[^.!?]{7,}/i;
const appliedAuthority=/\b(?:not (?:authorized|permitted|allowed) by|invalid under|void under)\s+(?:the\s+)?(?:rules?\b|rent ordinance\b|ordinance\b|civil code\b|section\b|regulations?\b)/i;
const monthDay='(?:January|February|March|April|May|June|July|August|September|October|November|December) \\d{1,2},? \\d{4}';
const effectiveDate=new RegExp('\\beffective (?:on )?('+monthDay+')\\b','i');
const overpaymentStart=new RegExp('\\b(?:rent overpayments?|overpaid rent|(?:rent|amounts?) paid in excess)\\b(?:[^.!?]|\\.(?=\\d)){0,90}\\b(?:from|since|beginning(?: on)?|starting(?: on)?) ('+monthDay+')\\b','i');
const overpayment=/\b(?:rent overpayments?|overpaid rent|(?:rent|amounts?) paid in excess)\b/i;
const unlawfulIncreaseLink=/\b(?:unlawful|illegal|invalid|void) rent increase\b|\brent increase\b[^.!?]{0,60}\b(?:was|is|found) (?:unlawful|illegal|invalid|null and void|void|not lawful)\b/i;
const refundBase=/\bpaid in excess of (?:the )?(?:(?:lawful (?:base )?|base )rent of )?(\$[\d,]+(?:\.\d{2})?)\b/i;
const rentIncreasedFrom=/\brent increase from (\$[\d,]+(?:\.\d{2})?) to \$\d/i;
const increaseAmount=/\brent increase (?:of|by) (\$[\d,]+(?:\.\d{2})?)\b/i;
const unit=/\b(?:unit|apartment|apt\.?)(?:\s*#\s*|\s+)([a-z]*\d+[a-z0-9]*(?:-[a-z0-9]+)?|[a-z]{1,4}(?:-\d+[a-z0-9]*)?)(?=$|[\s,.;:)])/gi;

function unitsNamed(text:string) {
    return new Set([...text.matchAll(unit)].flatMap(([label,identifier])=>{
        if(!identifier)return [];
        // Exclude ordinary phrases such as "an apartment in the building".
        return /\d|#/u.test(label) || /^[A-Z]{1,4}$/u.test(identifier) || /^[b-hj-z]$/u.test(identifier)
            ? [identifier.toLowerCase()] : [];
    }));
}

function tiesReasonToRefund(reason:string,operative:string,singleRuling:boolean) {
    const rulingUnits=unitsNamed(reason);
    const remedyUnits=unitsNamed(operative);
    if(rulingUnits.size>1 || remedyUnits.size>1 || (rulingUnits.size && remedyUnits.size && [...rulingUnits].some(value=>!remedyUnits.has(value))))return false;

    const normalize=(value:string | undefined)=>value?.replaceAll(',','').replace(/\.00$/u,'').replace(/ 0(?=[1-9] )/u,' ').toLowerCase();
    const anchors=[
        [effectiveDate.exec(reason)?.[1], (effectiveDate.exec(operative) ?? overpaymentStart.exec(operative))?.[1]],
        [rentIncreasedFrom.exec(reason)?.[1], refundBase.exec(operative)?.[1]],
        [increaseAmount.exec(reason)?.[1], increaseAmount.exec(operative)?.[1]]
    ].filter(([a,b])=>a && b);
    if(anchors.some(([a,b])=>normalize(a)!==normalize(b)))return false;
    return anchors.length>0 || (singleRuling && unlawfulIncreaseLink.test(operative));
}

export function unlawfulIncreaseRefundPassages(rows:RefundSourceRow[],citation:string,question=''):RefundPassage[] {
    const remedy=refundOrderPassages(rows,citation);
    if(!remedy.length)return [];
    const operative=refundSentences(remedy[0]!.snippet).find(({text})=>
        (award.test(text) || refundPart(text)==='directive') && (overpayment.test(text) || unlawfulIncreaseLink.test(text)));
    if(!operative)return [];
    const rulings=rows.flatMap(row=>{
        if(row.documentId!==remedy[0]!.row.documentId)return [];
        if(row.orderRank===undefined || row.orderRank>=999999 ||
            (!isAssistantOrderSection(row.sectionLabel) && !isConclusionsLikeSectionLabel(row.sectionLabel)))return [];
        const own=assistantOwnExcerpt(row.chunkText,citation,isAssistantOrderSection(row.sectionLabel));
        // Split at the source paragraph break before stripping trailing legal citations.
        // Overlapping chunks can otherwise attach the next paragraph number to the same ruling.
        return row.chunkText.split(/\n{2,}/u).flatMap(paragraph=>refundSentences(compact(paragraph))).flatMap(({text})=>{
            const snippet=withoutLeadingCitations(text);
            if(snippet.length>1200 || !unlawfulIncrease.test(snippet) ||
                assistantGeneralProvision(snippet) || assistantPartyRequest(snippet) ||
                /^(?:\d+[.)]\s*)?(?:if|unless|when|whenever|in the event)\b/i.test(snippet) || !own(snippet) ||
                !onlyOwnCitations(snippet,citation))return [];
            return [{row,snippet}];
        });
    });
    const unique=[...new Map(rulings.map(ruling=>[ruling.snippet.replace(orderStart,''),ruling])).values()];
    const issues=refundIssueTerms(question).map(tokenSurfaceVariants);
    const reasons=unique.filter(({snippet})=>{
        if(!(reasonMarker.test(snippet) || appliedAuthority.test(snippet)) || !tiesReasonToRefund(snippet,operative.text,unique.length===1))return false;
        const normalizedText=normalize(snippet);
        return issues.every(variants=>variants.some(term=>containsWholeWord(normalizedText,term,{normalizedText})));
    });
    if(reasons.length!==1)return [];
    return [reasons[0]!,...remedy];
}
