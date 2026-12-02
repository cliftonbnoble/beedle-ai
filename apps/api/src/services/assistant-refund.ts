import { completeAssistantSentences, isAssistantOrderSection } from './assistant-evidence';
import { assistantCaseCitations, withoutAssistantCaseCitations } from './assistant-retrieval-plan';
import { assistantOwnExcerpt } from './assistant-provenance';
import type { ChunkRow } from './search-types';

export function asksFocusedRefundOrder(question: string, documentIds: string[] | undefined) {
    if(documentIds?.length!==1)return false;
    if(assistantCaseCitations(question).length===1 && /^\s*(?:what|how much) (?:was|is) (?:the )?refund (?:in|for)\s*(?:(?:case|decision)\s*)?[?.!]*$/i
        .test(withoutAssistantCaseCitations(question)))return false;
    return /\b(?:refunds?|refunded|rent offsets?|offset (?:it|the amount|(?:future )?rents?))\b/i.test(question)
        || /\b(?:collect|repay(?:ment)?)\b[^.!?]{0,45}\b(?:overpaid rent|rent overpayments?|(?:refund|unpaid) balance)\b/i.test(question);
}

const compact=(text:string)=>text.replace(/\s+/gu,' ').trim();
const withoutLeadingCitations=(text:string)=>text.replace(/^\s*(?:\[[^\]]+\]\s*)+/u,'');
const refundSentences=(text:string)=>completeAssistantSentences(text.replace(/\s+(?:\[[^\]]+\]\s*)+$/u,''));
const directRefund=/\b(?:landlord|owner|respondent)[^.!?]{0,90}\b(?:shall|must|is ordered to) refund\b/i;
const missedRefund=/\bif\b[^.!?]{0,75}\b(?:does not|fails to|has not)\s+refund\b/i;
const offset=/\boffset\b[^.!?]{0,120}\b(?:future rents?|rent payments?)\b/i;
const civil=/\b(?:action|sue)\b[^.!?]{0,55}\bcivil court\b/i;
const stay=/\b(?:if|when)\b[^.!?]{0,100}\btimely appeal\b[^.!?]{0,150}\b(?:may not|shall not|cannot)\b/i;
const pendingRent=/\b(?:rent|rent reduction)\b.{0,100}\bshall remain in effect pending\b[^.!?]*\bappeal\b/i;
const award=/^(?:\d+[.)]\s*)?The (?:landlord|owner|respondent)(?: respondent)? is liable (?:to the tenant )?for (?:the sum of )?\$[\d,.]+\b/i;
const orderStart=/^\s*(\d+)[.)]\s+/;
const endAnchor=/^(.*)-p(\d+)$/;

export function isRefundOrderLead(row:ChunkRow) {
    return isAssistantOrderSection(row.sectionLabel) && row.orderRank!==undefined && row.orderRank<999999
        && (missedRefund.test(compact(row.chunkText)) || directRefund.test(compact(row.chunkText)));
}

export type RefundSourceRow=ChunkRow & { isLastOriginalChunk?: number };

type RefundPassage={row:ChunkRow;snippet:string};

function adjacent(a:ChunkRow,b:ChunkRow) {
    const end=endAnchor.exec(a.paragraphAnchorEnd ?? a.paragraphAnchor);
    const start=endAnchor.exec(b.paragraphAnchor);
    return Boolean(end && start && a.documentId===b.documentId && a.sectionLabel===b.sectionLabel
        && a.orderRank!==undefined && a.orderRank+1===b.orderRank && end[1]===start[1] && Number(end[2])+1===Number(start[2]));
}

function refundPart(text:string) {
    // An inline ordinance citation can precede the next complete sentence.
    const words=withoutLeadingCitations(text);
    if (directRefund.test(words) && !/^(?:if|unless)\b/i.test(words))return 'directive';
    if (missedRefund.test(words) && offset.test(words))return 'offset';
    if (stay.test(words) && (offset.test(words) || civil.test(words) || /\boffset any\b/i.test(words)))return 'stay';
    if (civil.test(words) && /^(?:alternatively[, ]|if\b)/i.test(words)
        && (missedRefund.test(words) || /\b(?:cannot|unable to) collect\b[^.!?]*\boffsets?\b/i.test(words)))return 'civil';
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
        const start=sentences.findIndex(({text})=>own(text) && (refundPart(text)==='directive' || refundPart(text)==='offset'));
        if(start<0)continue;
        const first=sentences[start]!;
        const directive=refundPart(first.text)==='directive';
        const awardLine=sentences[start-1];
        const before=awardLine && award.test(awardLine.text) && own(awardLine.text) ? awardLine.start : first.start;
        const passages:RefundPassage[]=[];
        let current=row;
        const orderItem=orderStart.exec(first.text)?.[1] ?? (awardLine ? orderStart.exec(awardLine.text)?.[1] : undefined);
        const nextOrderItem=(value:string)=>{
            const line=withoutLeadingCitations(value);
            const number=orderStart.exec(line);
            if(!number || !orderItem || Number(number[1])!==Number(orderItem)+1)return false;
            const firstSentence=refundSentences(line.slice(number[0].length))[0]?.text;
            return Boolean(firstSentence
                && !/\b(?:refund\w*|offsets?|overpayments?|civil court|collection of (?:the|this) (?:award|amount|balance))\b/i.test(firstSentence)
                && !/^(?:however|except|unless|subject to|notwithstanding|provided that)\b/i.test(firstSentence));
        };
        let closed=false;
        for (let index=rowIndex; index<Math.min(order.length,rowIndex+4); index++) {
            const piece=order[index]!;
            if(index>rowIndex && !adjacent(current,piece))break;
            current=piece;
            const body=compact(piece.chunkText);
            const checks=assistantOwnExcerpt(piece.chunkText,citation,true);
            const sequence=(index===rowIndex ? sentences.slice(start) : refundSentences(body));
            const from=index===rowIndex ? before : 0;
            const run=sequence.findIndex(({text},offset)=>(
                !(index===rowIndex && offset===0) && nextOrderItem(text)
            ) || !refundPart(text) || !checks(text));
            const selected=run<0 ? sequence : sequence.slice(0,run);
            if(!selected.length) {
                closed=nextOrderItem(body);
                break;
            }
            if(index===rowIndex+3)break;
            const end=selected.at(-1)!.end;
            const excerpt=body.slice(from,end);
            if(excerpt.length>1200 || !checks(excerpt))break;
            passages.push({row:piece,snippet:excerpt});
            if(run>=0) {
                closed=nextOrderItem(sequence[run]!.text);
                break;
            }
            // A chopped continuation cannot establish the full restrictions.
            if(withoutLeadingCitations(body.slice(end)).trim())break;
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
                    && assistantOwnExcerpt(previous.chunkText,citation,true)(snippet)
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
