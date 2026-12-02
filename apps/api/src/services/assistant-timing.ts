import type { AssistantChatResponse } from '@beedle/shared';
import { assistantEvidence, assistantPartyRequest, completeAssistantSentences, extractiveAssistantClaims, isAssistantOrderSection, type AssistantDecision } from './assistant-evidence';
import { asksAssistantDispositionComparison } from './assistant-comparison';
import { isConclusionsLikeSectionLabel } from './search-query-analysis';

type TimingIssue = 'notice_after_departure' | 'heat_after_restoration';

const departure = /\b(?:vacat\w*|mov(?:ed|es|ing|e) out|lef[t]|leav(?:e|ing))\b/i;
const rescission = /\brescind\w*\b|\brescission\b/i;
const heating = /\b(?:heat(?:ing|ers?)?|furnace|radiator)\b/i;
const repair = /\b(?:fix(?:ed|ing)?|repair\w*|restor\w*|install\w*|replac\w*)\b/i;
const ownerMoveIn = /\b(?:owner[ -]move[ -]in|omi)\b/i;
const recordedConstraints = /\b(?:notice of constraints?|recorded (?:notice|constraints?)|constraints? (?:be imposed|were recorded))\b/i;
const followingNotice = /\b(?:following|after) (?:the )?(?:service of (?:the )?)?(?:(?:owner[ -]move[ -]in|eviction) )?notice\b|\b(?:following|after) (?:the )?service\b/i;
const partyAccount = /\b(?:testified|alleged|contended|argued|asserted|claimed|according to (?:the )?(?:tenant|landlord|owner|petitioner|respondent))\b/i;
const calendarDate = /\b(?:January|February|March|April|May|June|July|August|September|October|November|December) \d{1,2}, \d{4}\b/gi;
const rentRelief = /\b(?:reduction in (?:base )?rent|rent reductions?|rent overpayments?)\b/i;

export function assistantTimingIssue(question: string): TimingIssue | undefined {
    if (asksAssistantDispositionComparison(question)
        || /\b(?:compare|contrast|versus)\b/i.test(question))return undefined;
    if (/\b(?:after|once|following)\b/i.test(question) && !/\bbefore\b/i.test(question)
        && /\beviction notices?\b/i.test(question) && /\b(?:owner[ -]move[ -]in|move[ -]in|omi|recorded constraints?)\b/i.test(question) && departure.test(question)
        && (rescission.test(question) || /\b(?:withdraw|withdrawal|revoke|cancel|take back)\b/i.test(question)))return 'notice_after_departure';
    if (heating.test(question) && repair.test(question) && rentRelief.test(question)
        && /\b(?:once|after|when|until|ongoing|still|continue[ds]?)\b/i.test(question))return 'heat_after_restoration';
}

function timingPart(issue: TimingIssue, text: string) {
    if (partyAccount.test(text))return;
    if (issue==='notice_after_departure') {
        if (rescission.test(text) && /\b(?:notice of constraints?|recorded (?:notice|constraints?))\b/i.test(text)
            && /\b(?:is|was|hereby)\s+(?:denied|granted)\b/i.test(text))return 'order';
        if (rescission.test(text) && /\bconstraints?\b/i.test(text) && /\b(?:only basis|only when|only if)\b/i.test(text)
            && departure.test(text) && /\beviction notice\b/i.test(text))return 'rule';
        if (departure.test(text) && rescission.test(text)
            && /\b(?:in fact|in this case|(?:request|petition)\b[^.!?]*\b(?:is|was)\s+(?:denied|granted))\b/i.test(text)
            && followingNotice.test(text) && !/\b(?:before|prior to)\b/i.test(text)
            && /\b(?:no basis|not entitled|denied|granted)\b/i.test(text))return 'application';
        return;
    }
    if (!heating.test(text) || !rentRelief.test(text) || assistantPartyRequest(text) || /\b(?:if|unless|might|would)\b/i.test(text))return;
    if (restoredHeatingObject(text) && /\b(?:no (?:ongoing )?(?:reduction|rent reduction)[^.!?]*\b(?:warranted|ordered)|shall continue[^.!?]*\buntil)\b/i.test(text))return 'application';
    if (restoredHeatingObject(text) && /\b(?:liable|awarded|granted|ordered)\b/i.test(text) && /\b(?:through|until)\b/i.test(text))return 'past';
}

function restoredHeatingObject(text: string) {
    const object='(heating system|wall heater|space heater|heater|furnace|radiator|heat)';
    const restored='(?:fixed|repaired|restored|installed|replaced)';
    const after=new RegExp(`\\b${object}\\s+(?:(?:is|was|were|has been|had been) )?${restored}\\b`,'i');
    const before=new RegExp(`\\b${restored} (?:the |a |an )?(?:new )?${object}\\b`,'i');
    return (after.exec(text)?.[1] ?? before.exec(text)?.[1])?.toLowerCase();
}

export function assistantTimingExcerpts(issue: TimingIssue, chunk: string, label: string, isOwn: (text: string) => boolean) {
    if (!isConclusionsLikeSectionLabel(label) && !isAssistantOrderSection(label))return [];
    return completeAssistantSentences(chunk.replace(/\s+/gu,' ').trim()).flatMap(sentence => {
        const part=timingPart(issue,sentence.text);
        return part && sentence.text.length>=20 && sentence.text.length<=1200 && isOwn(sentence.text)
            ? [{...sentence,part}] : [];
    });
}

export function assistantTimingClaims(issue: TimingIssue, decisions: AssistantDecision[]): AssistantChatResponse['claims'] {
    const evidence=assistantEvidence(decisions);
    const byDecision=new Map<string, typeof evidence>();
    for (const source of evidence) {
        if (!isConclusionsLikeSectionLabel(source.sectionLabel) && !isAssistantOrderSection(source.sectionLabel))continue;
        const excerpts=assistantTimingExcerpts(issue,source.text,source.sectionLabel,()=>true)
            .map(({text})=>({...source,text}));
        const existing=byDecision.get(source.documentId) ?? [];
        byDecision.set(source.documentId,[...existing,...excerpts]);
    }
    const candidates=[...byDecision.entries()].map(([documentId,passages])=>{
        const application=passages.find(source=>timingPart(issue,source.text)==='application');
        const companion=issue==='notice_after_departure'
            ? passages.find(source=>timingPart(issue,source.text)==='order' && application
                && /\bgranted\b/i.test(application.text)===/\bgranted\b/i.test(source.text))
                ?? passages.find(source=>timingPart(issue,source.text)==='rule')
            : passages.find(source=>timingPart(issue,source.text)==='past' && source.id===application?.id
                && restoredHeatingObject(source.text)===restoredHeatingObject(application.text)
                && Boolean(application.text.match(calendarDate)?.[0]
                    && source.text.match(calendarDate)?.at(-1)===application.text.match(calendarDate)?.[0]));
        const ownContext=issue!=='notice_after_departure' || Boolean(application && companion
            && evidence.some(source=>source.documentId===documentId
                && ownerMoveIn.test(source.text) && recordedConstraints.test(source.text)
                && !partyAccount.test(source.text)));
        return {application:ownContext ? application : undefined,companion};
    });
    const matching=candidates.filter(item=>item.application);
    const selected=matching.find(item=>item.companion) ?? matching[0];
    if (!selected?.application)return [];
    return [selected.application,selected.companion].flatMap((source,index)=>{
        if (!source)return [];
        const [claim]=extractiveAssistantClaims([source]);
        const original=evidence.find(item=>item.id===source.id)!;
        const start=original.text.indexOf(source.text);
        return [{...claim!,id:`C${index+1}`,evidence:[{...claim!.evidence[0]!,excerpt:original.text,start,end:start+source.text.length}]}];
    });
}
