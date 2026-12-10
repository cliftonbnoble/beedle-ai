import type { AssistantChatRequest, AssistantChatResponse, SearchRequest } from '@beedle/shared';
import { boundAssistantRetrievalQuery, assistantQuestionError } from '@beedle/shared';
import { canonicalizeJudgeName } from './judges';
import { normalizeFilterValue } from './legal-references';
import { RequestValidationError } from '../lib/http';
import { sha256Bytes } from '../lib/digests';
type Filters = SearchRequest['filters'];
type Previous = NonNullable<AssistantChatResponse['referenceContext']>;
export type AssistantRetrievalPlan = {
    query: string;
    queryTruncated: boolean;
    subjectQuery: string;
    filters: Filters;
    resolution: NonNullable<AssistantChatResponse['retrievalContext']>['resolution'];
    scopeChanged: boolean;
    clarification: string | null;
    preserveReferences: boolean;
};
const asciiLower = (value: string) => value.replace(/[A-Z]/g, char => char.toLowerCase());
const unique = (values: string[]) => [...new Set(values)].sort();
const same = (a: string[], b: string[], normalize: (value: string) => string) => JSON.stringify(unique(a.map(normalize))) === JSON.stringify(unique(b.map(normalize)));
export function prepareAssistantFilters(input: AssistantChatRequest, corpusMode: SearchRequest['corpusMode'] = 'trusted_only'): Filters {
    const chosen = { ...input.filters };
    const scopeCodes = [...(chosen.indexCodes || []), ...(chosen.indexCode ? [chosen.indexCode] : [])];
    const scopeJudges = [...(chosen.judgeNames || []), ...(chosen.judgeName ? [chosen.judgeName] : [])];
    const canonicalJudge = (name: string) => { const normalized = canonicalizeJudgeName(name); if (!normalized)
        throw new RequestValidationError('Judge filters must contain a name.'); return normalized; };
    if (input.indexCodes.length && scopeCodes.length && !same(input.indexCodes, scopeCodes, value => normalizeFilterValue('index_code', value)))
        throw new RequestValidationError('Conflicting index-code filters; supply one consistent scope.');
    if (input.judgeNames.length && scopeJudges.length && !same(input.judgeNames, scopeJudges, value => asciiLower(canonicalJudge(value))))
        throw new RequestValidationError('Conflicting judge filters; supply one consistent scope.');
    const codes = scopeCodes.length ? scopeCodes : input.indexCodes;
    const judges = scopeJudges.length ? scopeJudges : input.judgeNames;
    const documentIds = unique(chosen.documentIds || []);
    if (chosen.documentId && documentIds.length && !documentIds.includes(chosen.documentId))
        throw new RequestValidationError('The selected document conflicts with the selected document set.');
    if (chosen.documentId) {
        documentIds.splice(0, documentIds.length, chosen.documentId);
    }
    delete chosen.documentId;
    delete chosen.indexCode;
    delete chosen.judgeName;
    if (!codes.length && chosen.indexCodeOperator)
        throw new RequestValidationError('Choose index codes before choosing a code operator.');
    const filters: Filters = { ...chosen, approvedOnly: corpusMode === 'trusted_only', fileType: 'decision_docx' };
    if (codes.length) {
        filters.indexCodes = unique(codes);
        filters.indexCodeOperator = chosen.indexCodeOperator || 'and';
    }
    else
        delete filters.indexCodes;
    if (judges.length)
        filters.judgeNames = unique(judges.map(canonicalJudge));
    else
        delete filters.judgeNames;
    if (documentIds.length)
        filters.documentIds = documentIds;
    else
        delete filters.documentIds;
    if (filters.fromDate && filters.toDate && filters.fromDate > filters.toDate)
        throw new RequestValidationError('The start date must not follow the end date.');
    return filters;
}
export async function assistantScopeKey(filters: Filters) {
    const normalized = { ...filters, indexCodes: filters.indexCodes?.map(code => normalizeFilterValue('index_code', code)).sort(),
        judgeNames: filters.judgeNames?.map(asciiLower).sort() };
    const entries = Object.entries(normalized).filter(([, value]) => value !== undefined).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0);
    return sha256Bytes(new TextEncoder().encode(JSON.stringify({ version: 'assistant-scope-1', filters: Object.fromEntries(entries) })));
}
// Local decision identifiers are more specific than ordinary lexical terms.
const assistantCaseCitationPattern = /\b(?:[LT]\d{5,9}|M\d{3}-\d{2}[A-Z]?)(?:-[A-Z][A-Z0-9]*)*(?:\/[A-Z][A-Z0-9]*)?\b/gi;
export function assistantCaseCitations(question: string) {
    return [...new Set((question.match(assistantCaseCitationPattern) ?? []).map(value => value.toUpperCase()))];
}

export function withoutAssistantCaseCitations(question: string) {
    return question.replace(assistantCaseCitationPattern, ' ');
}

function explicitAssistantTopic(question: string) {
    const compact = question.replace(/\s+/g, ' ').trim();
    const corpusQuestion = compact.match(/^(?:what\s+)?(?:have we(?: ever)?|did we|do we|has the board(?: ever)?|did the board|has an alj)\s+(?:granted or denied|granted|denied|found|addressed|considered|seen|decided|decide|say|said)?\s*(?:any\s+)?(?:petitions?|cases?|decisions?|claims?|requests?|reductions?)?\s*(?:involving|about|for|on|where|with)\s+(.+?)[?.!]*$/i);
    const caseQuestion = compact.match(/^(?:are there|were there|have there been|(?:(?:can|could|would) you\s+)?(?:show me|give(?: me)?|find)|which|what)\s+(?:(?:any|some|an?)\s+)?(?:(?:more|other|additional|published)\s+)*(?:cases?|decisions?|examples?|rulings?)\s+(?:involving|about|of|on|concerning|where|in which)\s+(.+?)[?.!]*$/i);
    const impersonalQuestion = compact.match(/^(?:(?:when|why|how)\s+)?(?:is|was) it\s+(?:legal|possible|permissible|necessary|required|reasonable|appropriate|lawful)\s+to\s+(.+?)[?.!]*$/i);
    const resultQuestion = compact.match(/^(?:what|which)\s+(?:(?:kinds?|types?) of\s+)?(.+?)\s+(?:have\s+)?(?:led to|resulted in|qualified for)\s+(?:(?:a|an|the)\s+)?(?:rent\s+)?(?:reductions?|awards?|refunds?|relief)[?.!]*$/i);
    return (corpusQuestion ?? caseQuestion ?? impersonalQuestion)?.[1] ?? resultQuestion?.[1]?.replace(/\s+(?:issues|problems)$/i,'');
}

export function assistantSubjectQuery(question: string) {
    const compact = question.replace(/\s+/g, ' ').trim();
    const bounded = boundAssistantRetrievalQuery(explicitAssistantTopic(compact) || compact);
    if (assistantQuestionError(bounded.query))
        throw new RequestValidationError('Add a specific issue with at least three letters or numbers for retrieval.');
    return bounded;
}

export function assistantUnitScheduleFollowup(question:string) {
    const subject='(?:the|this|that) (?:rent )?increase(?: notices?)?';
    const unit='(?:for|in) (?:unit|apartment) #?\\d+[a-z]?';
    const effective='(?:take effect|become effective|effective)';
    const ask='(?:when|(?:on )?what date) (?:did|does|was|is)';
    return new RegExp(`^${ask} ${subject} (?:${effective} ${unit}|${unit} ${effective})[?.!]*$`, 'i').test(question.replace(/\s+/g,' ').trim());
}

export function assistantRefundNonpaymentFollowup(question:string) {
    return /^(?:what (?:happens|happened) )?(?:what )?if (?:the )?(?:landlords?|owners?|respondents?|they) (?:did not|do not|does not|didn['’]t|don['’]t|doesn['’]t|fail(?:ed|s)? to) (?:pay|refund)(?: (?:it|the (?:refund|balance|amount)|anything))?[?.!]*$/i
        .test(question.replace(/\s+/gu,' ').trim());
}

export function assistantAsksForRefund(question:string) {
    return /\b(?:refund(?:s|ed|ing)?|(?:rent )?overpayments?|overpaid rent|pay(?:s|ing)? (?:it|them|the money|the rent|the excess) back|paid (?:it|them|the money|the rent|the excess) back)\b/i.test(question)
        || /\b(?:landlords?|owners?|respondents?)\b[^.!?]{0,55}\brepay(?:s|ing|ment)?(?=\s+(?:it|them|the tenants?|the petitioners?|the excess|the rent|the money)\b|\s*[?.!]*$)/i.test(question);
}

export function assistantRefundAntecedent(previousQuestion:string|undefined,subject:string) {
    return assistantAsksForRefund(previousQuestion ?? subject);
}

// "If the landlord appealed it, what happened?": the question opens with what a named party did to "it"
// or "them", so nothing in the question can be what the pronoun stands for. It points at the earlier answer.
const assistantParty = '(?:landlords?|owners?|tenants?|petitioners?|respondents?|property managers?|subtenants?|occupants?|residents?|parties|board|judge|alj|hearing officer)';
const assistantPastVerb = '(?:[a-z]+ed|paid|sent|gave|made|took|withdrew|withheld|brought|sought|lost|won|left|kept|sold|bought|built|got|did|wrote|found|held|broke|began)';
const pastEventPronounPattern = new RegExp(
    `^(?:(?:and|but|so)\\s+)?(?:if|when|after|once|since|because|before)\\s+the\\s+${assistantParty}\\s+(?:(?:had|has|have|never|ever|later|then|also|already)\\s+)*${assistantPastVerb}\\s+(it|them)\\b`, 'i');
// "And the 2 cases you mentioned?" names the decisions already listed, with or without their number.
const mentionedCasesPattern = /\b(?:the|those|these)\s+(?:(two|three|four|five|six|seven|eight|[2-8])\s+)?(?:cases|decisions|examples|rulings)\s+(?:(?:that|which)\s+)?(?:you|we)\s+(?:(?:just|already)\s+)?(?:mentioned|cited|listed|found|showed|described|discussed|referenced|named|gave|quoted|summarized)\b/i;
const cardinalWords = ['two', 'three', 'four', 'five', 'six', 'seven', 'eight'];

export function resolveAssistantRetrieval(question: string, filters: Filters, scopeKey: string, previous?: Previous, previousQuestion?: string): AssistantRetrievalPlan {
    const selected = filters.documentIds || [];
    const scopeChanged = Boolean(previous && previous.scopeKey !== scopeKey);
    const refs = previous?.referenceDocumentIds || [];
    let historySubject = '';
    if (previousQuestion) {
        try {
            historySubject = assistantSubjectQuery(previousQuestion).query;
        }
        catch { /* Unusable older questions cannot supply an antecedent. */ }
    }
    const subject = previous?.subjectQuery || historySubject;
    const base = { subjectQuery: subject, filters, scopeChanged, preserveReferences: false };
    const clarify = (message: string): AssistantRetrievalPlan => ({ ...base, query: '', queryTruncated: false, resolution: 'clarification', clarification: message });
    const ordinal = question.match(/\b(first|second|third|fourth|fifth|sixth|seventh|eighth|last|[1-8](?:st|nd|rd|th))\s+(?:cases?|decisions?|examples?|one)\b/i)
        || question.match(/\b(?:case|decision|example)\s*(?:number\s*)?#?\s*([1-8])\b/i)
        || question.match(/^(?:(?:what|how)\s+about\s+)?(?:the\s+)?(first|second|third|fourth|fifth|sixth|seventh|eighth|last|[1-8](?:st|nd|rd|th)?)\s*[?.!]*$/i)
        || question.match(/^(?:(?:what|how)\s+about\s+)?(?:#|number\s*)([1-8])\s*[?.!]*$/i);
    const ordinalWords = question.match(/\b(?:first|second|third|fourth|fifth|sixth|seventh|eighth|last|[1-8](?:st|nd|rd|th))\b/gi) || [];
    const caseNumbers = [...question.matchAll(/\b(?:case|decision|example)\s*(?:number\s*)?#?\s*([1-8])\b/gi)].map(match => match[1]);
    const ordinalNames = ['first', 'second', 'third', 'fourth', 'fifth', 'sixth', 'seventh', 'eighth'];
    const ordinalNumber = (word: string) => word.toLowerCase() === 'last' ? refs.length : /^[1-8]/.test(word) ? Number(word[0]) : ordinalNames.indexOf(word.toLowerCase()) + 1;
    if (ordinal && new Set([...ordinalWords.map(ordinalNumber), ...caseNumbers.map(Number)]).size > 1)
        return clarify('Select the intended decisions explicitly to compare multiple numbered cases.');
    const explicitTopic = explicitAssistantTopic(question);
    const unitFollowup = assistantUnitScheduleFollowup(question);
    const refundFollowup = (assistantRefundNonpaymentFollowup(question) && (assistantAsksForRefund(question) || assistantRefundAntecedent(previousQuestion,subject)))
        || (/\b(?:this|that) (?:rent )?increase\b/i.test(question) && assistantAsksForRefund(question));
    const standaloneHypothetical =
        /\b(?:what happens (?:if|when)|if|when)\s+(?:a|an|the)?\s*(?:landlords?|owners?|tenants?|petitioners?|respondents?|property managers?|subtenants?|occupants?|residents?|buildings?|units?|leases?)\b/i.test(question)
        || /^(?:can|could|may|must|should|does|do|when (?:can|do|does|is)|how (?:does|do|can))\s+(?:a|an)\s+(?:landlords?|owners?|tenants?|subtenants?|occupants?|property managers?)\b/i.test(question);
    const impersonalIt =
        /\b(?:is|was|would|does|can)\s+it\s+(?:legal|lawful|possible|permissible|necessary|required|reasonable|appropriate|true|allowed|fair|valid)\s+to\b/i.test(question)
        || /\b(?:how long does it take|what does it (?:take|mean))\b/i.test(question)
        || (/\b(?:a|an)\s+[a-z]{3,}\b[\s\S]*\b(?:fix|repair|remediate|clean|replace|remove|restore|cure|remedy|report|ignore|pay|withhold|pass|sign|renew|terminate|cancel|evict|disclose|deliver|serve|file|mail|post)\s+it\b/i.test(question));
    const pluralNounBeforeThem = /\b(?:tenants|landlords|owners|petitioners|respondents|occupants|residents|subtenants|neighbors|guests|children|pets|repairs|leaks|windows|pipes|notices|fees|costs|expenses|increases|reductions|passthroughs|violations|conditions|services|utilities|units|rooms|locks|rats|mice|roaches|pests|packages|rules|ordinances|clauses|charges|deposits|improvements)\b[\s\S]*\bthem\b/i.test(question);
    const explicitSingularDeictic = /\b(?:this case|that case|the case|this decision|that decision)\b/i.test(question);
    const pastEventPronoun = question.trim().match(pastEventPronounPattern)?.[1]?.toLowerCase();
    const contextualItFollowup =
        !explicitTopic
        && (pastEventPronoun === 'it' || (!standaloneHypothetical && !impersonalIt))
        && /\b(?:it|its)\b/i.test(question)
        && question.split(/\s+/).length <= 12;
    const singular = unitFollowup || refundFollowup || explicitSingularDeictic || contextualItFollowup;
    const mentionedCases = question.match(mentionedCasesPattern);
    const mentionedCaseWord = mentionedCases?.[1]?.toLowerCase();
    const mentionedCaseCount = !mentionedCaseWord ? undefined : cardinalWords.includes(mentionedCaseWord) ? cardinalWords.indexOf(mentionedCaseWord) + 2 : Number(mentionedCaseWord);
    const explicitPluralDeictic = /\b(?:both cases|both decisions|these cases|those cases|these decisions|those decisions)\b/i.test(question) || Boolean(mentionedCases);
    const contextualThemFollowup =
        !explicitTopic
        && (pastEventPronoun === 'them' || (!standaloneHypothetical && !pluralNounBeforeThem))
        && /\bthem\b/i.test(question);
    const plural = explicitPluralDeictic || contextualThemFollowup;
    const generic = /^(?:why|how so|tell me more|more detail|continue|what happened next)[?.!\s]*$/i.test(question.trim());
    const more = (!explicitTopic || asciiLower(explicitTopic) === asciiLower(subject))
        && /\b(?:more|other|additional|another)\s+(?:cases?|decisions?|examples?)\b/i.test(question);
    let targets: string[] = [];
    let resolution: AssistantRetrievalPlan['resolution'] = 'standalone';
    if (ordinal) {
        const key = ordinal[1]!.toLowerCase();
        const index = ordinalNumber(key) - 1;
        const target = refs[index];
        if (!target)
            return clarify('Select a decision or restate the issue; that numbered case is not available in the previous reference list.');
        if (selected.length && !selected.includes(target))
            return clarify('That numbered case conflicts with the focused decisions. Clear or change the focus first.');
        if (scopeChanged && !selected.includes(target))
            return clarify('The filters changed. Select the case again or restate the question under the current filters.');
        targets = [target];
        resolution = 'ordinal';
    }
    else if (more) {
        if (selected.length)
            return clarify('Clear the focused decisions before searching for other cases.');
        if (!subject)
            return clarify('Restate the issue to search for other decisions.');
        resolution = 'more_cases';
    }
    else if (singular || generic || plural) {
        if (!previous && !selected.length && /^is it (?:legal|possible|permissible|necessary|true)\b/i.test(question)) {
            const bounded = assistantSubjectQuery(question);
            return { ...base, query: bounded.query, queryTruncated: bounded.truncated, subjectQuery: bounded.query, filters, resolution: 'standalone', clarification: null };
        }
        if (!subject)
            return clarify('Restate the issue or choose a decision so the follow-up has a clear subject.');
        if (selected.length) {
            if ((singular || generic) && selected.length !== 1)
                return clarify('Choose one focused decision or name its reference number.');
            if (plural && selected.length < 2)
                return clarify('Only one decision is focused; select the intended cases or restate the question.');
            targets = selected;
            resolution = 'selected_case';
        }
        else if (previous && !scopeChanged) {
            if (plural)
                targets = previous.activeDocumentIds.length > 1 ? previous.activeDocumentIds : refs;
            else if (previous.activeDocumentIds.length === 1 && (!unitFollowup || refs.length === 1))
                targets = previous.activeDocumentIds;
            else
                return clarify('Choose a decision or name its reference number; the follow-up could refer to more than one case.');
            if (!targets.length)
                return clarify('No earlier decision is available to resolve that reference. Restate the issue.');
            if (/\bboth\b/i.test(question) && targets.length !== 2)
                return clarify('Select the two intended decisions; the preceding reference list does not identify a pair.');
            resolution = plural ? 'previous_issue' : 'pronoun';
        }
        else
            return clarify(scopeChanged ? 'The filters changed. Select a case or restate the issue under the current filters.' : 'Select a case or restate the question; earlier answer text is not a reliable case identifier.');
    }
    if (resolution === 'standalone') {
        const bounded = assistantSubjectQuery(question);
        return { ...base, query: bounded.query, queryTruncated: bounded.truncated, subjectQuery: bounded.query, filters, resolution, clarification: null };
    }
    if (!subject)
        return clarify('Restate the issue for this case.');
    if (mentionedCaseCount && targets.length !== mentionedCaseCount)
        return clarify('Select the intended decisions; the preceding reference list does not identify that number of cases.');
    const residual = question.replace(mentionedCasesPattern, ' ').replace(/\b(?:first|second|third|fourth|fifth|sixth|seventh|eighth|last|[1-8](?:st|nd|rd|th)?|case|cases|decision|decisions|example|examples|one|it|its|this|that|these|those|them|both|what|how|why|about|the|did|does|was|is|and|also|tell|me|more|continue)\b/gi, ' ').replace(/\s+/g, ' ').trim();
    const bounded = boundAssistantRetrievalQuery(`${residual} ${subject}`);
    const effective = { ...filters, ...(targets.length ? { documentIds: unique(targets) } : {}) };
    return { ...base, query: bounded.query, queryTruncated: bounded.truncated, filters: effective, resolution, clarification: null,
        preserveReferences: Boolean(previous && !scopeChanged && targets.length && targets.every(id => refs.includes(id))) };
}
