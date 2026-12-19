import { asksFocusedRefundOrder, asksUnlawfulIncreaseRefund, isRefundOrderLead, refundOrderPassages, unlawfulIncreaseRefundPassages, type RefundSourceRow } from './assistant-refund';
import { assistantTimingExcerpts, assistantTimingIssue } from './assistant-timing';
import { asksMixedExpenseCertification, mixedExpenseFinding } from './assistant-expense-findings';
import { assistantOwnExcerpt } from './assistant-provenance';
import { assistantComparisonSide, comparisonBasisExcerpt, assistantOwnComparisonSide, assistantComparisonTopic, asksAssistantDispositionComparison } from './assistant-comparison';
import type { Env } from '../lib/types';
import type { SearchRequest } from '@beedle/shared';
import { type AssistantEvidence, assistantAdjudicatedOutcomes, assistantGeneralProvision, assistantPartyRequest, completeAssistantSentences, isAssistantOrderSection as isOrderSection, type AssistantDecision } from './assistant-evidence';
import { buildSearchScope, isConclusionsLikeSectionLabel, isFindingsLikeSectionLabel, keywordCandidateTerms, normalizeChunkTypeLabel } from './search-query-analysis';
import { indexedLexicalSearch } from './search-indexed-lexical';
import { fetchChunksByIds } from './search-fts';
import { containsWholeWord, meaningfulLexicalTokens, normalize, STOPWORD_TOKENS, tokenize, wholeQueryQuotedSpans } from './search-text';
import { tokenSurfaceVariants } from './search-concepts';
import { assistantCaseCitations, assistantUnitScheduleFollowup, withoutAssistantCaseCitations } from './assistant-retrieval-plan';
import { chooseSnippetForTargets } from './search-scoring';
import { asksConstructionExtensionRuling, constructionExtensionFinding, requestedExtensionOutcome } from './assistant-extension-findings';
import { corpusPartitionIndex, corpusPartitions } from './corpus-partitions';
import { mapPartitions } from './search-partitions';

async function assistantShards(env: Env, ids: string[]) {
    const layout = corpusPartitions(env);
    if (!layout) return [{ database: env.DB, ids }];
    const grouped = new Map<number, string[]>();
    for (const id of ids) {
        const index = await corpusPartitionIndex(id);
        const group = grouped.get(index) ?? [];
        group.push(id);
        grouped.set(index, group);
    }
    return Array.from(grouped, ([index, group]) => ({database: layout.partitions[index]!.database, ids: group}));
}
type CatalogCase = {id: string; citation: string; kind: 'corrected' | 'decision' | 'ancillary' | 'other'};

function selectCatalogCase(rows: CatalogCase[], [exact, ...aliases]: string[]) {
    const exactMatches = rows.filter(row => row.citation === exact);
    if (!aliases.length) return exactMatches.length === 1 ? exactMatches[0]! : null;
    const family = [...exactMatches, ...rows.filter(row => aliases.includes(row.citation))];
    if (family.length === 1) return family[0]!;
    // Only structured catalog labels can distinguish the full decision from
    // a secondary order or a stand-alone notice of technical corrections.
    if (family.every(row => row.kind !== 'other')) {
        const corrected = family.filter(row => row.kind === 'corrected');
        const decisions = corrected.length ? corrected : family.filter(row => row.kind === 'decision');
        if (decisions.length) return decisions.length === 1 ? decisions[0]! : null;
    }
    return exactMatches.length === 1 && exactMatches[0]!.kind !== 'ancillary' ? exactMatches[0]! : null;
}

export async function findAssistantCases(env: Env, request: SearchRequest, citations: string[]) {
    const { where, params } = buildSearchScope(request, request.corpusMode);
    const layout = corpusPartitions(env);
    const databases = layout?.partitions.map(part => part.database) ?? [env.DB];
    const spellings = citations.map(citation => {
        const bare = /^(?:[LT]\d{5,9}|M\d{3}-\d{2}[A-Z]?)$/.test(citation);
        return bare ? [citation, `${citation}-DECISION`, `${citation}-CORRECTED-DECISION`] : [citation];
    });
    const candidates = JSON.stringify([...new Set(spellings.flat())]);
    const results = (await mapPartitions(databases, async database =>
        (await database.prepare(`WITH catalog AS (
            SELECT d.id, upper(trim(d.citation)) AS citation, upper(trim(d.title)) AS title
            FROM documents d ${where}
            AND upper(trim(d.citation)) IN (SELECT value FROM json_each(?))
        ), families AS (
            SELECT *, CASE
                WHEN citation LIKE '%-CORRECTED-DECISION' THEN substr(citation, 1, length(citation) - length('-CORRECTED-DECISION'))
                WHEN citation LIKE '%-DECISION' THEN substr(citation, 1, length(citation) - length('-DECISION'))
                ELSE citation
            END AS base
            FROM catalog
        ), classified AS (
            SELECT id, citation, CASE
                WHEN citation = base || '-CORRECTED-DECISION' AND title = base || ' CORRECTED DECISION' THEN 'corrected'
                WHEN title = base || ' DECISION' THEN 'decision'
                WHEN title IN (base || ' POST-HEARING ORDER', base || ' DECISION TECH. CORR') THEN 'ancillary'
                ELSE 'other'
            END AS kind
            FROM families
        ), matches AS (
            SELECT *, row_number() OVER (PARTITION BY citation, kind ORDER BY id) AS match_rank
            FROM classified
        )
        SELECT id, citation, kind FROM matches WHERE match_rank <= 2`)
            .bind(...params, candidates).all<CatalogCase>()).results)).flat();
    const resolved = spellings.map(family => selectCatalogCase(results, family));
    if (resolved.some(row => !row)) return null;
    return [...new Map(resolved.flatMap(row => row ? [[row.id, row] as const] : [])).values()];
}

export async function eligibleAssistantCases(env: Env, request: SearchRequest, ids: string[]) {
    if (!ids.length)
        return [];
    const { where, params } = buildSearchScope(request, request.corpusMode);
    const groups = await assistantShards(env, ids);
    const results = await mapPartitions(groups, async group =>
        (await group.database.prepare(`SELECT d.id, d.citation FROM json_each(?) selected CROSS JOIN documents d ${where} AND d.id=selected.value ORDER BY d.id`)
            .bind(JSON.stringify(group.ids), ...params).all<{id: string; citation:string|null}>()).results);
    return results.flat();
}

const questionScaffolding = new Set([
    'another', 'case', 'cases', 'compare', 'concerning', 'conclude', 'concluded', 'decide', 'decided', 'decision', 'decisions', 'define', 'defined', 'defines',
    'definition', 'describe', 'detail', 'details',
    'discuss', 'discussed', 'else', 'examples', 'explain', 'facts', 'find', 'first', 'following', 'happen', 'happened',
    'hold', 'issue', 'issues', 'last', 'matter', 'more', 'next', 'other', 'related', 'report', 'say', 'said',
    'second', 'show', 'summary', 'summarize', 'tell', 'third', 'fourth', 'fifth', 'sixth', 'seventh', 'eighth', 'under'
]);

const calendarDate = /(?:Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|Jun(?:e)?|Jul(?:y)?|Aug(?:ust)?|Sep(?:tember)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)\.?\s+\d{1,2}(?:st|nd|rd|th)?,?\s+\d{4}|\d{4}-\d{1,2}-\d{1,2}|\d{1,2}[/-]\d{1,2}[/-]\d{2,4}/.source;
const filingObject = '(?:petition|appeal|application|complaint|motion)';
const filingObjectPattern = new RegExp(`\\b${filingObject}\\b`,'i');
const datedFiling = new RegExp([
    `\\bfiled(?:\\s+(?:the|an?|his|her|its|their)\\s+${filingObject})?(?:\\s+with\\s+the\\s+(?:board|clerk|agency))?\\s+(?:on\\s+)?(?:${calendarDate})\\b`,
    `\\bfiling\\s+date\\s*(?:was|:)\\s*(?:${calendarDate})\\b`,
    `\\bon\\s+(?:${calendarDate}),?\\s+(?:the\\s+)?(?:(?:tenant|landlord|owner|petitioner|appellant|respondent)\\s+filed|(?:an?\\s+)?${filingObject}\\s+was\\s+filed)\\b`
].join('|'), 'i');
const filingTopicScaffolding = new Set(['file','files','filed','filing','date','dates','exact','calendar','day','petition','appeal','application','complaint','motion']);
const dispositionQuestionWords = new Set(['actual','final','operative','ultimately','order','orders','ordered','decision','disposition','grant','granted','deny','denied','outcome','ruling','ruled','award','awarded','authorize','authorized','authorization']);

function filingQuestionObject(question:string) {
    if (!/\b(?:when|date)\b/i.test(question) || !/\bfil(?:ed?|ing)\b/i.test(question)) return null;
    return filingObjectPattern.exec(question)?.[0].toLowerCase() ?? '';
}

function matchesFilingDate(text:string,object:string) {
    return datedFiling.test(text) && (!object || containsWholeWord(normalize(text),object));
}

export function requestedAssistantDisposition(question:string,focused:boolean) {
    if(focused || asksAssistantDispositionComparison(question))return null;
    if(/\b(?:valid\s+(?:and|or|versus)\s+invalid|invalid\s+(?:and|or|versus)\s+valid|lawful\s+(?:and|or|versus)\s+unlawful|unlawful\s+(?:and|or|versus)\s+lawful)\b/i.test(question))return null;
    if(/\b(?:led to|resulted in|qualified for)\s+(?:(?:a|an|the)\s+)?(?:rent\s+)?(?:reductions?|awards?|refunds?|relief)\b/i.test(question)
        || /\b(?:has|have)\s+(?:the board|an alj|we)(?:\s+ever)?\s+(?:granted|awarded|approved)\b/i.test(question)
        || /\b(?:cases|decisions|examples|petitions)\s+(?:where|in which)\b[^.!?]{0,80}\b(?:granted|awarded|approved)\b/i.test(question))return 'favorable';
    if(/\b(?:cases?|decisions?|examples?|petitions?)\s+(?:where|in which|of)\b[^.!?]{0,100}\b(?:denied|dismissed|rejected|invalid|void|not (?:lawful|valid)|(?:cannot|could not|couldn['’]t) rescind)\b/i.test(question))return 'unfavorable';
    return null;
}

type RequestedDisposition = ReturnType<typeof requestedAssistantDisposition>;

function matchesRequestedDisposition(text:string,requested:RequestedDisposition|'comparison') {
    if(!requested)return true;
    const side=assistantComparisonSide(text);
    return requested==='comparison' ? Boolean(assistantOwnComparisonSide(text)) : side===requested;
}

export function assistantDecisionHasDisposition(decision:AssistantDecision,required:'favorable'|'unfavorable') {
    return [decision.primaryAuthorityPassage,decision.supportingFactPassage,decision.matchedPassage,...(decision.additionalPassages ?? [])]
        .some(passage => passage && completeAssistantSentences(passage.snippet).some(sentence => assistantOwnComparisonSide(sentence.text)===required));
}

function assistantEvidenceTopics(text:string,disposition:boolean,filing:string|null) {
    const topic = withoutAssistantCaseCitations(text).replace(/\b(?:san francisco )?rent board\b/gi,' ');
    return [...new Set(tokenize(topic))].filter(term => term.length>=3 && !STOPWORD_TOKENS.has(term) && !questionScaffolding.has(term)
        && (filing===null || !filingTopicScaffolding.has(term)) && (!disposition || !dispositionQuestionWords.has(term))).slice(0,8);
}

export function assistantBareCaseQuestion(question:string) {
    return assistantCaseCitations(question).length===1
        && /^(?:(?:case|decision)\s*)?[?.!]*$/i.test(withoutAssistantCaseCitations(question).trim());
}

export function asksOrderRequirements(request:string) {
    // Match the whole intent. A specific issue (for example, parking) must
    // still go through the topic filter rather than fetching the whole order.
    const text=request.toLowerCase().trim().replace(/[,.?!]+/g,' ').replace(/\s+/g,' ').trim()
        .replace(/^(?:(?:can|could|would) you )?(?:please )?/,'');
    return /^what did (?:the|this) (?:final )?order require(?: (?:and )?(?:were there )?(?:any )?conditions)?$/.test(text)
        || /^(?:explain|summari[sz]e) (?:the|this) (?:final )?order (?:and |including )(?:the |its |any )?conditions$/.test(text)
        || /^(?:were there (?:any )?conditions|what (?:are|were) the conditions) (?:on|of|in|for) (?:this|the) (?:final )?order$/.test(text);
}

function asksForWholeOrder(question:string,focused:boolean) {
    const request=question.trim().replace(/^(?:(?:can|could|would) you\s+)?(?:please\s+)?/i,'');
    // The focused "Explain the order" question asks for operative language.
    // An order may use "shall ... until" without saying "require" or
    // "conditions". Keep specific topics such as parking in the normal filter.
    if (focused && asksOrderRequirements(request)) return true;
    return focused && !assistantEvidenceTopics(request,true,null).length
        && (assistantBareCaseQuestion(request)
          || /\b(?:orders?|ordered|disposition|outcomes?|rulings?|summary|summarize)\b|^(?:tell me about\b|what (?:happened\b|did\b.*\bsay\b))/i.test(request));
}

function assistantPassageMatches(question:string,subject:string,focused:boolean,disposition:boolean,filing:string|null) {
    const topics = (text:string) => assistantEvidenceTopics(text,disposition,filing);
    const primary = topics(focused ? question : subject);
    const terms = (primary.length ? primary : topics(focused ? subject : question)).map(term => term==='repair'
        ? ['repair','repairs','repaired','unrepaired','repairing'] : tokenSurfaceVariants(term));
    const phrases = wholeQueryQuotedSpans(question);
    if (!focused && !phrases.length) phrases.push(...wholeQueryQuotedSpans(subject));
    const minimum = terms.length === 1 ? 1 : Math.max(2, Math.min(4, Math.ceil(terms.length * 0.6)));
    return (source:string) => {
        const normalizedText = normalize(source);
        const inPassage = (term: string) => containsWholeWord(normalizedText, term, {normalizedText});
        if (phrases.length) return phrases.every(inPassage);
        // Ranking can return a hit for one coincidental token in a longer question.
        // Require local coverage in the excerpt that will actually be presented.
        return terms.length ? terms.filter(variants => variants.some(inPassage)).length >= minimum : focused;
    };
}

// A monthly award and the clause ending it can appear under different
// headings. Keep the order first. Only carry a separate directive
// if the case, monthly sum and an explicit issue agree.
function monthlyAward(text:string) {
    const amounts=text.match(/\$[0-9][0-9,]*(?:\.[0-9]{2})?(?![\d.]\d)/g);
    if(amounts?.length!==1 || !/\b(?:monthly (?:base )?rent|per month)\b/i.test(text))return;
    if(!/\brent (?:is|shall (?:continue to )?be) reduced by \$\d/i.test(text))return;
    return amounts[0];
}

function endingClause(text:string) {
    return /^(?:the )?(?:tenants?[’']s? )?(?:base )?rent shall (?:continue to )?be reduced by \$[\d,]+(?:\.\d\d)? per month until \S/i.test(text)
        && completeAssistantSentences(text).at(0)?.text===text;
}

// Restrict automatic cross-section matches to one explicit shared subject.
// Generic words like "repairs", "services" and "unit" are not enough.
function awardIssue(text:string) {
    const issues=new Set(Array.from(text.toLowerCase().matchAll(
        /\b(heat|heating|heater|window|roof|plumbing|parking|faucet|elevator|laundry|carpet|door|lock|mold|pest|rodent|stove|oven|refrigerator|shower|toilet|balcony|stair|garage|intercom|mailbox|floor|ceiling|deck|storage|electricity|lighting|noise|hot water|water pressure)s?\b/g
    ),match=>match[1]!.replace(/^heat(?:er|ing)$/,'heat')));
    return issues.size===1 ? [...issues][0] : undefined;
}

function sameAwardIssue(award:string,directive:string) {
    const issue=awardIssue(award);
    return Boolean(issue && issue===awardIssue(directive.split(/\buntil\b/i)[1] ?? ''));
}

// Prefer two anchored excerpts over a model paraphrase that can lose
// either half of the remedy. Ambiguous or unrelated awards stay separate.
export function pairedOrderEvidence(evidence:AssistantEvidence[]) {
    const awards=evidence.filter(row=>dispositionRank(row.text,row.sectionLabel)===6 && monthlyAward(row.text));
    if(awards.length!==1)return [];
    const award=awards[0]!;
    const terms=evidence.filter(row=>row.documentId===award.documentId && row.chunkId!==award.chunkId &&
        endingClause(row.text) && monthlyAward(row.text)===monthlyAward(award.text) &&
        dispositionRank(row.text,row.sectionLabel)>=5);
    return terms.length===1 && sameAwardIssue(award.text,terms[0]!.text) ? [award,terms[0]!] : [];
}

export function relevantAssistantPassages(question: string, subject: string, focused: boolean, decisions: AssistantDecision[]) {
    const filing = filingQuestionObject(question);
    const requested = requestedAssistantDisposition(question,focused) ?? (!focused && asksAssistantDispositionComparison(question) ? 'comparison' : null);
    const scopedEntireOrder=asksForWholeOrder(question,focused);
    const disposition = scopedEntireOrder || Boolean(requested) || asksForDisposition(question);
    const onTopic=assistantPassageMatches(question,assistantComparisonTopic(question) ?? subject,focused,disposition,filing);
    const timingIssue=!focused ? assistantTimingIssue(question) : undefined;
    const qualifies = (passage: AssistantDecision['matchedPassage'], minimumOrderRank: number) => {
        if (!passage?.snippet) return false;
        if(timingIssue && assistantTimingExcerpts(timingIssue,passage.snippet,passage.sectionLabel,()=>true).length)return true;
        if (filing!==null && !matchesFilingDate(passage.snippet,filing)) return false;
        if(scopedEntireOrder)return dispositionRank(passage.snippet,passage.sectionLabel)>=minimumOrderRank;
        if (disposition && dispositionRank(passage.snippet,passage.sectionLabel)<0) return false;
        if (!requested)return onTopic(passage.snippet);
        // A favorable order for one issue cannot validate a denial of a different issue in the same decision.
        return completeAssistantSentences(passage.snippet).some(sentence =>
            matchesRequestedDisposition(sentence.text,requested) && onTopic(sentence.text));
    };
    return decisions.map(decision => {
        const passages=[decision.primaryAuthorityPassage,decision.supportingFactPassage,decision.matchedPassage,...(decision.additionalPassages ?? [])];
        const hasOperativeOrder=scopedEntireOrder && passages.some(passage =>
            passage && dispositionRank(passage.snippet,passage.sectionLabel)>=6);
        const checkConditions=hasOperativeOrder && asksOrderRequirements(question) && /\bconditions\b/i.test(question);
        const awards=new Map<string,string>();
        if(checkConditions) for(const p of passages){
            if(!p || !isOrderSection(p.sectionLabel) || dispositionRank(p.snippet,p.sectionLabel)<6)continue;
            if(monthlyAward(p.snippet))awards.set(JSON.stringify([p.chunkId,p.snippet]),p.snippet);
        }
        const award=awards.size===1 ? awards.values().next().value : undefined;
        const meetsEvidenceRequirements=(passage:AssistantDecision['matchedPassage']) => {
            if(qualifies(passage,hasOperativeOrder ? 6 : 2))return true;
            if(!passage?.quoteSource || !award || !endingClause(passage.snippet))return false;
            const amount=monthlyAward(passage.snippet);
            return Boolean(amount && monthlyAward(award)===amount && sameAwardIssue(award,passage.snippet) && qualifies(passage,5)
                && assistantOwnExcerpt(passage.quoteSource.chunkText,decision.citation,false)(passage.snippet));
        };
        const additionalPassages = decision.additionalPassages?.filter(meetsEvidenceRequirements);
        const authority = meetsEvidenceRequirements(decision.primaryAuthorityPassage) ? decision.primaryAuthorityPassage : undefined;
        const fact = meetsEvidenceRequirements(decision.supportingFactPassage) ? decision.supportingFactPassage : undefined;
        const matched = meetsEvidenceRequirements(decision.matchedPassage) ? decision.matchedPassage : undefined;
        const preferred = disposition ? [authority,fact,matched,...(additionalPassages ?? [])]
            .filter((passage): passage is NonNullable<typeof passage> => Boolean(passage))
            .sort((a,b) => dispositionRank(b.snippet,b.sectionLabel)-dispositionRank(a.snippet,a.sectionLabel))[0] : undefined;
        return {
            ...decision,
            primaryAuthorityPassage: preferred ?? authority,
            supportingFactPassage: fact,
            matchedPassage: matched,
            additionalPassages
        };
    }).filter(decision => decision.primaryAuthorityPassage || decision.supportingFactPassage ||
        decision.matchedPassage || decision.additionalPassages?.length);
}

export function assistantComparisonPassageMatches(question:string,subject:string,focused:boolean) {
    return assistantPassageMatches(question,assistantComparisonTopic(question) ?? subject,focused,true,null);
}

// Search snippets can stop in the middle of a finding. Recover its boundaries
// from the same retrieved chunk without another database query.
export function finishAssistantExcerpt(chunk:string,snippet:string) {
    return alignAssistantExcerpt(chunk,snippet) ?? snippet;
}

function alignAssistantExcerpt(chunk:string,snippet:string) {
    const text=chunk.replace(/\s+/g,' ').trim();
    const excerpt=snippet.replace(/^…+|…+$/g,'').replace(/\s+/g,' ').trim();
    const start=text.indexOf(excerpt);
    if(!excerpt || start<0 || text.indexOf(excerpt,start+1)>=0)return undefined;
    const sentences=completeAssistantSentences(text).filter(sentence => sentence.end>start && sentence.start<start+excerpt.length);
    if(!sentences.length)return undefined;
    const left=sentences[0]!.start;
    const right=sentences.at(-1)!.end;
    return right-left>=20 && right-left<=1200 ? text.slice(left,right) : undefined;
}

function asksForDisposition(question: string) {
    return /\b(?:decide[ds]?|hold(?:ing)?|held|ruled|rulings?|order(?:ed)?|grant(?:ed)?|den(?:y|ied)|dismiss(?:ed)?|award(?:ed)?|authoriz(?:e[ds]?|ation)|disposition|outcomes?)\b/i.test(question);
}

function asksTemporalYesNo(question:string) {
    const trimmed=question.trim();
    return /^(?:can|could|may|did|does|is|was)\b/i.test(trimmed) && /\b(?:after|before|once|following)\b/i.test(trimmed)
        && !/^(?:can|could|may) you (?:give|show|find|tell|list)\b|["“”„‟]/i.test(trimmed);
}

function extendCausalExcerpt(chunk:string,snippet:string,label:string,onTopic:(text:string)=>boolean,citation:string) {
    if((!isOrderSection(label) && !isConclusionsLikeSectionLabel(label)) || /\|[^|\n]+\|/.test(chunk))return snippet;
    const text=chunk.replace(/\s+/g,' ').trim();
    const start=text.indexOf(snippet);
    if(start<0 || text.indexOf(snippet,start+1)>=0)return snippet;
    const spans=completeAssistantSentences(text);
    const end=start+snippet.length;
    const last=spans.findIndex(span=>span.end===end && span.start>=start);
    const next=spans[last+1];
    // A short trailing sentence is currently attached to its previous quote. Extending it would regroup the existing quote.
    if(last<0 || spans[last]!.text.length<20 || !next || next.text.length<20 || next.end-start>1200
        || text.slice(end,next.start).trim() || !onTopic(snippet) || !onTopic(next.text))return snippet;
    if(!/\b(?:because|since|therefore|accordingly|due to|as a result|for that reason)\b/i.test(next.text)
        || /\b(?:if|unless|would|might|hypothetically|argued|alleged|testified|contended)\b/i.test(next.text))return snippet;
    const caseIds=new Set(assistantCaseCitations(citation));
    if(assistantCaseCitations(next.text).some(id=>!caseIds.has(id)))return snippet;
    const classified=next.text.replace(/\b(?:the )?(?:tenant|landlord|owner|petitioner|respondent)['’]s request\b/gi,'the application')
        .replace(/\b(is|was|are|were) (?:therefore|accordingly)\b/gi,'$1');
    return assistantAdjudicatedOutcomes(classified,isOrderSection(label)).size ? text.slice(start,next.end) : snippet;
}

function dispositionRank(text:string,label:string) {
    if (assistantAdjudicatedOutcomes(text,isOrderSection(label)).size) {
        if(isOrderSection(label))return 6;
        if(/\b(?:shall|must|is (?:liable|authorized|reduced)|is hereby)\b/i.test(text))return 5;
        return 4;
    }
    if (/\b(?:i|we|the (?:board|judge|alj|hearing officer))\s+(?:find|found|conclude[ds]?|determine[ds]?)\b/i.test(text) && !assistantPartyRequest(text)) return 3;
    if (assistantPartyRequest(text)) return -1;
    if (assistantGeneralProvision(text)) return -1;
    if (isOrderSection(label)) return 2;
    return Number(isFindingsLikeSectionLabel(label)||isConclusionsLikeSectionLabel(label));
}

function completePassage(chunk:string,snippet:string,terms:string[],disposition:boolean,label:string,filing:string|null,requested:RequestedDisposition|'comparison',wholeOrder:boolean,citation:string) {
    if(/\|[^|\n]+\|/.test(chunk) || (/^\s*table\b/i.test(label) && /(?:\$[\d.,]+\s*){3}/.test(chunk)))return undefined;
    const isOwnExcerpt=assistantOwnExcerpt(chunk,citation,isOrderSection(label));
    if(filing!==null) {
        const text=chunk.replace(/\s+/g,' ').trim();
        return completeAssistantSentences(text).find(sentence => sentence.text.length<=1200 && isOwnExcerpt(sentence.text) && matchesFilingDate(sentence.text,filing))?.text;
    }
    const aligned=alignAssistantExcerpt(chunk,snippet);
    const ownAligned=aligned && isOwnExcerpt(aligned) ? aligned : undefined;
    if(ownAligned && !disposition)return ownAligned;
    const text=chunk.replace(/\s+/g,' ').trim();
    const caseIds=new Set(assistantCaseCitations(citation));
    const sentences=completeAssistantSentences(text);
    const matches=sentences.flatMap((sentence,index) => {
            if(sentence.text.length<20 || sentence.text.length>1200 || !matchesRequestedDisposition(sentence.text,requested) || !isOwnExcerpt(sentence.text))return [];
            if(requested) {
                const earlier=sentences[index-1]?.text ?? '';
                const continuation=/^(?:additionally|also|further(?:more)?|in addition|that decision)\b/i.test(sentence.text);
                const attribution=continuation ? `${earlier} ${sentence.text}` : sentence.text;
                if(assistantCaseCitations(attribution).some(id => !caseIds.has(id))
                    && /\b(?:previous|prior|earlier|issued|decision|order)\b/i.test(attribution))return [];
                if(/\b(?:findings|conditions|claims|problems|issues) (?:noted|listed|described|stated|discussed) (?:above|earlier)\b/i.test(sentence.text))return [];
            }
            const normalized=normalize(sentence.text);
            return [{sentence,coverage:terms.filter(term => containsWholeWord(normalized,term,{normalizedText:normalized})).length,
                rank:disposition ? dispositionRank(sentence.text,label) : 0}];
        }).filter(candidate => (candidate.coverage || (wholeOrder && candidate.rank>=4)) && candidate.rank>=0)
        .sort((a,b) => b.rank-a.rank||b.coverage-a.coverage||a.sentence.start-b.sentence.start);
    const availableCoverage=matches.reduce((max,candidate) => Math.max(max,candidate.coverage),0);
    const best=matches.find(candidate => wholeOrder || candidate.coverage>=Math.min(2,availableCoverage));
    if(requested)return best?.sentence.text;
    if(wholeOrder && best && best.rank>=4)return best.sentence.text;
    if(ownAligned && best && (best.rank<3 || dispositionRank(ownAligned,label)>best.rank))return ownAligned;
    return best?.sentence.text ?? ownAligned;
}

export function assistantRentNoticeUnit(question: string) {
    if ((!/\brent increases?\b/i.test(question) && !assistantUnitScheduleFollowup(question)) || !/\b(?:when|date)\b/i.test(question) ||
        !/\b(?:effective|take effect|took effect)\b/i.test(question) ||
        /\b(?:pass[- ]?through|capital improvement|bond|annual|banked)\b/i.test(question)) return undefined;
    const units = new Set([...question.matchAll(/\b(?:unit|apartment)\s+#?(\d+[A-Z]?)\b/gi)]
        .map(match => match[1]!.toUpperCase()));
    return units.size === 1 ? units.values().next().value : undefined;
}

function unitDateClause(text: string, unit: string) {
    const dates = new Map<string, string>();
    const schedule = /\brent increase notices? (?:are|were|is|was|will be) effective (?:as follows:\s*)?/gi;
    const entry = /^((?:January|February|March|April|May|June|July|August|September|October|November|December) \d{1,2}, \d{4}) for units? (\#?\d+[A-Z]?(?:(?:,\s*(?:and )?| and )\#?\d+[A-Z]?)*)$/i;
    for (const start of text.matchAll(schedule)) {
        const tail = text.slice(start.index + start[0].length);
        // Require a real entry boundary. A clipped chunk can end mid-unit or mid-list.
        const entries = tail.split(/([;.!?])(?=\s|$)/);
        for (let index = 0; index + 1 < entries.length; index += 2) {
            const clause = entries[index]!.trim().replace(/^and\s+/i, '');
            const match = entry.exec(clause);
            if (match?.[2]?.toUpperCase().match(/\d+[A-Z]?/g)?.includes(unit))
                dates.set(match[1]!.toLowerCase(), clause);
            if (entries[index + 1] !== ';') break;
        }
    }
    return dates;
}

export async function addAssistantPassages(env: Env, request: SearchRequest, question: string, decisions: AssistantDecision[], noticeUnit?: string, refundContext=false) {
    if (!decisions.length)
        return decisions;
    const { where, params } = buildSearchScope(request, request.corpusMode);
    const mixedExpenses=asksMixedExpenseCertification(question,Boolean(request.filters.documentIds?.length));
    const extensionRuling = !mixedExpenses && !request.filters.documentIds?.length && asksConstructionExtensionRuling(question);
    const focus = meaningfulLexicalTokens(assistantComparisonTopic(question) ?? withoutAssistantCaseCitations(question)).filter(term => Array.from(term).length >= 3);
    const focused = Boolean(request.filters.documentIds?.length);
    const requested = requestedAssistantDisposition(question,focused) ?? (!focused && asksAssistantDispositionComparison(question) ? 'comparison' : null);
    const wholeOrder = asksForWholeOrder(question,focused);
    const disposition = wholeOrder || Boolean(requested) || asksForDisposition(question);
    const filing = filingQuestionObject(question);
    const refundOrder=asksFocusedRefundOrder(question,request.filters.documentIds,refundContext);
    const unlawfulRefund=asksUnlawfulIncreaseRefund(question,focused);
    const timingIssue=!mixedExpenses && !noticeUnit && !focused && !extensionRuling ? assistantTimingIssue(question) : undefined;
    const terms = mixedExpenses ? ['not certified','not allowed','certified capital improvement','maintenance','repair','seismic',...focus] : extensionRuling ? ['extension of time','time estimate','construction','rehabilitation','work','delay'] : wholeOrder ? ['order','shall','granted','denied','is liable','rent is reduced',
        'may increase','may collect','may charge','may impose','may apply','may offset',
        'not lawful','unlawful','is invalid','was invalid','is void','was void','rent increase',...focus]
        : focus.length ? focus : keywordCandidateTerms(request.query).filter(term => Array.from(term).length >= 3);
    if(refundOrder || unlawfulRefund)terms.push('refund','civil court','timely appeal','liable for the sum','offsets','pending any appeal');
    if(unlawfulRefund)terms.push('rent increase','rent overpayment','unlawful','not lawful','null and void');
    if(timingIssue==='notice_after_departure')terms.push('rescission','rescinded','constraints');
    const groups = await assistantShards(env, decisions.map(row => row.documentId));
    const partitioned = Boolean(corpusPartitions(env));
    const topicQuery=withoutAssistantCaseCitations(request.query).trim() || withoutAssistantCaseCitations(question);
    const causalTopic=!disposition && !noticeUnit && filing===null && asksTemporalYesNo(question)
        ? assistantPassageMatches(question,topicQuery,focused,disposition,filing) : undefined;
    const comparisonTopic=requested==='comparison' ? assistantComparisonPassageMatches(question,topicQuery,focused) : undefined;
    const targets=keywordCandidateTerms(topicQuery).filter(term => Array.from(term).length >= 3)
        .flatMap(term => term==='repair' ? ['repair','repairs','repaired','unrepaired','repairing'] : [term]);
    const rows = (await mapPartitions(groups, async group => {
        const shard = {...env, DB: group.database};
        const indexed = await indexedLexicalSearch(shard,where,params,terms.length ? terms : [request.query],96,group.ids,{
            includeParagraphEnd:true, allowActiveDocumentChunkSearch:refundOrder || unlawfulRefund
        });
        if(refundOrder || unlawfulRefund) {
            const leads=indexed.filter(isRefundOrderLead).slice(0,4);
            if(!leads.length)return indexed;
            const markers=leads.map(row=>({documentId:row.documentId,rank:row.orderRank}));
            const result=await shard.DB.prepare(`SELECT DISTINCT c.id AS chunkId,d.id AS documentId,
                c.section_label AS sectionLabel,c.paragraph_anchor AS paragraphAnchor,
                c.paragraph_anchor_end AS paragraphAnchorEnd,c.citation_anchor AS citationAnchor,
                c.chunk_text AS chunkText,c.chunk_order AS orderRank,
                NOT EXISTS(SELECT 1 FROM document_chunks later WHERE later.document_id=d.id
                    AND later.chunk_order>=c.chunk_order AND later.id<>c.id) AS isLastOriginalChunk
                FROM json_each(?) AS lead CROSS JOIN documents d CROSS JOIN document_chunks c
                ${where} AND d.id=json_extract(lead.value,'$.documentId') AND c.document_id=d.id
                AND c.chunk_order BETWEEN json_extract(lead.value,'$.rank') AND json_extract(lead.value,'$.rank')+3
                LIMIT 16`).bind(JSON.stringify(markers),...params).all<Pick<RefundSourceRow,'chunkId'|'documentId'|'sectionLabel'|'paragraphAnchor'|'paragraphAnchorEnd'|'citationAnchor'|'chunkText'|'orderRank'|'isLastOriginalChunk'>>();
            const known=new Set(indexed.map(row=>row.chunkId));
            const leadByDocument=new Map(leads.map(lead=>[lead.documentId,lead]));
            const finalChunks=new Set(result.results.filter(row=>row.isLastOriginalChunk===1).map(row=>row.chunkId));
            return [...indexed.map(row=>finalChunks.has(row.chunkId) ? {...row,isLastOriginalChunk:1} : row),
                ...result.results.filter(row=>!known.has(row.chunkId)).map(row=>({...(leadByDocument.get(row.documentId) ?? leads[0]!),...row}))];
        }
        if(!partitioned || noticeUnit)return indexed;
        const known = new Set(indexed.map(row => row.chunkId));
        const missing = [...new Set(decisions.filter(decision => group.ids.includes(decision.documentId))
            .flatMap(decision => [decision.primaryAuthorityPassage,decision.supportingFactPassage,decision.matchedPassage])
            .flatMap(passage => passage && !known.has(passage.chunkId) ? [passage.chunkId] : []))];
        return missing.length ? [...indexed,...await fetchChunksByIds(shard,missing,where,params,true)] : indexed;
    })).flat();
    return decisions.flatMap(decision => {
        const matchingRows = rows.filter(row => row.documentId === decision.documentId);
        const toPassage = (row: typeof rows[number], snippet: string) => ({
            chunkId: row.chunkId, snippet, sectionLabel: row.sectionLabel, sectionHeading: row.sectionLabel,
            citationAnchor: row.citationAnchor, paragraphAnchor: row.paragraphAnchor,
            chunkType: normalizeChunkTypeLabel(row.sectionLabel), score: row.lexicalRank || 0, quoteSource: row
        });
        if(unlawfulRefund) {
            const passages=unlawfulIncreaseRefundPassages(matchingRows,decision.citation,question);
            if(!passages.length)return [];
            const [reason,firstRemedy,...other] = passages.map(({row,snippet})=>toPassage(row,snippet));
            return [{...decision,primaryAuthorityPassage:reason,supportingFactPassage:firstRemedy,
                matchedPassage:undefined,additionalPassages:other}];
        }
        if(refundOrder) {
            const passages=refundOrderPassages(matchingRows,decision.citation);
            if(!passages.length)return [];
            return [{...decision,primaryAuthorityPassage:toPassage(passages[0]!.row,passages[0]!.snippet),
                supportingFactPassage:undefined,matchedPassage:undefined,
                additionalPassages:passages.slice(1).map(({row,snippet})=>toPassage(row,snippet))}];
        }
        if (extensionRuling) {
            const findings = matchingRows.flatMap(row => {
                env.SEARCH_WORK_BUDGET?.consume('scoringOperations');
                const finding = constructionExtensionFinding(row.chunkText, row.sectionLabel, decision.citation);
                return finding ? [{ ...finding, row }] : [];
            }).sort((a,b) => b.rank - a.rank || a.row.chunkId.localeCompare(b.row.chunkId));
            const requestedOutcome = requestedExtensionOutcome(question);
            const best = requestedOutcome ? findings.find(finding => finding.outcome === requestedOutcome) : findings[0];
            if (!best) return [];
            const other = findings.find(finding => finding.snippet !== best.snippet && finding.order !== best.order && (!requestedOutcome || !finding.outcome || finding.outcome === requestedOutcome));
            return [{ ...decision, primaryAuthorityPassage: toPassage(best.row, best.snippet),
                supportingFactPassage: undefined, matchedPassage: undefined,
                additionalPassages: other ? [toPassage(other.row, other.snippet)] : [] }];
        }
        if (noticeUnit) {
            const dates = new Map<string, NonNullable<AssistantDecision['matchedPassage']>>();
            for (const row of matchingRows.filter(row => isOrderSection(row.sectionLabel))) {
                const text = row.chunkText.replace(/\s+/g, ' ').trim();
                const isOwnExcerpt=assistantOwnExcerpt(row.chunkText,decision.citation,true);
                for (const [date, clause] of unitDateClause(text, noticeUnit)) {
                    if(isOwnExcerpt(clause))dates.set(date, toPassage(row, clause));
                }
            }
            // Historical findings and other notices cannot stand in for an
            // operative schedule. A conflict needs a narrower question.
            if (dates.size !== 1) return [];
            return [{ ...decision, primaryAuthorityPassage: dates.values().next().value,
                supportingFactPassage: undefined, matchedPassage: undefined, additionalPassages: [] }];
        }
        if(mixedExpenses) {
            const findings=matchingRows.flatMap(row=>{
                env.SEARCH_WORK_BUDGET?.consume('scoringOperations');
                const finding=mixedExpenseFinding(row.chunkText,row.sectionLabel,decision.citation);
                return finding ? [{row,...finding}] : [];
            }).sort((a,b)=>b.rank-a.rank||a.row.chunkId.localeCompare(b.row.chunkId));
            const finding=findings[0];
            if(!finding)return [];
            return [{...decision,primaryAuthorityPassage:toPassage(finding.row,finding.quote),
                supportingFactPassage:undefined,matchedPassage:undefined,additionalPassages:[]}];
        }
        const chunks=new Map(matchingRows.map(row=>[row.chunkId,row]));
        const timing=(chunk:string,label:string) => timingIssue
            ? assistantTimingExcerpts(timingIssue,chunk,label,assistantOwnExcerpt(chunk,decision.citation,isOrderSection(label))) : [];
        const excerpt=(chunk:string,snippet:string,label:string) => {
            const timingSpans=timing(chunk,label);
            if(timingSpans.length) {
                const normalized=chunk.replace(/\s+/gu,' ').trim();
                const excerpt=normalized.slice(timingSpans[0]!.start,timingSpans.at(-1)!.end);
                if(excerpt.length<=1200 && assistantOwnExcerpt(chunk,decision.citation,isOrderSection(label))(excerpt))return excerpt;
                return timingSpans[0]!.text;
            }
            const selected=completePassage(chunk,snippet,wholeOrder || !targets.length ? terms : targets,disposition,label,filing,requested,wholeOrder,decision.citation);
            if(!selected)return selected;
            if(comparisonTopic && (isOrderSection(label) || isConclusionsLikeSectionLabel(label))) {
                const expanded=comparisonBasisExcerpt(chunk,selected,comparisonTopic,decision.citation);
                return expanded && assistantOwnExcerpt(chunk,decision.citation,isOrderSection(label))(expanded) ? expanded : selected;
            }
            const expanded=causalTopic ? extendCausalExcerpt(chunk,selected,label,causalTopic,decision.citation) : selected;
            return assistantOwnExcerpt(chunk,decision.citation,isOrderSection(label))(expanded) ? expanded : selected;
        };
        const finish=(passage:AssistantDecision['matchedPassage'])=>{
            const chunk=passage && chunks.get(passage.chunkId);
            if(!passage)return undefined;
            if(!chunk)return partitioned ? undefined : passage;
            const snippet=excerpt(chunk.chunkText,passage.snippet,passage.sectionLabel);
            return snippet ? {...passage,snippet,quoteSource:chunk} : undefined;
        };
        const known = new Set([decision.primaryAuthorityPassage?.chunkId, decision.supportingFactPassage?.chunkId, decision.matchedPassage?.chunkId]);
        const ranked = matchingRows.filter(row => !known.has(row.chunkId)).map(row => {
            env.SEARCH_WORK_BUDGET?.consume('scoringOperations');
            const lower = row.chunkText.toLowerCase();
            const timingSpans=timing(row.chunkText,row.sectionLabel);
            return {row,rank:(row.lexicalRank || 0) + focus.filter(term => lower.includes(term.toLowerCase())).length * 4,
                operative:timingSpans.some(span=>span.part==='order') ? 9 : timingSpans.some(span=>span.part==='application') ? 8
                    : timingSpans.length ? 7 : disposition ? dispositionRank(row.chunkText,row.sectionLabel) : 0};
        }).sort((a, b) => b.operative-a.operative || b.rank-a.rank || a.row.chunkId.localeCompare(b.row.chunkId));
        const selected: NonNullable<AssistantDecision['additionalPassages']> = [];
        const attempted = new Set<string>();
        const sections = new Set<string>();
        const select = (distinctSection:boolean) => {
            for(const {row} of ranked) {
                if(selected.length === 2)break;
                if(attempted.has(row.chunkId) || (distinctSection && sections.has(row.sectionLabel)))continue;
                attempted.add(row.chunkId);
                const window=chooseSnippetForTargets(row.chunkText,terms.length ? terms : [request.query],360);
                const snippet=excerpt(row.chunkText,window,row.sectionLabel);
                if(!snippet || (disposition && dispositionRank(snippet,row.sectionLabel)<0))continue;
                selected.push(toPassage(row,snippet));
                sections.add(row.sectionLabel);
            }
        };
        if (!wholeOrder && !timingIssue) select(true);
        select(false);
        return { ...decision, primaryAuthorityPassage:finish(decision.primaryAuthorityPassage),
            supportingFactPassage:finish(decision.supportingFactPassage),matchedPassage:finish(decision.matchedPassage),
            additionalPassages:selected };
    });
}
