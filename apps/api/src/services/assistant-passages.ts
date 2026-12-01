import type { Env } from '../lib/types';
import type { SearchRequest } from '@beedle/shared';
import type { AssistantDecision } from './assistant-evidence';
import { buildSearchScope, keywordCandidateTerms, normalizeChunkTypeLabel } from './search-query-analysis';
import { indexedLexicalSearch } from './search-indexed-lexical';
import { containsWholeWord, meaningfulLexicalTokens, normalize, STOPWORD_TOKENS, tokenize, wholeQueryQuotedSpans } from './search-text';
import { tokenSurfaceVariants } from './search-concepts';
import { assistantCaseCitations } from './assistant-retrieval-plan';
import { chooseSnippetForTargets } from './search-scoring';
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
// A named case is an identity filter. Broad ranking cannot substitute another
// published decision when the exact citation is absent or ambiguous.
export async function findAssistantCases(env: Env, request: SearchRequest, citations: string[]) {
    const { where, params } = buildSearchScope(request, request.corpusMode);
    const layout = corpusPartitions(env);
    const databases = layout?.partitions.map(part => part.database) ?? [env.DB];
    const boundCitations = JSON.stringify(citations);
    const results = await mapPartitions(databases, async database =>
        (await database.prepare(`SELECT d.id,upper(trim(d.citation)) AS citation FROM documents d ${where}
            AND upper(trim(d.citation)) IN (SELECT value FROM json_each(?)) LIMIT ?`)
            .bind(...params, boundCitations, citations.length + 1).all<{id: string; citation: string}>()).results);
    return results.flat();
}

export async function eligibleAssistantDocuments(env: Env, request: SearchRequest, ids: string[]) {
    if (!ids.length)
        return [];
    const { where, params } = buildSearchScope(request, request.corpusMode);
    const groups = await assistantShards(env, ids);
    const results = await mapPartitions(groups, async group =>
        (await group.database.prepare(`SELECT d.id FROM json_each(?) selected CROSS JOIN documents d ${where} AND d.id=selected.value ORDER BY d.id`)
            .bind(JSON.stringify(group.ids), ...params).all<{id: string}>()).results);
    return results.flat().map(row => row.id).sort();
}

const questionScaffolding = new Set([
    'another', 'case', 'cases', 'compare', 'concerning', 'conclude', 'concluded', 'decision', 'decisions', 'define', 'defined', 'defines',
    'definition', 'describe', 'detail', 'details',
    'discuss', 'discussed', 'else', 'examples', 'explain', 'facts', 'find', 'first', 'following', 'happen', 'happened',
    'hold', 'issue', 'issues', 'last', 'matter', 'more', 'next', 'other', 'related', 'report', 'say', 'said',
    'second', 'show', 'summary', 'summarize', 'tell', 'third', 'fourth', 'fifth', 'sixth', 'seventh', 'eighth', 'under'
]);

export function relevantAssistantPassages(question: string, subject: string, focused: boolean, decisions: AssistantDecision[]) {
    const topics = (text: string) => {
        const citations = new Set(assistantCaseCitations(text).map(value => value.toLowerCase()));
        const topic = text.replace(/\b(?:san francisco )?rent board\b/gi, ' ');
        return [...new Set(tokenize(topic))].filter(term => term.length >= 3 &&
            !STOPWORD_TOKENS.has(term) && !questionScaffolding.has(term) && !citations.has(term)).slice(0, 8);
    };
    const explicit = topics(question);
    const terms = (explicit.length ? explicit : topics(subject)).map(tokenSurfaceVariants);
    const phrases = wholeQueryQuotedSpans(question);
    const minimum = terms.length === 1 ? 1 : Math.max(2, Math.min(4, Math.ceil(terms.length * 0.6)));
    const qualifies = (passage: AssistantDecision['matchedPassage']) => {
        if (!passage?.snippet) return false;
        const normalizedText = normalize(passage.snippet);
        const inPassage = (term: string) => containsWholeWord(normalizedText, term, {normalizedText});
        if (phrases.length) return phrases.every(inPassage);
        // Ranking can return a hit for one coincidental token in a longer question.
        // Require local coverage in the excerpt that will actually be presented.
        return terms.length ? terms.filter(variants => variants.some(inPassage)).length >= minimum : focused;
    };
    return decisions.map(decision => ({
        ...decision,
        primaryAuthorityPassage: qualifies(decision.primaryAuthorityPassage) ? decision.primaryAuthorityPassage : undefined,
        supportingFactPassage: qualifies(decision.supportingFactPassage) ? decision.supportingFactPassage : undefined,
        matchedPassage: qualifies(decision.matchedPassage) ? decision.matchedPassage : undefined,
        additionalPassages: decision.additionalPassages?.filter(qualifies)
    })).filter(decision => decision.primaryAuthorityPassage || decision.supportingFactPassage ||
        decision.matchedPassage || decision.additionalPassages?.length);
}

// Search snippets can stop in the middle of a finding. Recover its boundaries
// from the same retrieved chunk without another database query.
export function finishAssistantExcerpt(chunk:string,snippet:string) {
    const text=chunk.replace(/\s+/g,' ').trim();
    const excerpt=snippet.replace(/\s+/g,' ').trim();
    const start=text.indexOf(excerpt);
    if(!excerpt || start<0 || text.indexOf(excerpt,start+1)>=0)return snippet;
    let left=start;
    let right=start+excerpt.length;
    const windowStart=Math.max(0,start-140);
    const prefix=text.slice(windowStart,start);
    const boundary=/[.!?]["”’)]*\s+/gu;
    const preceding=[...prefix.matchAll(boundary)].at(-1);
    if(preceding)left=windowStart+preceding.index!+preceding[0].length;
    else if(windowStart===0)left=0;
    if(right<text.length && !(/[.!?]["”’)]*$/.test(excerpt) && /\s/.test(text[right]!))){
        // Include enough of the next word to distinguish a decimal point from
        // a sentence ending. Never manufacture punctuation at the size limit.
        const suffix=text.slice(right,right+161);
        const terminal=/[.!?]["”’)]*(?=\s)/u.exec(suffix);
        if(terminal)right+=terminal.index+terminal[0].length;
        else if(right+160>=text.length)right=text.length;
    }
    return text.slice(left,right).trim();
}

export async function addAssistantPassages(env: Env, request: SearchRequest, question: string, decisions: AssistantDecision[]) {
    if (!decisions.length)
        return decisions;
    const { where, params } = buildSearchScope(request, request.corpusMode);
    const focus = meaningfulLexicalTokens(question).filter(term => Array.from(term).length >= 3).slice(0, 8);
    const terms = focus.length ? focus : keywordCandidateTerms(request.query).filter(term => Array.from(term).length >= 3);
    const groups = await assistantShards(env, decisions.map(row => row.documentId));
    const rows = (await mapPartitions(groups, group => indexedLexicalSearch(
        {...env, DB: group.database}, where, params, terms.length ? terms : [request.query], 96, group.ids))).flat();
    return decisions.map(decision => {
        const chunks=new Map(rows.filter(row=>row.documentId===decision.documentId).map(row=>[row.chunkId,row.chunkText]));
        const finish=(passage:AssistantDecision['matchedPassage'])=>{
            const chunk=passage && chunks.get(passage.chunkId);
            return passage && chunk ? {...passage,snippet:finishAssistantExcerpt(chunk,passage.snippet)} : passage;
        };
        const known = new Set([decision.primaryAuthorityPassage?.chunkId, decision.supportingFactPassage?.chunkId, decision.matchedPassage?.chunkId]);
        const candidates = rows.filter(row => row.documentId === decision.documentId && !known.has(row.chunkId)).map(row => {
            env.SEARCH_WORK_BUDGET?.consume('scoringOperations');
            const lower = row.chunkText.toLowerCase();
            return { row, rank: (row.lexicalRank || 0) + focus.filter(term => lower.includes(term.toLowerCase())).length * 4 };
        }).sort((a, b) => b.rank - a.rank || a.row.chunkId.localeCompare(b.row.chunkId));
        const selected: typeof candidates = [];
        const sections = new Set<string>();
        for (const candidate of candidates) {
            if (!sections.has(candidate.row.sectionLabel)) {
                sections.add(candidate.row.sectionLabel);
                selected.push(candidate);
            }
            if (selected.length === 2)
                break;
        }
        for (const candidate of candidates) {
            if (selected.length === 2)
                break;
            if (!selected.includes(candidate))
                selected.push(candidate);
        }
        return { ...decision, primaryAuthorityPassage:finish(decision.primaryAuthorityPassage),
            supportingFactPassage:finish(decision.supportingFactPassage),matchedPassage:finish(decision.matchedPassage),
            additionalPassages: selected.map(({ row }) => ({ chunkId: row.chunkId,
                snippet: finishAssistantExcerpt(row.chunkText,chooseSnippetForTargets(row.chunkText, terms.length ? terms : [request.query], 360).slice(0,360)), sectionLabel: row.sectionLabel,
                sectionHeading: row.sectionLabel, citationAnchor: row.citationAnchor, paragraphAnchor: row.paragraphAnchor,
                chunkType: normalizeChunkTypeLabel(row.sectionLabel), score: row.lexicalRank || 0 })) };
    });
}
