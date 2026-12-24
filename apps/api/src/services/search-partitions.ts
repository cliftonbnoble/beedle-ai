import { asksForJudicialEvidence } from './search-judicial-evidence';
import { selectWinterCandidates, winterHeatingQuery } from './search-winter-heating';
import type { SearchRequest } from '@beedle/shared';
import type { Env } from '../lib/types';
import type { SearchContext } from './search-types';
import { SearchIndexUnavailableError } from '../lib/http';
import { assertPartitionRevision, corpusPartitions, corpusPartitionIndex, mapPartitions } from './corpus-partitions';
import { readSearchReadiness, searchReadyEnvironment, type DiscoveryRow } from './search-readiness';
import { buildSentencePlan, sentenceSeeds, type SentencePlan } from './search-sentence';
import { combineVocabulary, localWordCounts, vocabularyForms } from './search-vocabulary';
import { runSearchInternal } from './search-pipeline';
import { prepareSentencePlan } from './search-fts';
import { searchCorpusRevision, searchSessionPolicy } from './search-sessions';
import { buildSearchScope, requestedIndexCodeFilters } from './search-filter-policy';
import { hasAnyExactIndexCodeCoverage } from './search-scope-repository';
import { enhanceQueryWithIndexCodeContext, expandQueryForRetrieval } from './search-scoring';
import { MAX_LOW_SIGNAL_STRUCTURAL_RESULTS, isLowSignalStructuralChunkType } from './search-evidence-policy';
import { phraseConceptVariantsForToken } from './search-concepts';
import { ftsQuote, rankedSearchPhrases, spellCorrectQuery, STOPWORD_TOKENS, tokenize, wholeQueryQuotedSpans } from './search-text';
import { corpusPartitionPolicy } from '../../scripts/lib/corpus-partition-contract.mjs';

export { mapPartitions } from './corpus-partitions';

type Input=SearchRequest&{queryType?:SearchContext['queryType']};
type Snapshot=Awaited<ReturnType<typeof runSearchInternal>>;
export type AssistantDiscoveryDisposition = 'favorable' | 'unfavorable' | 'rent_reduction' | 'opposed_rent_reduction';
const dispositionTerms: Record<AssistantDiscoveryDisposition,string[]> = {
  favorable:['is granted','was granted','board grants','board granted','hereby granted','is awarded','was awarded','rent be reduced','rent is reduced'],
  unfavorable:[
    'is denied','was denied','board denies','board denied','hereby denied','is dismissed','was dismissed',
    'is rejected','was rejected','not warranted','is invalid','was invalid','found invalid','is void','was void',
    'is unlawful','was unlawful','not lawful','not valid','cannot rescind','could not rescind','may not rescind'
  ],
  rent_reduction:[
    'rent is reduced','rent be reduced','rent shall be reduced','rent was reduced','rent reduced by','reduced by',
    'rent reduction of','rent reduction in the amount','granted a rent reduction','awarded a rent reduction','reduce the rent'
  ],
  opposed_rent_reduction:['no rent reduction','no reduction in base rent','no reduction of rent','claim is denied','rent reduction is denied']
};

// Every selected database must finish successfully. A failed partition is never
// presented as an empty result. The merge is deterministic, independent of I/O
// completion order, and explicitly versioned separately from single-DB ranking.
export function mergePartitionSearchResults(
  snapshots:Snapshot[],
  preference?:ReadonlyMap<string,number>,
  options?:{preserveLowSignalOrder?:boolean; passageTexts?:ReadonlyMap<string,string>}
) {
  const results=snapshots.flatMap(snapshot=>snapshot.results);
  const identities=new Set<string>();
  for(const row of results){
    if(identities.has(row.documentId))throw new SearchIndexUnavailableError('Restored corpus contains overlapping document identities.');
    identities.add(row.documentId);
  }
  const sorted=results.sort((a,b)=>(preference?.get(b.documentId)??0)-(preference?.get(a.documentId)??0)
    ||b.score-a.score
    ||(b.decisionDate??'').localeCompare(a.decisionDate??'')
    ||a.documentId.localeCompare(b.documentId));
  if(options?.preserveLowSignalOrder)return sorted.slice(0,searchSessionPolicy.maxResults);
  let lowSignalCount=0;
  const guarded:typeof sorted=[];
  for(const row of sorted){
    if(!isLowSignalStructuralChunkType(row.matchedPassage?.sectionLabel??'')){
      guarded.push(row);
      continue;
    }
    if(lowSignalCount<MAX_LOW_SIGNAL_STRUCTURAL_RESULTS){
      guarded.push(row);
      lowSignalCount+=1;
    }
  }
  if (options?.passageTexts) {
    // Repeated evidence from the same dated decision should yield to a
    // comparably relevant alternative. Keep all versions reachable.
    const seen = new Set<string>();
    for (const [index, row] of guarded.entries()) {
      const text = options.passageTexts.get(row.documentId);
      if (!text || text.length < 80 || !row.citation || !row.decisionDate) continue;
      const key = JSON.stringify([row.citation, row.decisionDate, text]);
      if (seen.has(key)) guarded[index] = { ...row, score: Math.max(0, row.score - 0.5) };
      seen.add(key);
    }
    guarded.sort((a,b) => b.score - a.score);
  }
  return guarded.slice(0,searchSessionPolicy.maxResults);
}

const quoteSubstring = (value:string) => '"'+value.replaceAll('"','""')+'"';

// Conversation and research framing can take every slot in a short FTS query.
const assistantFramingTerms = new Set([
  'board','case','cases','claim','claims','compare','contrast','consider','considered','decision','decisions','earlier','evidence',
  'example','examples','handle','handled','historical','kinds','lead','led','older','petitions',
  'problem','problems','ruling','rulings','show','tell','types'
]);

function meaningfulDiscoveryTerms(query:string) {
  return [...new Set(tokenize(query))].filter(term =>
    Array.from(term).length >= 3 && !STOPWORD_TOKENS.has(term));
}

function assistantTopicTerms(query:string) {
  return meaningfulDiscoveryTerms(query).filter(term => !assistantFramingTerms.has(term));
}

const dispositionFramingTerms = new Set([
  'approved','award','awarded','awards','denied','deny','dismissed','granted','grant','reduce',
  'reduced','reduction','reductions','refund','refunds','rejected','relief','rent',
  'invalid','valid','void','lawful','unlawful','cannot'
]);

function assistantTopicMatch(query:string, topicTerms:string[]) {
  const phrases = wholeQueryQuotedSpans(query);
  if (phrases.length) {
    return phrases.length <= 4 && phrases.every(phrase => phrase.length >= 3 && phrase.length <= 160)
      ? phrases.map(quoteSubstring).join(' AND ') : '';
  }
  return cooccurringClauses(topicTerms.slice(0,4).map(phraseConceptVariantsForToken)).join(' OR ');
}

function cooccurringClauses(groups: string[][]) {
  const concepts = groups.map(group => group.filter(term => Array.from(term).length >= 3).slice(0,4))
    .filter(group => group.length).map(group => `(${group.map(quoteSubstring).join(' OR ')})`);
  if (concepts.length <= 1) return concepts;
  // Co-occurring concepts enter the bounded document pool before dates break ties.
  return concepts.slice(0,-1).map((concept,index) => `(${concept} AND (${concepts.slice(index+1).join(' OR ')}))`);
}

export function supplementalTerms(plan: SentencePlan, query: string) {
  if (plan.actor || plan.ruling || plan.negated || plan.definitionQuery || plan.restricted ||
      plan.duration || asksForJudicialEvidence(query)) return '';
  if (plan.terms.length <= plan.discovery.length || plan.compound) return '';
  // The vocabulary is sampled. A missing word can still occur elsewhere.
  // Exclude ubiquitous terms to keep the postings scan bounded.
  const terms = plan.terms.filter(term => term.weight >= Math.log(12));
  if (terms.length < 4 || terms.every(t => plan.discovery.some(d => d.word === t.word))) return '';
  const words = [...new Set(terms.flatMap(t => t.exact).map(ftsQuote).filter(Boolean))];
  return words.length ? 'chunk_text : (' + words.join(' OR ') + ')' : '';
}

// Both lanes use the same corpus filters and active generation predicate. A
// literal word hit outranks a looser trigram hit regardless of their BM25 scales.
type PassageIndex = 'search_chunks_fts' | 'search_body_substrings';

function passageSource(index: PassageIndex) {
  return `FROM ${index}
    JOIN search_body_identity m ON m.row_id=${index}.rowid
    JOIN scoped_documents d ON d.id=m.document_id
    WHERE ${index} MATCH ?
    AND ((m.source_kind='document' AND NOT EXISTS(SELECT 1 FROM retrieval_search_chunks a WHERE a.document_id=m.document_id AND a.active=1))
      OR (m.source_kind='retrieval' AND EXISTS(SELECT 1 FROM retrieval_search_chunks a WHERE a.chunk_id=m.chunk_id AND a.active=1)))`;
}

function passageHits(index: PassageIndex, sentence: boolean, limit = '?', evidence = false) {
  // These FTS5 tables use default BM25 weights. Naming the function lets
  // SQLite apply the bounded sort after the joins instead of requesting an
  // ordered stream of every hit from the virtual table.
  const rank = sentence ? `bm25(${index})` : `${index}.rank`;
  return `SELECT d.id AS documentId,${rank} AS hitRank${evidence ? ",m.chunk_id AS winterChunk,COALESCE(d.decision_date,'') AS decisionDate" : ""}
    ${passageSource(index)}
    ORDER BY ${rank}${evidence ? ',d.id,m.chunk_id' : ''} LIMIT ${limit}`;
}

// On the trigram index, a nested OR of ANDs can lose matching positions
// depending on scan order. Score each satisfied clause in its own FTS
// cursor. A passage can satisfy multiple clauses, so combine its scores
// before the passage cutoff, then pick the best passage per decision.
function relatedPassages(clauses: string[], limit: string) {
  const score = `SELECT m.row_id AS rid,d.id AS documentId,bm25(search_body_substrings) AS hitRank
    ${passageSource('search_body_substrings')}`;
  return `partial_scores AS MATERIALIZED (${clauses.map(() => score).join(' UNION ALL ')}),
    topical_hits AS MATERIALIZED (
      SELECT documentId,SUM(hitRank) AS hitRank FROM partial_scores
      GROUP BY rid,documentId ORDER BY SUM(hitRank),rid LIMIT ${limit})`;
}

const matchingDocuments = `d.id IN (SELECT m.document_id FROM search_body_substrings
  JOIN search_body_identity m ON m.row_id=search_body_substrings.rowid WHERE search_body_substrings MATCH ?
  AND ((m.source_kind='document' AND NOT EXISTS(SELECT 1 FROM retrieval_search_chunks a WHERE a.document_id=m.document_id AND a.active=1))
    OR (m.source_kind='retrieval' AND EXISTS(SELECT 1 FROM retrieval_search_chunks a WHERE a.chunk_id=m.chunk_id AND a.active=1))))
  OR d.id IN (SELECT m.document_id FROM search_metadata_substrings JOIN search_document_identity m
    ON m.row_id=search_metadata_substrings.rowid WHERE search_metadata_substrings MATCH ?)`;

export async function runPartitionedSearch(env:Env,input:Input,kind:'search'|'debug',assistantTopic=false,assistantPreferOlder=false,assistantDisposition?:AssistantDiscoveryDisposition) {
  const original = await searchPartitionsOnce(env,input,kind,assistantTopic,assistantPreferOlder,assistantDisposition);
  // Only a corpus-wide miss permits a spelling retry. An empty partition
  // cannot decide to replace a literal hit (including a name) in another.
  if (original.results.length || assistantTopic || (input.queryType && input.queryType !== 'keyword')
      || /["“”„‟]/.test(input.query)) return original;
  const query = spellCorrectQuery(input.query);
  if (query === input.query || query.length > 2000 || !env.SEARCH_WORK_BUDGET?.claimCorrection()) return original;
  env.TELEMETRY?.stage('zero_hit_spell_correction', {});
  // Repeat discovery with the same budget and scope. The caller keeps the
  // submitted text for the response and the pagination cursor.
  return searchPartitionsOnce(env,{...input,query},kind);
}

async function searchPartitionsOnce(env:Env,input:Input,kind:'search'|'debug',assistantTopic=false,assistantPreferOlder=false,assistantDisposition?:AssistantDiscoveryDisposition) {
  const layout=corpusPartitions(env);
  if(!layout||!env.SEARCH_WORK_BUDGET)throw new SearchIndexUnavailableError('Restored corpus search is not configured.');
  if(env.VECTOR_LIFECYCLE_READY==='true'||env.VECTOR_FILTERS_READY==='true'||env.AI||env.VECTOR_INDEX)
    throw new SearchIndexUnavailableError('The restored corpus release requires its verified lexical-only configuration.');
  const selected=input.filters.documentIds?.length?new Set(await Promise.all(input.filters.documentIds.map(corpusPartitionIndex))):null;
  const preferOlder=assistantTopic && assistantPreferOlder && !selected;
  const parts=layout.partitions.filter(part=>!selected||selected.has(part.index));
  const ready = new Map<number, Env>();
  const countsByPartition = new Map<number, Map<string, number>>();
  const local = (part: typeof parts[number]) => ({...env,DB:part.database,CORPUS_PARTITIONS_JSON:undefined,
      CORPUS_COORDINATOR_DB:undefined,CORPUS_LOCAL_PARTITION:part.index});
  const checkReady = async (part: typeof parts[number]) => {
    const child = await searchReadyEnvironment(local(part));
    ready.set(part.index,child);
    return child;
  };
  // The legacy soft index-code fallback is a corpus-wide decision, never a
  // separate fallback in partitions that happen not to contain that code.
  const codes = requestedIndexCodeFilters(input.filters);
  const keyword = !assistantTopic && (!input.queryType || input.queryType === 'keyword');
  const sample = parts.filter(part => part.publishedDocuments > 0).slice(0, 3);
  const seeds = keyword && kind === 'search' && !selected && !codes.length ? sentenceSeeds(input.query) : [];
  let revision:number;
  let preparedSentence:SentencePlan|undefined;
  // Combine discovery only for the 3–6 word ladder that needs local counts.
  // With no local counts, separate readiness reads keep short searches cheap.
  const words = env.SEARCH_CAPABILITIES?.vocabulary !== false && seeds.length >= 3 && seeds.length <= 6
    ? seeds.map(seed => seed.word) : [];
  const localTerms = words.length ? JSON.stringify(words) : undefined;
  const acceptOpening = (part: typeof parts[number], state: Awaited<ReturnType<typeof readSearchReadiness>>) => {
    assertPartitionRevision(state.revision,part.revision);
    ready.set(part.index,state.child);
    if (words.length) {
      const counts = localWordCounts(words, state.localCounts);
      if (counts) countsByPartition.set(part.index, counts);
    }
  };
  if (seeds.length) {
    const forms = env.SEARCH_CAPABILITIES?.vocabulary === false ? undefined : vocabularyForms(seeds);
    // Only the sample contributes to global weights. Read other local
    // counts with the first candidate query once those weights are known.
    const samples = await mapPartitions(localTerms ? sample : parts, async part => {
      const sampled = sample.includes(part);
      const state = await readSearchReadiness(local(part),sampled && forms ? {sample:true,terms:forms} : undefined);
      acceptOpening(part, state);
      return sampled ? [state.vocabulary] : [];
    });
    revision = layout.partitions[0]!.revision;
    preparedSentence = buildSentencePlan(seeds,combineVocabulary(samples.flat()));
  } else {
    revision = await searchCorpusRevision(env);
  }
  const prepared = codes.length ? await mapPartitions(parts,checkReady) : [];
  let exactCoverage = codes.length>0;
  for(const code of codes){
    let found=false;
    for(let at=0;at<prepared.length&&!found;at+=corpusPartitionPolicy.fanout){
      const checks=await Promise.all(prepared.slice(at,at+corpusPartitionPolicy.fanout).map(child=>
        hasAnyExactIndexCodeCoverage(child,{...input.filters,indexCode:undefined,indexCodes:[code]})));
      found=checks.some(Boolean);
    }
    if(!found){exactCoverage=false;break;}
  }
  const scope=buildSearchScope(input,input.corpusMode,{useSoftIndexCodeScope:codes.length>0&&!exactCoverage&&!input.filters.indexCodeOperator});
  const topical=assistantTopic && !selected ? assistantTopicTerms(input.query) : [];
  const rawDiscoveryTerms=meaningfulDiscoveryTerms(input.query);
  const hasNonStopwordToken=tokenize(input.query).some(term=>!STOPWORD_TOKENS.has(term));
  const required = assistantTopic ? undefined : rankedSearchPhrases(input.query, input.queryType);
  if(!hasNonStopwordToken && !required && !wholeQueryQuotedSpans(input.query).length) {
    return {snapshots:[],results:[],revision};
  }
  const comparingOutcomes=topical.length > 0 && /\b(?:grant(?:s|ed|ing)?|award(?:s|ed|ing)?)\b/i.test(input.query)
    && /\b(?:den(?:y|ies|ied|ying)|dismiss(?:es|ed|ing)?)\b/i.test(input.query);
  const comparisonTerms=comparingOutcomes ? topical.filter(term=>!dispositionFramingTerms.has(term) && !['granting','denying','requests','request'].includes(term)) : [];
  const discoveryQuery=comparisonTerms.length >= 2 ? comparisonTerms.join(' ') : input.query;
  const expanded=expandQueryForRetrieval(enhanceQueryWithIndexCodeContext(discoveryQuery,input.filters));
  const discoveryTopics=comparisonTerms.length >= 2 ? comparisonTerms : topical;
  const ordinaryTerms=(discoveryTopics.length ? [...new Set([...discoveryTopics,...assistantTopicTerms(expanded)])]
    : [...new Set([...rawDiscoveryTerms,...meaningfulDiscoveryTerms(expanded)])]).slice(0,16);
  // Outcome terms alone are too common to identify the actual issue behind an
  // award, such as a broken service or requested repair.
  const issueTerms=assistantDisposition ? topical.filter(term=>!dispositionFramingTerms.has(term)) : discoveryTopics;
  const quoted = required?.whole ?? Boolean(wholeQueryQuotedSpans(input.query).length);
  // Hash routing makes a fixed sample representative. All shards, including
  // those outside the sample, receive the exact same weights and word forms.
  const sentence = keyword && !quoted
    ? preparedSentence ?? await prepareSentencePlan(env, input.query, sample.map(part => part.database))
    : undefined;
  const terms = sentence && !required
    ? [...new Set([...ordinaryTerms, ...sentence.discovery.flatMap(term => term.roots)])]
    : ordinaryTerms;
  const publicTopicTerms=!assistantTopic && !selected && (quoted || rawDiscoveryTerms.length >= 2)
    ? rawDiscoveryTerms : [];
  const direct = sentence && !selected
    ? sentence.discovery.map(term => term.exact.map(ftsQuote).filter(Boolean))
      .filter(group => group.length).map(group => 'chunk_text : (' + group.join(' OR ') + ')').join(' AND ')
    : '';
  const strict = direct && required ? required.fts + ' AND ' + direct : direct;
  const winter = kind === 'search' && direct && sentence && !required && !assistantTopic ? winterHeatingQuery(sentence) : undefined;
  const clauses = sentence && !selected && !required && !assistantTopic
    ? cooccurringClauses(sentence.discovery.map(term => [...term.exact, ...term.loose])) : [];
  const topicMatch = required ? required.fts : assistantTopic && !selected
    ? assistantTopicMatch(input.query,issueTerms.length ? issueTerms : topical)
    : sentence && !selected
      ? clauses.join(' OR ')
      : publicTopicTerms.length || (!assistantTopic && !selected && quoted)
        ? assistantTopicMatch(input.query,publicTopicTerms)
        : '';
  // Outcome wording improves recall here. The passage layer still checks
  // negation, the ruling actor, and whether the outcome addresses the issue.
  const outcomes=assistantDisposition ? dispositionTerms[assistantDisposition] : [];
  const preferred=topicMatch && outcomes.length
    ? `(${topicMatch}) AND (${outcomes.map(quoteSubstring).join(' OR ')})`
    : topicMatch;
  const match = required ? '' : terms.map(quoteSubstring).join(' OR ');
  const discoveryLimit=searchSessionPolicy.maxResults;
  const perShardLimit=preferred ? 2*searchSessionPolicy.candidatePageSize : discoveryLimit;
  const candidateLimit=assistantTopic && preferred && !preferOlder && !quoted
    ? Math.min(discoveryLimit,6*searchSessionPolicy.candidatePageSize) : discoveryLimit;
  const rankQuery=discoveryTopics.length && !quoted ? discoveryTopics.join(' ') : input.query;
  // Rank co-occurring passages before the corpus-wide date-based cutoff.
  // Materializing the bounded FTS lane keeps the auxiliary rank inside its
  // MATCH cursor. The OR lane still admits metadata and looser body matches.
  const plainSentence = Boolean(strict && !required);
  // Count distinct decisions in the bounded all-word hits before running
  // either substring lookup. LIMIT 0 skips the related-term BM25 sort.
  const deferWeaker = '(SELECT enough FROM strict_coverage)';
  const relatedLimit = plainSentence ? `CASE WHEN ${deferWeaker} THEN 0 ELSE ? END` : '?';
  const split = plainSentence && clauses.length > 1 && !outcomes.length;
  const topicalParams = split ? clauses : [preferred];
  const topicalHits = split ? relatedPassages(clauses, relatedLimit)
    : `topical_hits AS MATERIALIZED (${passageHits(required ? 'search_chunks_fts' : 'search_body_substrings', plainSentence, relatedLimit)})`;
  // For a longer recollection, the four rarest words can all be absent
  // from the remembered case. Retrieve a bounded second set using the
  // other informative words too. Never mix BM25 scales across indexes.
  const wideQuery = plainSentence && sentence && !winter && !assistantTopic
    ? supplementalTerms(sentence, input.query) : '';
  const anchorQuery = plainSentence && sentence?.anchors.length
    ? "chunk_text : (" + sentence.anchors.map(ftsQuote).join(" OR ") + ")" : "";
  const preferredSelection=preferred ? `WITH scoped_documents AS NOT MATERIALIZED (SELECT d.id,d.decision_date${required?.citation?',d.citation':''} FROM documents d ${scope.where}),
    ${strict ? `strict_hits AS MATERIALIZED (${passageHits('search_chunks_fts', plainSentence)}),` : ''}
    ${plainSentence ? 'strict_coverage AS MATERIALIZED (SELECT COUNT(DISTINCT documentId) >= ? AS enough FROM strict_hits),' : ''}
    ${topicalHits},
    preferred_ids AS MATERIALIZED (
      SELECT documentId, COALESCE(MIN(CASE WHEN lane=0 THEN hitRank END),MIN(hitRank)) AS topicalRank, MIN(lane) AS lane
      FROM (${strict ? 'SELECT *,0 AS lane FROM strict_hits UNION ALL ' : ''}
        SELECT *,1 AS lane FROM topical_hits) GROUP BY documentId)` : '';
  const preferredJoin=preferred ? 'LEFT JOIN preferred_ids AS p ON p.documentId=d.id' : '';
  const discoverySource=preferred ? 'scoped_documents d' : 'documents d';
  const discoveryScope=preferred ? 'WHERE 1' : scope.where;
  const matches = preferred && !quoted
    ? `CASE WHEN p.documentId IS NOT NULL THEN 1
        ${plainSentence ? `WHEN ${deferWeaker} THEN 0` : ''}
        WHEN (SELECT count(*) FROM preferred_ids) < ${perShardLimit} THEN (${matchingDocuments}) ELSE 0 END`
    : `${preferred?'p.documentId IS NOT NULL OR ':''}${matchingDocuments}`;
  const requirePreferred = 'AND p.documentId IS NOT NULL';
  const text=required?.citation ? 'AND (p.documentId IS NOT NULL OR d.citation = ? COLLATE NOCASE)'
    : required ? requirePreferred : match ? `AND (${matches})` : '';
  const dateOrder=preferOlder
    ? "CASE WHEN d.decision_date IS NULL OR d.decision_date='' THEN 1 ELSE 0 END,d.decision_date"
    : "COALESCE(d.decision_date,'') DESC";
  // Keep the exact passage IDs in a separate bounded arm of the same read.
  // Its rows must not affect the strict-hit or fallback thresholds below.
  const seasonalHits = winter ? ` UNION ALL SELECT documentId, decisionDate, hitRank, 0, winterChunk
    FROM (${passageHits('search_chunks_fts', true, '?', true)})` : '';

  // For ordinary sentence searches the merge sorts by lane before any score
  // or date. Once enough higher-priority documents have passed the shard
  // limits, lower lanes on remaining shards cannot enter the candidate set.
  // Always check every partition for ties and better hits in the winning lane.
  let strictCount = 0;
  let preferredCount = 0;
  const discover = async (part: typeof parts[number], deferAt: number) => {
    const skipFallback = plainSentence && preferredCount >= candidateLimit;
    const topicalLimit = plainSentence && strictCount >= candidateLimit ? 0 : discoveryLimit * 2;
    // Only rank the loose fill when the partition has room after the
    // stronger lanes. Leave those lanes and the metadata fallback intact.
    const anchor = anchorQuery && !skipFallback;
    const anchorLimit = `CASE WHEN (SELECT count(*) FROM preferred_ids) < ${perShardLimit} THEN ${discoveryLimit} ELSE 0 END`;
    const anchorJoin = anchor ? ` LEFT JOIN (
      SELECT documentId,MIN(hitRank) AS bodyRank FROM (
        ${passageHits('search_chunks_fts', true, anchorLimit)}
      ) GROUP BY documentId
    ) a ON a.documentId=d.id` : '';
    const rank = anchor ? 'COALESCE(p.topicalRank,a.bodyRank)' : 'p.topicalRank';
    const ordinary = `SELECT d.id AS documentId,COALESCE(d.decision_date,'') AS decisionDate
      ${preferred?`,${rank} AS topicalRank`:''}${strict?',p.lane AS lane':''}${winter ? ',NULL AS winterChunk' : ''} FROM ${discoverySource} ${preferredJoin}${anchorJoin}
      ${discoveryScope} ${skipFallback ? requirePreferred : text} ORDER BY ${strict?'p.lane IS NULL,p.lane,':''} ${preferred?`${rank} IS NULL,${rank},`:''} ${dateOrder},d.id LIMIT ?`;
    const extra = wideQuery ? `SELECT documentId,'' AS decisionDate,MIN(hitRank) AS topicalRank,3 AS lane
      FROM (${passageHits('search_chunks_fts',true,'100')}) GROUP BY documentId ORDER BY topicalRank,documentId LIMIT 16` : '';
    const select = wideQuery ? `SELECT * FROM (${ordinary}) UNION ALL SELECT * FROM (${extra})` : winter ? `SELECT * FROM (${ordinary})${seasonalHits}` : ordinary;
    const sql = `${preferredSelection} ${select}`;
    const params = [...scope.params,...(strict?[strict,discoveryLimit*2]:[]),...(plainSentence?[deferAt]:[]),
      ...(preferred?[...topicalParams,topicalLimit]:[]),...(anchor?[anchorQuery]:[]),...(required?.citation?[required.citation]:match && !skipFallback?[match,match]:[]),
      perShardLimit,...(wideQuery?[wideQuery]:[]),...(winter?[winter,perShardLimit]:[])];
    let rows: DiscoveryRow[];
    if (localTerms && !ready.has(part.index)) {
      const state = await readSearchReadiness(local(part),{sample:false,terms:localTerms},{sql,params});
      acceptOpening(part, state);
      rows = state.candidates!;
    } else {
      const child = ready.get(part.index) ?? await checkReady(part);
      rows = (await child.DB.prepare(sql).bind(...params).all<DiscoveryRow>()).results;
    }
    for (const row of rows) if (await corpusPartitionIndex(row.documentId)!==part.index)
      throw new SearchIndexUnavailableError('Restored corpus document routing is inconsistent.');
    const hits = rows.map(row=>({...row,partition:part.index}));
    return {
      extra: wideQuery ? hits.filter(r => r.lane === 3) : [],
      rows: winter ? hits.filter(r => !r.winterChunk) : wideQuery ? hits.filter(r => r.lane !== 3) : hits,
      seasonal: winter ? hits.filter(r => r.winterChunk) : []
    };
  };
  // Start at twice the average share. Lower that threshold only when the
  // projection has 50% headroom, to avoid extra round trips near the cutoff.
  // The projection only schedules work. The actual count controls the merge.
  const share = candidateLimit / parts.length;
  let completed = 0;
  const groups = await mapPartitions(parts, async part => {
    const comfortablyAhead = completed > 0 && strictCount >= 1.5 * completed * share;
    const deferAt = Math.ceil(comfortablyAhead ? share : 2 * share);
    const {rows, seasonal, extra} = await discover(part, deferAt);
    if (plainSentence) for (const row of rows) {
      if (row.lane === 0) strictCount++;
      if (row.lane != null) preferredCount++;
    }
    completed++;
    const deferred = plainSentence && rows.length >= deferAt && rows.length < perShardLimit && rows.every(row => row.lane === 0);
    return {part, rows, seasonal, deferred, extra};
  });
  if (plainSentence && strictCount < candidateLimit) {
    // A full shard has no room for weaker matches. Re-run only the deferred
    // partial shards with the threshold disabled, keeping the same local cut.
    await mapPartitions(groups.filter(group => group.deferred), async group => {
      group.rows = (await discover(group.part, perShardLimit)).rows;
    });
  }
  const rows = groups.flatMap(group => group.rows);
  const compareDates = (a:typeof rows[number],b:typeof rows[number]) => b.decisionDate.localeCompare(a.decisionDate);
  const compareTopical = (a:typeof rows[number],b:typeof rows[number]) =>
    (a.lane ?? 2) - (b.lane ?? 2) || (a.topicalRank ?? Number.MAX_VALUE) - (b.topicalRank ?? Number.MAX_VALUE);
  const byRelevance=rows.sort((a,b)=>compareTopical(a,b)||compareDates(a,b)||a.documentId.localeCompare(b.documentId));
  const datedTopics=preferOlder ? byRelevance.filter(row=>row.topicalRank != null && row.decisionDate)
    .sort((a,b)=>compareDates(b,a)||compareTopical(a,b)||a.documentId.localeCompare(b.documentId)) : [];
  const newestTopic=datedTopics.at(-1)?.decisionDate;
  // Reserve room for earlier topical decisions only when the visitor asks
  // for them. The cutoff is relative to this question's actual matches.
  const historical=datedTopics.filter(row=>row.decisionDate!==newestTopic).slice(0,Math.floor(discoveryLimit/2));
  const prioritized=new Set(historical.map(row=>row.documentId));
  const { candidates, seasonalEvidence } = winter
    ? selectWinterCandidates(byRelevance, groups.flatMap(group => group.seasonal), candidateLimit, perShardLimit)
    : { candidates: [...historical,...byRelevance.filter(row=>!prioritized.has(row.documentId))].slice(0,candidateLimit),
        seasonalEvidence: undefined };
  // The original pool stays intact. Only supplement a weak search and
  // keep final paging, publication checks and aggregate work limits intact.
  const broaden = Boolean(wideQuery) && strictCount < searchSessionPolicy.candidatePageSize;
  if (broaden) {
    const ids = new Set(candidates.map(c => c.documentId));
    const more = groups.flatMap(g => g.extra).filter(r => !ids.has(r.documentId))
      .sort((a,b) => compareTopical(a,b) || a.documentId.localeCompare(b.documentId));
    candidates.push(...more.slice(0, 4 * searchSessionPolicy.candidatePageSize));
  }
  const byPartition=new Map<number,string[]>();
  const strictPartitions = new Set<number>();
  for (const {documentId,partition,lane} of candidates) {
    if (lane === 0) strictPartitions.add(partition);
    const list=byPartition.get(partition)??[];
    list.push(documentId);
    byPartition.set(partition,list);
  }
  // Discovery already applied the publication predicate to each candidate.
  // The ranking pipeline rechecks it in its own filtered reads.
  const passageTexts = plainSentence ? new Map<string,string>() : undefined;
  const rankingPlan = broaden && sentence ? { ...sentence, recollection: true } : sentence;
  const snapshots:Snapshot[] = await mapPartitions(parts.filter(part=>byPartition.has(part.index)), async part=>{
    const {budget,database}=env.SEARCH_WORK_BUDGET!.forkDatabase(part.database);
    const child={...ready.get(part.index)!,DB:database,CORPUS_EXACT_INDEX_COVERAGE:exactCoverage,SEARCH_WORK_BUDGET:budget};
    const documentIds=byPartition.get(part.index)!;
    return runSearchInternal(child,{...input,query:rankQuery,cursor:undefined,offset:0,
      limit:searchSessionPolicy.candidatePageSize},input.queryType||'keyword',kind==='debug',
      {candidateDocumentIds: documentIds, sentence: rankingPlan, passageTexts, assistantTopic, skipSpellCorrection: !assistantTopic, seasonalEvidence, localCounts:countsByPartition.get(part.index),
        // A strict discovery hit makes an empty first read unlikely. This
        // only chooses a SQL plan. The phrase query still runs in full.
        combinePhraseTiers: plainSentence && !strictPartitions.has(part.index)});
  });
  const preference=new Map<string,number>();
  for(const row of candidates) {
    if(prioritized.has(row.documentId))preference.set(row.documentId,2);
    else if(assistantDisposition && row.topicalRank!=null)preference.set(row.documentId,1);
  }
  const preserveLowSignalOrder=input.queryType==='citation_lookup'
    || input.queryType==='party_name'
    || /appearance|appearances|caption|questions presented|parties/i.test(input.query);
  return {snapshots,results:mergePartitionSearchResults(snapshots,preference,{preserveLowSignalOrder,passageTexts}),revision};
}
