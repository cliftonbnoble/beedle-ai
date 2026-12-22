import { comparePassageOrder } from "./search-passage-order";
import type { Env } from '../lib/types';
import type { ChunkRow } from './search-types';
import { RequestValidationError, SearchIndexUnavailableError } from '../lib/http';
import { trustLabelSql } from './publication-policy';
import { requireSubstringIndex } from './search-index-build';
import { searchDocumentIdSetSql } from './search-filter-policy';

export const substringRecallLimits={body:1600,metadataDocuments:200,metadataChunksPerDocument:2} as const;
const quote=(value:string)=>'"'+value.replace(/"/g,'""')+'"';
export async function indexedLexicalSearch(env:Env,where:string,params:Array<string|number>,terms:string[],limit:number,scopedDocumentIds:string[]=[],options:{allowActiveDocumentChunkSearch?:boolean;wholeWord?:boolean;metadataOnly?:boolean;includeParagraphEnd?:boolean}={}) {
  const supported=[...new Set(terms.filter(term=>Array.from(term).length>=3))];
  if(!supported.length)throw new RequestValidationError('Text search requires at least three characters; use structured filters for shorter identifiers');
  const partitioned = env.CORPUS_LOCAL_PARTITION !== undefined;
  if (!partitioned) await requireSubstringIndex(env);
  // This trigram OR only gathers row IDs in rowid order. A row containing
  // a full sentence already matches its shorter terms. Keep all terms for
  // scoring below. Removing any from a BM25 expression would change rank.
  const candidates = env.CORPUS_LOCAL_PARTITION === undefined ? supported
    : supported.filter(term => !supported.some(other => other.length < term.length && term.includes(other)));
  const match=candidates.map(quote).join(' OR ');
  const scope=where+(scopedDocumentIds.length?' AND '+searchDocumentIdSetSql:'');
  // Keep the same parameter positions in both indexed channels.
  const scopedParams=[...params,...(scopedDocumentIds.length?[JSON.stringify(scopedDocumentIds)]:[])];
  // For a common word, probing the identity table for every trigram hit
  // can touch most of a partition. Build the allowed rowids once from the
  // document index. Unary + keeps SQLite on one ordered MATCH scan rather
  // than restarting MATCH for each allowed rowid. Both sides are integers.
  const postingScope = (channel: "body" | "metadata") => {
    const ids = 'SELECT value FROM json_each(?)';
    const filter = channel === "body"
      ? `+search_body_substrings.rowid IN (SELECT scoped.row_id FROM search_body_identity scoped WHERE scoped.document_id IN (${ids}))`
      : `m.document_id IN (${ids})`;
    let index = 0;
    const sql = partitioned ? scope.replaceAll(searchDocumentIdSetSql, filter) : scope;
    return sql.replace(/\?/g, () => `?${++index}`);
  };
  const matchPosition=scopedParams.length+1;const primary=options.allowActiveDocumentChunkSearch?'1=1':`NOT EXISTS(SELECT 1 FROM retrieval_search_chunks a WHERE a.document_id=d.id AND a.active=1)`;
  // Metadata hits need two representative passages per decision. Seek the first
  // source positions via idx_chunks_doc_order. An active retrieval batch replaces
  // the document passages and uses anchors because it has no chunk_order.
  // Keep the bounded candidates on the outside of the final join. Scanning
  // the identity table here would visit every passage in the partition.
  const lookup=`WITH
    body AS MATERIALIZED (SELECT m.row_id FROM search_body_substrings JOIN search_body_identity m ON m.row_id=search_body_substrings.rowid JOIN documents d ON d.id=m.document_id ${postingScope("body")} AND search_body_substrings MATCH ?${matchPosition} AND ${options.metadataOnly?'0':'1'} AND ((m.source_kind='document' AND ${primary}) OR (m.source_kind='retrieval' AND EXISTS(SELECT 1 FROM retrieval_search_chunks a WHERE a.chunk_id=m.chunk_id AND a.active=1))) ORDER BY search_body_substrings.rowid LIMIT ${substringRecallLimits.body}),
    metadata AS MATERIALIZED (SELECT d.id FROM search_metadata_substrings JOIN search_document_identity m ON m.row_id=search_metadata_substrings.rowid JOIN documents d ON d.id=m.document_id ${postingScope("metadata")} AND search_metadata_substrings MATCH ?${matchPosition} ORDER BY search_metadata_substrings.rowid LIMIT ${substringRecallLimits.metadataDocuments}),
    candidates AS (
      SELECT row_id FROM body
      UNION
      SELECT m.row_id FROM metadata CROSS JOIN search_body_identity m
      WHERE NOT EXISTS (SELECT 1 FROM retrieval_search_chunks a WHERE a.document_id=metadata.id AND a.active=1)
        AND m.row_id IN (
          SELECT x.row_id FROM document_chunks c INDEXED BY idx_chunks_doc_order
          CROSS JOIN search_body_identity x ON x.source_kind='document' AND x.chunk_id=c.id AND x.document_id=c.document_id
          WHERE c.document_id=metadata.id
          ORDER BY c.chunk_order, c.paragraph_anchor, c.citation_anchor, c.id
          LIMIT ${substringRecallLimits.metadataChunksPerDocument}
        )
      UNION
      SELECT m.row_id FROM metadata CROSS JOIN search_body_identity m
      WHERE m.row_id IN (
        SELECT x.row_id FROM retrieval_search_chunks r
        CROSS JOIN search_body_identity x ON x.source_kind='retrieval' AND x.chunk_id=r.chunk_id AND x.document_id=r.document_id
        WHERE r.document_id=metadata.id AND r.active=1
        ORDER BY r.paragraph_anchor, r.citation_anchor, r.section_label, r.chunk_text, r.chunk_id
        LIMIT ${substringRecallLimits.metadataChunksPerDocument}
      )
    )
    SELECT m.chunk_id AS chunkId,d.id AS documentId,d.document_revision AS documentRevision,d.retrieval_revision AS retrievalRevision,d.title,d.citation,d.author_name AS authorName,d.decision_date AS decisionDate,d.file_type AS fileType,d.source_r2_key AS sourceFileRef,d.source_link AS sourceLink,d.index_codes_json AS indexCodesJson,d.rules_sections_json AS rulesSectionsJson,d.ordinance_sections_json AS ordinanceSectionsJson,COALESCE(c.section_label,r.section_label) AS sectionLabel,COALESCE(c.paragraph_anchor,r.paragraph_anchor) AS paragraphAnchor${options.includeParagraphEnd ? ",c.paragraph_anchor_end AS paragraphAnchorEnd" : ""},COALESCE(c.citation_anchor,r.citation_anchor) AS citationAnchor,COALESCE(c.chunk_text,r.chunk_text) AS chunkText,COALESCE(c.created_at,r.created_at) AS createdAt,${trustLabelSql()} AS isTrustedTier,d.searchable_at AS searchableAt,CASE WHEN m.source_kind='document' THEN c.chunk_order ELSE 999999 END AS orderRank
    FROM candidates CROSS JOIN search_body_identity m USING(row_id) JOIN documents d ON d.id=m.document_id LEFT JOIN document_chunks c ON m.source_kind='document' AND c.id=m.chunk_id LEFT JOIN retrieval_search_chunks r ON m.source_kind='retrieval' AND r.chunk_id=m.chunk_id`;
  // Check the phase in the same snapshot as the hits. An absent or unfinished
  // build yields a single null row even when the lookup has no matches.
  const sql = partitioned ? `SELECT hit.* FROM
    (SELECT (SELECT phase FROM search_index_build WHERE singleton=1) AS phase) build
    LEFT JOIN (${lookup}) hit ON build.phase='ready'
    WHERE hit.chunkId IS NOT NULL OR build.phase IS NOT 'ready'` : lookup;
  const rows=await env.DB.prepare(sql).bind(...scopedParams,match).all<ChunkRow>();
  if (partitioned && rows.results[0]?.chunkId === null) {
    throw new SearchIndexUnavailableError('Search index backfill must complete before search is enabled');
  }
  // Every term is tested against the same few fields of each row, so each field is folded once.
  const once=(prepare:(value:string)=>string)=>{const prepared=new Map<string,string>();return (value:string)=>{let result=prepared.get(value);if(result===undefined)prepared.set(value,result=prepare(value));return result;};};
  const fold=once(value=>value.replace(/[A-Z]/g,c=>c.toLowerCase()));
  const word=once(value=>' '+fold(value).replace(/[\n\r.,;:()\-/]/g,' ')+' ');
  const contains=(value:string,term:string,whole=true)=>options.wholeWord&&whole?word(value).includes(' '+fold(term)+' '):fold(value).includes(fold(term));
  const ranked=rows.results.filter(row=>supported.some(term=>[row.chunkText,row.title,row.authorName||''].some(value=>contains(value,term))||contains(row.citation,term,false))).map(row=>{
    env.SEARCH_WORK_BUDGET?.consume('scoringOperations');
    return {...row,lexicalRank:supported.reduce((rank,term)=>rank+(contains(row.title,term)?2.4:0)+(contains(row.citation,term,false)?2:0)+(contains(row.authorName||'',term)?1.9:0)+(contains(row.sectionLabel||'',term)?1.4:0)+(contains(row.chunkText,term)?1:0),0)};
  });
  return ranked.sort((a,b)=>b.lexicalRank-a.lexicalRank||String(b.searchableAt||'').localeCompare(String(a.searchableAt||''))||Number(a.orderRank||0)-Number(b.orderRank||0)||comparePassageOrder(a,b)).slice(0,limit);
}
