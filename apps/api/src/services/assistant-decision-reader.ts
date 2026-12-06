import type {Env} from '../lib/types';
import {assertCorpusPartitionRevisions,documentPartitionEnvironment} from './corpus-partitions';
import {publishedDocumentSql,trustLabelSql} from './publication-policy';
import {json} from '../lib/http';

const privateHeaders={'cache-control':'private, no-store','x-content-type-options':'nosniff'};
const unavailable=()=>json({error:'Decision unavailable'},{status:404,headers:privateHeaders});

function escapeHtml(text: string) {
  return text.replace(/[&<>"']/g, char => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[char]!));
}

export async function decisionPage(env: Env, id: string) {
  await assertCorpusPartitionRevisions(env);
  const local = await documentPartitionEnvironment(env, id);
  const decision = await local.DB.prepare(`SELECT title,citation,decision_date AS date,
      ${trustLabelSql()} AS isTrusted FROM documents d WHERE id=? AND ${publishedDocumentSql()}`)
      .bind(id).first<{title:string;citation:string;date:string|null;isTrusted:number}>();
  if (!decision) return unavailable();
  const rows = await local.DB.prepare(`SELECT s.heading,p.anchor,substr(p.text,1,1800) AS text
    FROM document_sections s JOIN section_paragraphs p ON p.section_id=s.id
    WHERE s.document_id=? ORDER BY s.section_order,p.paragraph_order LIMIT 121`)
    .bind(id).all<{heading:string;anchor:string;text:string}>();
  await assertCorpusPartitionRevisions(env);
  if (!rows.success) return json({error:'Decision text is unavailable'}, {status:503,headers:privateHeaders});
  const title = escapeHtml(decision.title);
  const truncated = rows.results.length > 120;
  const sections: Array<{heading:string;paragraphs:Array<{anchor:string;text:string}>}> = [];
  for (const row of rows.results.slice(0,120)) {
    let current = sections.at(-1);
    if (!current || current.heading !== row.heading) {
      current = {heading:row.heading,paragraphs:[]};
      sections.push(current);
    }
    current.paragraphs.push({anchor:row.anchor,text:row.text});
  }
  const rendered = sections.map(section => `<section><h2>${escapeHtml(section.heading)}</h2>${
    section.paragraphs.map(p => `<p${p.anchor ? ` id="${escapeHtml(p.anchor)}"` : ''}>${escapeHtml(p.text)}</p>`).join('')
  }</section>`).join('');
  const truncationNote = truncated
    ? '<p><em>Showing the first 120 indexed paragraphs. Download the original decision above to view the full document.</em></p>'
    : '';
  return new Response(`<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>${title}</title>
    <main><h1>${title}</h1><p>${escapeHtml(decision.citation)} · ${decision.isTrusted === 1 ? 'Trusted decision' : 'Published provisional decision'}</p>
    <p><a href="/ingest/assistant/decisions/${encodeURIComponent(id)}/original">Download original decision</a></p>
    <p>Indexed text excerpts</p>${rendered}${truncationNote}</main></html>`, {
     headers:{...privateHeaders,'content-type':'text/html; charset=utf-8','x-robots-tag':'noindex, nofollow',
       'referrer-policy':'no-referrer','content-security-policy':"default-src 'none'; base-uri 'none'; frame-ancestors 'none'"}});
}
