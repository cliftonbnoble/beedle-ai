import { assistantOmittedClaimsNote, knownCalendarDate } from "@beedle/shared";
import { ArrowUpRight, BookOpen, Check, Plus } from "lucide-react";
import { useId, useState } from "react";
import type { ChatMessage } from "@/components/assistant-thread-store";
import { originalHref } from "@/lib/workspace-session";
import { omittedClaimLines } from "./omitted-claims";

type Citation = NonNullable<ChatMessage["citations"]>[number];
type Claim = NonNullable<ChatMessage["claims"]>[number];
type Span = Claim["evidence"][number];
type Support = {span: Span; notes: Set<number>; labels: Set<string>};
type Case = {source: Citation; passages: Map<string, Support>};
type Props = {
  message: ChatMessage;
  question: string;
  decisions: Map<string, string>;
  focus: string[];
  restricted: boolean;
  disabled: boolean;
  decisionHref: (doc: string, anchor?: string) => string;
  select: (ids: string[], draft?: string) => void;
  edit: (draft: string) => void;
  clear: () => void;
  search: (draft: string) => void;
};

const headers = [
  "Generated research notes — unverified. Check each claim against its quoted passage and the original decision.",
  "Retrieved excerpts for review. Their relevance to your question has not been verified."
];

// The structured claims determine the evidence. Remove only their exact
// serialized copies, leaving order labels, missing-side warnings and limits.
export function evidenceView(message: ChatMessage) {
  const citations = new Map(message.citations?.map(row => [row.documentId, row]));
  const cases = new Map<string, Case>();
  const notes: Array<{text:string; sources:Citation[]}> = [];
  let remainder = message.content;
  for (const header of headers) if (remainder.startsWith(header + "\n\n")) remainder = remainder.slice(header.length);
  if (message.omittedClaims?.length) remainder = remainder.replace(assistantOmittedClaimsNote, "");
  let incomplete = false;
  for (const claim of message.claims ?? []) {
    const marker = "[" + [...new Set(claim.evidence.map(row => row.evidenceId))].join(", ") + "]";
    const rendered = claim.text + " " + marker;
    const position = remainder.indexOf(rendered);
    let label = "";
    if (position !== -1) {
      const before = remainder.slice(0,position);
      label = before.match(/(?:^|\n\n)((?:Ruling on the rent increase|Refund order|Order continued) · [^\n]+\n|Effective date in the cited order: )$/)?.[1] ?? "";
      remainder = before.slice(0,before.length-label.length) + remainder.slice(position+rendered.length);
    }
    if (!claim.evidence.length || claim.evidence.some(span => !citations.has(span.documentId) ||
        !span.occurrenceVerified || !span.quote.trim() || span.end <= span.start ||
        span.excerpt.slice(span.start,span.end) !== span.quote)) {
      incomplete = true;
      continue;
    }
    const sources = [...new Set(claim.evidence.map(span=>citations.get(span.documentId)!))];
    const isQuote = claim.evidence.some(span=>span.quote === claim.text);
    const number = claim.status === "unverified" && !isQuote
      ? notes.push({text:claim.text, sources}) : undefined;
    for (const span of claim.evidence) {
      const source = citations.get(span.documentId)!;
      const item = cases.get(span.documentId) ?? {source,passages:new Map<string,Support>()};
      cases.set(span.documentId,item);
      const key = JSON.stringify([span.chunkId,span.paragraphAnchor,span.start,span.end,span.quote]);
      const row = item.passages.get(key) ?? {span,notes:new Set<number>(),labels:new Set<string>()};
      if (number) row.notes.add(number);
      if (label) row.labels.add(label.trim().replace(/:$/,""));
      item.passages.set(key,row);
    }
  }
  const other = [...new Map(message.retrievedSources?.map(row=>[row.documentId,row])).values()]
    .filter(row=>!citations.has(row.documentId));
  return {cases:[...cases.values()],notes,other,incomplete,remainder:remainder.trim()};
}

const caseLabel = (source:Citation) => source.referenceNumber ? "Case "+source.referenceNumber : source.citation;
function Passage({id,quote}:{id:string;quote:string}) {
  const [expanded,setExpanded] = useState(false);
  const long = quote.length > 480;
  return <>
    <blockquote id={id} tabIndex={-1} className={long && !expanded ? "quote-preview" : undefined}
      onFocus={()=>{if (long) setExpanded(true)}}>{quote}</blockquote>
    {long && <button type="button" aria-controls={id} aria-expanded={expanded}
      onClick={()=>setExpanded(value=>!value)}>{expanded?"Show less":"Show full quotation"}</button>}
  </>;
}

export function EvidenceReply({message,question,decisions,focus,restricted,disabled,decisionHref,select,edit,clear,search}: Props) {
  const {cases,notes,other,incomplete,remainder} = evidenceView(message);
  const omitted = omittedClaimLines(message.omittedClaims ?? []);
  const count = omitted.reduce((sum,line)=>sum+line.count,0);
  const context = message.retrievalContext;
  const clarification = context?.clarification || message.fallbackReason === "clarification_required";
  const noEvidence = !cases.length && !clarification;
  const choices = message.referenceContext?.referenceDocumentIds ?? [];
  const filters=message.effectiveScope;
  const ids = cases.map(item=>item.source.documentId);
  const first = cases[0]?.source;
  const retrieved = new Set([...ids,...(message.retrievedSources ?? []).map(row=>row.documentId)]);
  const reply = useId();
  const anchor = (item:number,passage:number)=>reply+"-quote-"+item+"-"+passage;
  function showEvidence(doc:string,note:number) {
    const item = cases.findIndex(row=>row.source.documentId===doc);
    if (item<0) return;
    const passage = [...cases[item]!.passages.values()].findIndex(row=>row.notes.has(note));
    const element = document.getElementById(anchor(item,passage));
    element?.focus({preventScroll:true});
    element?.scrollIntoView({block:"center"});
  }
  const suggestions = first && !incomplete ? [
    {text:"What evidence did the decision rely on?",ids:[first.documentId],label:"Evidence in "+caseLabel(first)},
    cases.length>1 ? {text:"Compare the remedies in these decisions. What was requested and what was actually ordered?",ids,label:"Compare remedies"}
      : {text:"What did the final order require, and were there any conditions?",ids,label:"Explain the order"}
  ] : [];
  return <div className="research-reply">
    {noEvidence && <p className="research-lead">I couldn’t find a supporting passage in this search.</p>}
    {remainder && !/^No source excerpts supported an answer in this bounded search\.[^\n]*$/.test(remainder) &&
      <p className={clarification?"research-lead":"research-caution"}>{remainder}</p>}
    {incomplete && <p className="research-caution" role="alert">Some evidence could not be matched to its source. Run the question again before relying on this answer.</p>}
    {notes.map(({text,sources},i)=><p className="research-lead" key={i}>
      {notes.length>1 && <strong>Note {i+1} · </strong>}{text} {sources.map(source=><button type="button" key={source.documentId} className="research-ref"
        onClick={()=>showEvidence(source.documentId,i+1)}>
        {caseLabel(source)}{source.referenceNumber && source.citation!==caseLabel(source) ? " · "+source.citation : ""}</button>)}
    </p>)}
    {count>0 && <p className="research-caution">{count} generated {count===1?"claim was":"claims were"} left out after evidence checks. {omitted.map(line=><span key={line.text}>{omitted.length>1 ? line.count+" × " : ""}{line.text} </span>)}</p>}
    {cases.length>0 && <>
      <h3>{notes.length?"Cases behind this answer":"Passages from the decisions"}</h3>
      <p className="research-muted">{notes.length?"Research notes can miss context. Check the words of each decision.":"These excerpts may help. Check their relevance to your question."}</p>
      <p className="research-muted"><strong>{cases.length} quoted{message.retrievedSources?.length ? " · "+retrieved.size+" retrieved" : ""}</strong>
        {other.length>0 && " Other decisions may reach a different result. See How I searched."}</p>
      <div className="research-cases">
        {cases.map(({source,passages},item)=>{
          const {documentId:id,citation,title}=source;
          const date=knownCalendarDate(source.decisionDate);
          const selected=focus.includes(id);
          const original=originalHref(id,source.sourceLink);
          return <article key={id} className="research-case">
            <header><span>{caseLabel(source)}</span><strong>{citation}</strong></header>
            {source.corpusTier==='provisional' && <p className="research-muted">Unreviewed record</p>}
            {date && <p className="research-muted">Decision date · <time dateTime={date}>{date}</time></p>}
            {title && title!==citation && <p className="research-title">{title}</p>}
            {[...passages].map(([key,{span,labels,notes:links}],passage)=><figure key={key}>
              <figcaption>{[...labels,span.sectionLabel].join(" · ")}
                {notes.length>1 && links.size>0 ? " · Note "+[...links].join(", ") : ""}</figcaption>
              <Passage id={anchor(item,passage)} quote={span.quote}/>
              <a href={decisionHref(id,span.paragraphAnchor)} target="_blank" rel="noopener noreferrer">Read passage <ArrowUpRight size={14} aria-hidden="true"/></a>
            </figure>)}
            <footer>
              {!original && <span className="research-muted">Original unavailable</span>}
              {original && <a href={original} target="_blank" rel="noopener noreferrer"><BookOpen size={15} aria-hidden="true"/> Open original</a>}
              <button type="button" aria-pressed={selected} disabled={disabled}
                onClick={()=>select(selected?focus.filter(value=>value!==id):[id])}>
                {selected?<Check size={14} aria-hidden="true"/>:<Plus size={14} aria-hidden="true"/>}
                {selected?"Focused":"Ask about this case"}</button>
              {!selected && focus.length>0 && focus.length<8 &&
                <button type="button" disabled={disabled} onClick={()=>select([...focus,id])}>Compare with focused</button>}
            </footer>
          </article>;
        })}
      </div>
    </>}
    <details className="research-method">
      <summary>How I searched</summary>
      <p>{message.scopeLabel}</p>
      {context?.query && <p>{context.queryTruncated?"Shortened search":"Search terms"} · {context.query}</p>}
      {context?.queryTruncated && <p>The full question was retained for the answer. Restate any missing issue.</p>}
      {context?.scopeChanged && <p>The filters changed since the previous answer.</p>}
      {context && <p>Case selection · {context.resolution.replaceAll("_"," ")}</p>}
      {context?.unrepresentedDocumentIds.length ? <p>Some focused cases had no passages in these results.</p> : null}
      {!!filters?.judgeNames?.length && <p>Judges · {filters.judgeNames.join(", ")}</p>}
      {!!filters?.indexCodes?.length && <p>Index codes · {filters.indexCodes.join(", ")}</p>}
      {message.evidenceCapturedAt && <p>Retrieved {new Date(message.evidenceCapturedAt).toLocaleString()}</p>}
      {other.length>0 && <><strong>Also retrieved · not cited</strong>
        {other.map(source=><p key={source.documentId}><a href={decisionHref(source.documentId)} target="_blank" rel="noopener noreferrer">{caseLabel(source)} · {source.title}</a></p>)}</>}
    </details>
    <div className="research-actions">
      {suggestions.map(s=><button key={s.label} type="button" disabled={disabled} onClick={()=>select(s.ids,s.text)}>{s.label}</button>)}
      {clarification && choices.map((id,i)=><button key={id} type="button" disabled={disabled}
        onClick={()=>select([id],question)}>Case {i+1}{decisions.has(id)?" · "+decisions.get(id):""}</button>)}
      {(noEvidence || clarification) && <>
        <button type="button" disabled={disabled} onClick={()=>edit(question)}>Edit question</button>
        {restricted && <button type="button" disabled={disabled} onClick={clear}>Clear active filters</button>}
        {question.trim() && <button type="button" disabled={disabled} onClick={()=>search(question)}>Search these words</button>}
      </>}
    </div>
  </div>;
}
