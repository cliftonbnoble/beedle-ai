"use client";

import { Suspense, type FormEvent, useEffect, useMemo, useRef, useState } from "react";
import { assistantGenerationStatus, assistantChatRequestSchema, assistantContextWindow, assistantContextLimits, assistantQuestionError, boundAssistantRetrievalQuery, canonicalIndexCodeOptions } from "@beedle/shared";
import { dedupeIndexCodeOptions } from "@/lib/ui-helpers";
import { ArrowUp, X } from "lucide-react";
import {
  acceptedChatTurns,
  createMessage,
  deriveThreadTitle,
  failedAssistantRequest,
  type ChatMessage,
  type ConversationThread
} from "@/components/assistant-thread-store";
import { browserAssistantStore, useAssistantThreads, newAssistantThread } from "@/components/assistant-thread-browser";
import type { AssistantSnapshot } from "@/components/assistant-live-store";
import { ApiError, runAssistantChat } from "@/lib/api";
import { protectedAssistant } from "@/lib/deployment";
import { useAssistantNavigation } from "@/lib/assistant-navigation";
import { AssistantAnswer } from "./assistant-answer";

const exampleQuestions = [
  "What kinds of repair problems have led to rent reductions?",
  "What evidence did the Board consider when deciding rent increases?"
];

function buildDecisionHref(documentId: string, message: ChatMessage, paragraphAnchor?: string) {
  if (protectedAssistant) return `/ingest/assistant/decisions/${encodeURIComponent(documentId)}`;
  const scope = message.effectiveScope;
  const source = message.citations?.find(citation => citation.documentId === documentId)
    ?? message.retrievedSources?.find(citation => citation.documentId === documentId);
  const includeProvisional = source?.corpusTier === "provisional" || scope?.approvedOnly === false;
  const params = new URLSearchParams();
  const boundedQuery = boundAssistantRetrievalQuery(message.query || "").query;
  if (boundedQuery.length >= 2) params.set("query", boundedQuery);
  params.set("corpusMode", includeProvisional ? "trusted_plus_provisional" : "trusted_only");
  params.set("limit", "20");
  params.set("approvedOnly", includeProvisional ? "0" : "1");
  for (const code of scope?.indexCodes || message.indexCodes || []) params.append("indexCode", code);
  for (const judge of scope?.judgeNames || []) params.append("judgeName", judge);
  if (scope?.indexCodeOperator) params.set("indexCodeOperator", scope.indexCodeOperator);
  params.set("fileType", "decision_docx");
  for (const key of ["jurisdiction", "rulesSection", "ordinanceSection", "partyName", "decisionSeries", "fromDate", "toDate"] as const) {
    if (scope?.[key]) params.set(key, scope[key]);
  }
  const fragment = paragraphAnchor ? `#${encodeURIComponent(paragraphAnchor)}` : "";
  return `/search/decision/${encodeURIComponent(documentId)}?${params.toString()}${fragment}`;
}

function assistantScopeLabel(indexCodes: string[]) {
  if (indexCodes.length === 0) return "All decisions";
  if (indexCodes.length === 1) return `Index code ${indexCodes[0] || ""}`;
  return `${indexCodes.length} index codes`;
}

function toApiMessages(messages: ConversationThread["messages"]) {
  return assistantContextWindow(messages).messages;
}

function publicGenerationStatus(message: ChatMessage) {
  if (!message.fallbackReason || ["no_evidence", "clarification_required"].includes(message.fallbackReason)) return null;
  const passages = message.claims?.some(claim => claim.evidence.length) || message.citations?.length
    ? " You can still read the retrieved passages below."
    : "";
  if (message.fallbackReason === "provider_rate_limited") {
    return `The answer service is temporarily rate limited.${passages}`;
  }
  if (message.fallbackReason === "compute_limited") {
    return `The Assistant reached a temporary answer limit.${passages}`;
  }
  return `The Assistant couldn’t generate an answer.${passages}`;
}

function thinkingDots() {
  return (
    <span style={{ display: "inline-flex", gap: "0.28rem", alignItems: "center" }}>
      {[0, 1, 2].map((index) => (
        <span
          key={index}
          style={{
            width: "0.42rem",
            height: "0.42rem",
            borderRadius: "999px",
            background: "rgba(23, 77, 130, 0.45)",
            animation: `assistant-thinking 1.1s ${index * 0.12}s infinite ease-in-out`
          }}
        />
      ))}
    </span>
  );
}

export default function CaseAssistantPage() {
  return (
    <Suspense fallback={<main className="page-shell" data-assistant-surface={protectedAssistant ? "operator" : "app"}><section className="card" style={{ padding: "1.25rem" }}>Loading assistant…</section></main>}>
      <CaseAssistantPageInner />
    </Suspense>
  );
}

function CaseAssistantPageInner() {
  const { params: searchParams, navigate } = useAssistantNavigation();
  const searchKey = searchParams.toString();
  const requestedThreadId = searchParams.get("thread") || "";
  const wantsNew = searchParams.get("new") === "1";
  const chatStore = useAssistantThreads();
  const handledMoves = useRef(new Set<string>());
  const handledNewKey = useRef<string | null>(null);
  const drafts = useRef(new Map<string, string>());
  const activeThread = wantsNew ? null
    : chatStore.threads.find(thread => thread.id === requestedThreadId) ?? chatStore.threads[0] ?? null;

  useEffect(() => {
    if (!chatStore.hydrated) return;
    let relocatedId = requestedThreadId;
    for (const move of chatStore.relocations) {
      if (handledMoves.current.has(move.id)) continue;
      if (relocatedId === move.from) relocatedId = move.to;

      const draft = drafts.current.get(move.from);
      if (draft !== undefined) {
        drafts.current.set(move.to, draft);
        drafts.current.delete(move.from);
      }
    }
    handledMoves.current = new Set(chatStore.relocations.map(move => move.id));
    const currentThreads = browserAssistantStore().snapshot().threads;
    for (const id of drafts.current.keys()) {
      if (!currentThreads.some(thread => thread.id === id)) drafts.current.delete(id);
    }

    if (wantsNew) {
      if (handledNewKey.current !== searchKey) {
        handledNewKey.current = searchKey;
        navigate(newAssistantThread().id, true);
      }
      return;
    }

    handledNewKey.current = null;
    if (relocatedId !== requestedThreadId) navigate(relocatedId, true);
    else if (!currentThreads.some(thread => thread.id === requestedThreadId)) {
      // The live snapshot already contains a new thread if a prior effect created it.
      navigate((currentThreads[0] ?? newAssistantThread()).id, true);
    }
  }, [chatStore.hydrated, chatStore.relocations, chatStore.threads, navigate, requestedThreadId, searchKey, wantsNew]);

  return <AssistantThreadView key={activeThread?.id ?? "loading"} chatStore={chatStore} activeThread={activeThread}
    initialDraft={activeThread ? drafts.current.get(activeThread.id) ?? "" : ""}
    onDraftChange={value => {
      if (!activeThread) return;
      if (value) drafts.current.set(activeThread.id, value);
      else drafts.current.delete(activeThread.id);
    }} />;
}

function AssistantThreadView({ chatStore, activeThread, initialDraft, onDraftChange }: {
  chatStore: AssistantSnapshot;
  activeThread: ConversationThread | null;
  initialDraft: string;
  onDraftChange: (value: string) => void;
}) {
  const [indexCodeFilterText, setIndexCodeFilterText] = useState("");
  const [isIndexCodeModalOpen, setIsIndexCodeModalOpen] = useState(false);
  const [judgeFilterText, setJudgeFilterText] = useState(() => (activeThread?.judgeNames ?? []).join("; "));
  const [draft, setDraftText] = useState(initialDraft);
  const [error, setError] = useState<string | null>(null);
  const [streamingState, setStreamingState] = useState<{ messageId: string; visibleChars: number } | null>(null);
  const [composerOverflow, setComposerOverflow] = useState<"hidden" | "auto">("hidden");
  const indexCodeDialogRef = useRef<HTMLDialogElement | null>(null);
  const indexCodeInputRef = useRef<HTMLInputElement | null>(null);
  const addIndexCodeRef = useRef<HTMLButtonElement | null>(null);
  const scrollerRef = useRef<HTMLDivElement | null>(null);
  const composerRef = useRef<HTMLTextAreaElement | null>(null);
  const dedupedIndexCodeOptions = useMemo(() => dedupeIndexCodeOptions(canonicalIndexCodeOptions), []);
  const filteredIndexCodeOptions = useMemo(() => {
    const filter = indexCodeFilterText.trim().toLowerCase();
    if (!filter) return dedupedIndexCodeOptions;
    return dedupedIndexCodeOptions.filter((option) =>
      [option.code, option.description, option.ordinance, option.rules].some((value) => value.toLowerCase().includes(filter))
    );
  }, [dedupedIndexCodeOptions, indexCodeFilterText]);
  const groupedIndexCodeOptions = useMemo(() => {
    const groups = new Map<string, Array<(typeof canonicalIndexCodeOptions)[number]>>();
    for (const option of filteredIndexCodeOptions) {
      const family = option.code.match(/^[A-Za-z]+/)?.[0] || "#";
      const current = groups.get(family) || [];
      current.push(option);
      groups.set(family, current);
    }
    return Array.from(groups.entries()).sort((a, b) => a[0].localeCompare(b[0]));
  }, [filteredIndexCodeOptions]);

  const messages = activeThread?.messages || [];
  const isEmpty = messages.length === 0 && !activeThread?.interrupted;
  const indexCodes = activeThread?.indexCodes ?? [];
  const judgeNames = [...new Set(activeThread?.judgeNames)];
  const focusedIds = activeThread?.selectedDocumentIds ?? [];
  const activeFilterCount = indexCodes.length + judgeNames.length + focusedIds.length;
  const decisionTitles = useMemo(() => {
    const titles = new Map<string, string>();
    for (const message of activeThread?.messages ?? []) {
      for (const source of [...(message.retrievedSources ?? []), ...(message.citations ?? [])]) {
        titles.set(source.documentId, source.title);
      }
    }
    return titles;
  }, [activeThread?.messages]);
  const loading = messages.some(message=>message.pending);
  const questionError = assistantQuestionError(draft);
  const draftLength = draft.trim().length;
  const showQuestionCount = draftLength >= assistantContextLimits.messageChars * 0.9;
  const visibleQuestionError = draftLength > 0 ? questionError : null;
  const questionDescription = [
    showQuestionCount ? "assistant-question-count" : null,
    visibleQuestionError ? "assistant-question-error" : null
  ].filter(Boolean).join(" ") || undefined;
  const canSend = Boolean(activeThread) && !questionError && !loading;
  const historyContext = useMemo(() => assistantContextWindow(acceptedChatTurns(activeThread?.messages ?? [])), [activeThread?.messages]);

  function setDraft(value: string) {
    setDraftText(value);
    onDraftChange(value);
  }

  useEffect(() => {
    if (!composerRef.current) return;
    composerRef.current.style.height = "0px";
    const nextHeight = Math.min(composerRef.current.scrollHeight, 140);
    composerRef.current.style.height = `${nextHeight}px`;
    setComposerOverflow(composerRef.current.scrollHeight > 140 ? "auto" : "hidden");
  }, [draft]);

  useEffect(()=>{
    const names = activeThread?.judgeNames ?? [];
    setJudgeFilterText(current => JSON.stringify(current.split(";").map(name => name.trim()).filter(Boolean)) === JSON.stringify(names)
      ? current : names.join("; "));
  }, [activeThread?.judgeNames]);

  useEffect(() => {
    const dialog = indexCodeDialogRef.current;
    if (!isIndexCodeModalOpen || !dialog) return;
    const previousOverflow = document.body.style.overflow;
    const opener = addIndexCodeRef.current;
    dialog.showModal();
    indexCodeInputRef.current?.focus();
    document.body.style.overflow = "hidden";
    return () => {
      dialog.close();
      document.body.style.overflow = previousOverflow;
      opener?.focus();
    };
  }, [isIndexCodeModalOpen]);

  useEffect(() => {
    const scroller = scrollerRef.current;
    if (!scroller) return;
    const lastMessage = messages.at(-1);
    const lastTurnHeight = scroller.lastElementChild?.getBoundingClientRect().height ?? 0;
    // Keep the beginning of a long completed answer visible when it arrives.
    const showAnswerStart = !protectedAssistant && lastMessage?.role === "assistant"
      && !lastMessage.pending && lastTurnHeight > scroller.clientHeight;
    scroller.scrollTo({
      top: showAnswerStart ? scroller.scrollHeight - lastTurnHeight : scroller.scrollHeight,
      behavior: protectedAssistant ? "smooth" : "instant"
    });
  }, [messages, streamingState]);

  function updateThread(threadId: string, updater: (thread: ConversationThread) => ConversationThread) {
    browserAssistantStore().update(threadId,updater);
  }

  useEffect(() => {
    const lastMessage = activeThread?.messages[activeThread.messages.length - 1];
    if (!activeThread || !lastMessage || lastMessage.role !== "assistant" || lastMessage.pending || !lastMessage.streaming) {
      return;
    }

    if (!streamingState || streamingState.messageId !== lastMessage.id) {
      setStreamingState({ messageId: lastMessage.id, visibleChars: 0 });
      return;
    }

    if (streamingState.visibleChars >= lastMessage.content.length) {
      updateThread(activeThread.id, (thread) => ({
        ...thread,
        messages: thread.messages.map((message) =>
          message.id === lastMessage.id ? { ...message, streaming: false } : message
        )
      }));
      setStreamingState(null);
      return;
    }

    const step =
      lastMessage.content.length > 2200
        ? 28
        : lastMessage.content.length > 1200
          ? 18
          : lastMessage.content.length > 600
            ? 12
            : 7;

    const timeout = window.setTimeout(() => {
      setStreamingState((current) =>
        current && current.messageId === lastMessage.id
          ? {
              ...current,
              visibleChars: Math.min(lastMessage.content.length, current.visibleChars + step)
            }
          : current
      );
    }, 12);

    return () => window.clearTimeout(timeout);
  }, [activeThread, streamingState]);

  function addIndexCode(code: string) {
    if(!activeThread)return;
    if(indexCodes.length>=50&&!indexCodes.includes(code)){setError("Choose up to 50 index codes.");return;}
    updateThread(activeThread.id,thread=>thread.indexCodes.includes(code)?thread:{...thread,indexCodes:[...thread.indexCodes,code],updatedAt:Date.now()});
  }

  function removeIndexCode(code: string) {
    if(activeThread)updateThread(activeThread.id,thread=>({...thread,indexCodes:thread.indexCodes.filter(value=>value!==code),updatedAt:Date.now()}));
  }

  function clearFilters() {
    if (!activeThread) return;
    setJudgeFilterText("");
    setError(null);
    updateThread(activeThread.id, thread => ({
      ...thread, indexCodes: [], judgeNames: [], selectedDocumentIds: [], updatedAt: Date.now()
    }));
  }

  function removeJudge(name: string) {
    if (!activeThread) return;
    const names = judgeNames.filter(judge => judge !== name);
    setJudgeFilterText(names.join("; "));
    setError(null);
    updateThread(activeThread.id, thread => ({
      ...thread, judgeNames: thread.judgeNames?.filter(judge => judge !== name), updatedAt: Date.now()
    }));
  }

  function setFocusedDecision(documentId:string,selected:boolean) {
    if(!activeThread)return;
    const ids=activeThread.selectedDocumentIds||[];
    if(selected && ids.length>=8){setError("Focus up to eight decisions at a time.");return;}
    updateThread(activeThread.id,thread=>({...thread,selectedDocumentIds:selected?[...new Set([...ids,documentId])]:ids.filter(id=>id!==documentId),updatedAt:Date.now()}));
  }

  async function sendMessage(content: string) {
    if (!activeThread) return;
    const store = browserAssistantStore();
    const thread = store.snapshot().threads.find(item => item.id === activeThread.id);
    if (!thread || thread.messages.some(message => message.pending)) return;
    const trimmed = content.trim();
    const validation = assistantQuestionError(content);
    if (validation) {
      if (!trimmed) setError(validation);
      return;
    }

    const userMessage = createMessage("user", trimmed);
    const history=acceptedChatTurns(thread.messages);
    const previousAssistant=[...history].reverse().find(message=>message.role==="assistant" && !message.pending);
    const request=assistantChatRequestSchema.safeParse({messages:toApiMessages([...history,userMessage]),
      filters:{indexCodes:thread.indexCodes,judgeNames:judgeFilterText.split(";").map(name=>name.trim()).filter(Boolean),documentIds:thread.selectedDocumentIds?.length?thread.selectedDocumentIds:undefined},
      previousResearch:previousAssistant?.referenceContext||undefined,limit:6});
    if(!request.success){setError(request.error.issues.map(issue=>issue.message).join("; "));return;}
    const pendingMessage = createMessage("assistant", "Thinking through the corpus…", { pending: true });
    const nextMessages = [...thread.messages.map(message=>message.streaming?{...message,streaming:false}:message), userMessage, pendingMessage];

    store.update(thread.id, current => ({
      ...current,
      title: deriveThreadTitle(nextMessages),
      updatedAt: Date.now(),
      interrupted:false,
      messages: nextMessages
    }));

    setDraft("");
    setError(null);

    try {
      const response = await runAssistantChat(request.data);

      const assistantMessage = createMessage("assistant", response.answer, {
          effectiveScope:response.effectiveScope,referenceContext:response.referenceContext,
          retrievalContext:response.retrievalContext,
          citations: response.citations, claims: response.claims, retrievedSources: response.retrievedSources, evidenceStatus: response.evidenceStatus,assessmentVersion:response.assessmentVersion,
          evidenceCapturedAt: response.evidenceCapturedAt,evidenceCorpusRevision: response.evidenceCorpusRevision,
          model: response.model,fallbackReason:response.fallbackReason,
          scopeLabel: response.scopeLabel,
          query: response.retrievalContext?.query || boundAssistantRetrievalQuery(trimmed).query,
          indexCodes: thread.indexCodes,
          streaming: protectedAssistant
        });
      store.complete(pendingMessage.id, assistantMessage);
    } catch (nextError) {
      const denied = protectedAssistant && nextError instanceof ApiError && nextError.status === 403 && nextError.message === "Operator access required";
      const message = denied ? "Return to the signed-in Assistant tab and send your question again. Your previous case is saved."
        : nextError instanceof Error ? nextError.message : "Please try again.";
      const assistantMessage = createMessage(
          "assistant",
          `I couldn't complete that chat request yet. ${message}`,
          { assessmentVersion: "claims-1", evidenceStatus: "no_evidence", fallbackReason: denied ? "operator_access_required" : "request_failed",
            scopeLabel: assistantScopeLabel(thread.indexCodes), query: boundAssistantRetrievalQuery(trimmed).query, indexCodes: thread.indexCodes }
        );
      store.complete(pendingMessage.id, assistantMessage);
    }
  }

  async function onSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    await sendMessage(draft);
  }

  return (
    <main className="page-shell case-assistant-layout assistant-workspace" data-assistant-surface={protectedAssistant ? "operator" : "app"}>
      <section className="page-hero" style={{ marginBottom: "0.08rem", alignItems: "start" }}>
        <div>
          <h2 className="page-title" style={{ fontSize: "clamp(1.55rem, 2.7vw, 2.1rem)" }}>Assistant</h2>
        </div>
      </section>

      <section
        className="card"
        style={{
          padding: 0,
          overflow: "hidden",
          minHeight: 0,
          height: "100%",
          display: "grid",
          gridTemplateRows: isEmpty ? "auto minmax(0, 1fr)" : "minmax(0, 1fr) auto auto"
        }}
      >
        <div
          ref={scrollerRef}
          style={{
            overflowY: "auto",
            minHeight: 0,
            padding: "0.22rem 0.52rem 0.02rem",
            display: isEmpty ? "none" : "flex",
            flexDirection: "column",
            alignItems: "stretch",
            gap: "0.42rem",
            overflowWrap: "anywhere",
            background: "linear-gradient(180deg, rgba(246, 248, 251, 0.72), rgba(255, 255, 255, 0.98))"
          }}
        >
          {activeThread?.interrupted?<p role="status">A response was pending when this chat was saved. Only its original tab can finish that request. Restate the question if that tab was closed.</p>:null}
          {messages.map((message) => {
            const isAssistant = message.role === "assistant";
            const isStreaming = message.streaming && streamingState?.messageId === message.id;
            const completed = isAssistant && !message.pending && !message.streaming;
            const structuredAnswer = completed && !protectedAssistant && Boolean(message.claims?.length);
            const generationStatus = completed && !failedAssistantRequest(message)
              ? protectedAssistant ? assistantGenerationStatus(message.fallbackReason) : publicGenerationStatus(message)
              : null;
            const renderedContent = message.pending
              ? ""
              : isStreaming
                ? message.content.slice(0, streamingState?.visibleChars || 0)
                : message.content;

            return (
              <div
                key={message.id}
                style={{
                  display: "grid",
                  justifyItems: isAssistant ? "start" : "end"
                }}
              >
                <article
                  style={{
                    width: isAssistant ? "min(100%, 56rem)" : "fit-content",
                    maxWidth: isAssistant ? "100%" : "min(100%, 42rem)",
                    borderRadius: isAssistant ? "18px 18px 18px 8px" : "18px 18px 8px 18px",
                    border: isAssistant ? "1px solid rgba(24, 38, 56, 0.08)" : "1px solid rgba(20, 93, 160, 0.12)",
                    background: isAssistant ? "white" : "rgba(20, 93, 160, 0.09)",
                    padding: isAssistant ? "0.82rem 0.95rem" : "0.42rem 0.72rem 0.5rem",
                    boxShadow: isAssistant ? "0 10px 24px rgba(24, 38, 56, 0.05)" : "none"
                  }}
                >
                  <div style={{ display: "flex", justifyContent: "space-between", gap: "0.55rem", marginBottom: isAssistant ? "0.36rem" : "0.08rem", alignItems: "center", flexWrap: "wrap" }}>
                    <strong
                      style={{
                        fontSize: isAssistant ? "0.79rem" : "0.72rem",
                        letterSpacing: isAssistant ? "0.02em" : "0.08em",
                        color: isAssistant ? "#174d82" : "var(--muted)"
                      }}
                    >
                      {isAssistant ? "ASSISTANT" : "YOU"}
                    </strong>
                    {isAssistant && message.scopeLabel ? (
                      <span style={{ color: "var(--muted)", fontSize: "0.76rem" }}>{message.scopeLabel}</span>
                    ) : null}
                  </div>

                  {generationStatus ? <p className="assistant-generation-status" role="status">{generationStatus}</p> : null}
                  {structuredAnswer ? (
                    <AssistantAnswer message={message} decisionHref={(id, anchor) => buildDecisionHref(id, message, anchor)} />
                  ) : (
                    <div role={completed && failedAssistantRequest(message) ? "alert" : undefined}
                      style={{ whiteSpace: "pre-wrap", lineHeight: 1.68, fontSize: isAssistant ? "0.98rem" : "0.95rem" }}>
                      {message.pending ? <span role="status" aria-label="Finding decisions">{thinkingDots()}</span> : renderedContent}
                      {isStreaming ? <span className="assistant-stream-cursor" /> : null}
                    </div>
                  )}
                  {isAssistant && !message.pending && !message.streaming && message.assessmentVersion!=="claims-1" ? (
                    <p>Saved legacy response. Its claims and source links were not checked by the current evidence checks.</p>
                  ):null}
                  {isAssistant && !message.pending && !message.streaming && message.retrievalContext?.queryTruncated ? (
                    <details><summary>Search used a shortened question</summary>
                      <p>The full question was retained for the answer. Restate specific issues if these search terms missed important facts.</p>
                      <p style={{whiteSpace:"pre-wrap"}}>{message.retrievalContext.query}</p>
                    </details>
                  ):null}
                  {isAssistant && !message.pending && !message.streaming && message.retrievalContext ? (
                    <details><summary>Applied search and case scope</summary>
                      <p>{message.scopeLabel}</p><p>Resolution: {message.retrievalContext.resolution.replaceAll("_"," ")}</p>
                      {message.retrievalContext.clarification?<p>{message.retrievalContext.clarification}</p>:<p>{message.retrievalContext.query}</p>}
                      {message.retrievalContext.scopeChanged?<p>Filters changed since the preceding answer.</p>:null}
                      {message.retrievalContext.unrepresentedDocumentIds.length?<p>Some focused decisions have no passages in this bounded result set.</p>:null}
                    </details>
                  ):null}
                  {protectedAssistant && completed && message.claims?.length ? (
                    <details><summary>Claims and quoted evidence — review required</summary>
                      {message.evidenceCapturedAt?<p>Evidence retrieved {new Date(message.evidenceCapturedAt).toLocaleString()}. Review the current original decision before relying on this saved response.</p>:null}
                      {message.claims.map(claim=><article key={claim.id} style={{padding:"0.5rem 0"}}>
                        <p>{claim.status === "source_excerpt" ? "Retrieved excerpt; relevance requires review." : "Unverified claim; quote occurrence does not establish support."}</p>
                        <p>{claim.text}</p>
                        {claim.evidence.map(span=><blockquote key={span.evidenceId+":"+span.start+":"+span.end}>
                          <strong>{span.evidenceId} · {span.sectionLabel}</strong><p>{span.quote}</p>
                          <a href={buildDecisionHref(span.documentId, message)} target="_blank" rel="noopener noreferrer">Review original decision</a>
                        </blockquote>)}
                      </article>)}
                    </details>
                  ):null}
                  {isAssistant && !message.pending && !message.streaming && message.retrievedSources?.length ? (
                    <details className="assistant-more-sources"><summary>All retrieved decisions ({message.retrievedSources.length})</summary>
                      {message.retrievedSources.map(source=><p key={source.documentId}>
                        <a href={buildDecisionHref(source.documentId, message)} target="_blank" rel="noopener noreferrer">{source.referenceNumber?`Case ${source.referenceNumber}: `:""}{source.title} · {source.citation}</a>
                        <label style={{marginLeft:"0.5rem"}}><input type="checkbox" aria-label={`Focus ${source.title}`} checked={Boolean(activeThread?.selectedDocumentIds?.includes(source.documentId))}
                          onChange={event=>setFocusedDecision(source.documentId,event.target.checked)} /> Focus this decision</label>
                      </p>)}
                    </details>
                  ):null}
                  {isAssistant && !message.pending && !message.streaming && message.citations && message.citations.length > 0 ? (
                    <details
                      className="assistant-citations"
                      style={{
                        borderTop: "1px solid rgba(24, 38, 56, 0.08)"
                      }}
                    >
                      <summary
                        style={{
                          cursor: "pointer",
                          listStyle: "none",
                          fontSize: "0.8rem",
                          fontWeight: 700,
                          letterSpacing: "0.02em",
                          color: "var(--muted)"
                        }}
                      >
                        {message.evidenceStatus === "retrieved_excerpts" ? "Quoted decisions" : "Cited decisions"} ({message.citations.length})
                      </summary>
                      <div style={{ display: "grid", gap: "0.7rem", marginTop: "0.8rem" }}>
                        {message.citations.map((citation) => (
                          <article
                            key={citation.documentId}
                            style={{
                              border: "1px solid rgba(24, 38, 56, 0.08)",
                              borderRadius: "14px",
                              padding: "0.78rem 0.86rem",
                              background: "rgba(248, 250, 252, 0.92)"
                            }}
                          >
                            <div style={{ display: "flex", justifyContent: "space-between", gap: "0.75rem", flexWrap: "wrap", alignItems: "center" }}>
                              <div style={{ display: "grid", gap: "0.2rem" }}>
                                <strong>{citation.referenceNumber?`Case ${citation.referenceNumber}: `:""}{citation.title}</strong>
                                <span style={{ color: "var(--muted)", fontSize: "0.84rem" }}>
                                  {citation.citation} · Judge {citation.authorName || "Unknown"}
                                </span>
                              </div>
                              <a
                                href={buildDecisionHref(citation.documentId, message)}
                                target="_blank"
                                rel="noopener noreferrer"
                                style={{
                                  textDecoration: "none",
                                  color: "#174d82",
                                  fontWeight: 700,
                                  fontSize: "0.86rem"
                                }}
                              >
                                Open Decision
                              </a>
                            </div>
                            <div style={{ display: "grid", gap: "0.42rem", marginTop: "0.7rem" }}>
                              {citation.additionalPassages?.map(passage=><p key={passage.chunkId}><strong>{passage.sectionLabel}:</strong> {passage.snippet}</p>)}
                              {citation.primaryAuthorityPassage?.snippet ? (
                                <p style={{ margin: 0, lineHeight: 1.55, fontSize: "0.9rem" }}>
                                  <strong>Conclusions:</strong> {citation.primaryAuthorityPassage.snippet}
                                </p>
                              ) : null}
                              {citation.supportingFactPassage?.snippet ? (
                                <p style={{ margin: 0, lineHeight: 1.55, fontSize: "0.9rem" }}>
                                  <strong>Findings:</strong> {citation.supportingFactPassage.snippet}
                                </p>
                              ) : null}
                            </div>
                          </article>
                        ))}
                      </div>
                    </details>
                  ) : null}
                </article>
              </div>
            );
          })}
        </div>

        <div className={isEmpty ? "assistant-composer assistant-composer--start" : "assistant-composer"}>
          {isEmpty ? <label className="assistant-composer-label" htmlFor="assistant-question">Ask a question about the decisions</label> : null}
          {error ? (
            <p role="alert" style={{ margin: "0 0 0.7rem", color: "#8b2a2a", fontSize: "0.9rem" }}>{error}</p>
          ) : null}
          {historyContext.omittedMessages>0||historyContext.legacyMessageClipped?<p>Older messages remain visible here. Restate any earlier facts needed for this question.</p>:null}
          {showQuestionCount ? <p id="assistant-question-count" className="assistant-question-feedback">{draftLength.toLocaleString()} / {assistantContextLimits.messageChars.toLocaleString()} characters</p> : null}
          {visibleQuestionError ? <p id="assistant-question-error" className="assistant-question-feedback assistant-question-error" role="status">{visibleQuestionError}</p> : null}
          <form
            onSubmit={onSubmit}
            style={{
              display: "flex",
              alignItems: "flex-end",
              gap: "0.65rem",
              border: "1px solid rgba(24, 38, 56, 0.1)",
              borderRadius: "18px",
              background: "rgba(255, 255, 255, 0.98)",
              boxShadow: "0 16px 44px rgba(24, 38, 56, 0.08)",
              padding: "0.42rem 0.48rem 0.42rem 0.7rem"
            }}
          >
            <textarea
              ref={composerRef}
              id="assistant-question"
              value={draft}
              onChange={(event) => setDraft(event.target.value)}
              onKeyDown={(event) => {
                if (event.key === "Enter" && !event.shiftKey && !event.nativeEvent.isComposing) {
                  event.preventDefault();
                  void sendMessage(draft);
                }
              }}
              rows={1}
              disabled={!activeThread}
              placeholder={isEmpty ? undefined : "Ask a follow-up…"}
              aria-label="Ask a question about the decisions"
              aria-describedby={questionDescription}
              aria-invalid={Boolean(visibleQuestionError)}
              style={{
                resize: "none",
                minHeight: "1.6rem",
                maxHeight: "8.75rem",
                borderRadius: "12px",
                border: "none",
                padding: "0.35rem 0",
                font: "inherit",
                lineHeight: 1.5,
                background: "transparent",
                flex: 1,
                minWidth: 0,
                overflowY: composerOverflow
              }}
            />
            <button
              type="submit"
              disabled={!canSend}
              aria-label={loading ? "Thinking" : "Send"}
              style={{
                width: "2rem",
                height: "2rem",
                borderRadius: "999px",
                border: "none",
                background: canSend ? "#174d82" : "rgba(24, 38, 56, 0.12)",
                color: "white",
                display: "grid",
                placeItems: "center",
                cursor: canSend ? "pointer" : "not-allowed",
                flex: "0 0 auto",
                boxShadow: canSend ? "0 10px 18px rgba(23, 77, 130, 0.22)" : "none"
              }}
            >
              <ArrowUp size={16} />
            </button>
          </form>
          {isEmpty && !protectedAssistant ? (
            <div className="assistant-examples" role="group" aria-label="Example questions">
              {exampleQuestions.map(question => (
                <button key={question} type="button" disabled={!activeThread} onClick={() => {
                  setDraft(question);
                  composerRef.current?.focus();
                }}>{question}</button>
              ))}
            </div>
          ) : null}
        </div>
        <div className="assistant-toolbar">
          <details className="assistant-filters">
            <summary>Research filters{activeFilterCount > 0 ? ` (${activeFilterCount} active)` : ""}</summary>
            <div className="assistant-filter-controls">
              <label className="assistant-judge-filter">Judges
                <input aria-label="Judge filters" aria-describedby="assistant-judge-help" value={judgeFilterText} disabled={!activeThread} onChange={event=>{
                  const value=event.target.value;setJudgeFilterText(value);
                  const names=value.split(";").map(name=>name.trim()).filter(Boolean);
                  if(names.length>12 || names.some(name=>name.length>200)){setError("Choose up to 12 judges, with each full name at most 200 characters.");return;}
                  setError(null);
                  if(activeThread)updateThread(activeThread.id,thread=>({...thread,judgeNames:names,updatedAt:Date.now()}));
                }} />
                <span id="assistant-judge-help">Separate full names with semicolons.</span>
              </label>
              <button ref={addIndexCodeRef} type="button" className="drafting-inline-button" disabled={!activeThread} onClick={() => setIsIndexCodeModalOpen(true)}>
                + Add Index Code
              </button>
            </div>
          </details>
          {chatStore.status !== "unavailable" ? <span className="assistant-save-status" role="status">{chatStore.status === "saved" ? "Chats saved on this browser" : chatStore.status === "saving" ? "Saving chats…" : chatStore.status === "loading" ? "Loading saved chats…" : "Unsaved chat changes"}</span> : null}
          {activeFilterCount > 0 ? (
            <div className="assistant-active-filters">
              <ul aria-label="Active restrictions">
                {judgeNames.map(name => (
                  <li key={name} className="drafting-index-chip">
                    <span>{name}</span>
                    <button type="button" onClick={() => removeJudge(name)} aria-label={`Remove judge ${name}`}><X size={12} /></button>
                  </li>
                ))}
                {indexCodes.map(code => (
                  <li key={code} className="drafting-index-chip">
                    <span>Index code {code}</span>
                    <button type="button" onClick={() => removeIndexCode(code)} aria-label={`Remove index code ${code}`}><X size={12} /></button>
                  </li>
                ))}
                {focusedIds.map(id => {
                  const title = decisionTitles.get(id) || id;
                  return <li key={id} className="drafting-index-chip">
                    <span>Focused decision · {title}</span>
                    <button type="button" onClick={() => setFocusedDecision(id, false)} aria-label={`Clear focus on ${title}`}><X size={12} /></button>
                  </li>;
                })}
              </ul>
              <button type="button" className="drafting-inline-button" onClick={clearFilters}>Clear all restrictions</button>
            </div>
          ) : isEmpty && !protectedAssistant ? <span className="assistant-default-scope">All published decisions</span> : null}
          {chatStore.error ? <span className="assistant-storage-feedback" role="alert">{chatStore.error} <button type="button" onClick={() => void browserAssistantStore().retry()}>Retry saving</button></span> : null}
          {chatStore.warning ? <span className="assistant-storage-feedback" role="status">{chatStore.warning}</span> : null}
        </div>
      </section>

      {isIndexCodeModalOpen ? (
        <dialog ref={indexCodeDialogRef} className="drafting-index-modal assistant-index-dialog" aria-label="Add index codes"
          onCancel={event => { event.preventDefault(); setIsIndexCodeModalOpen(false); }}
          onClick={event => {
            if (event.target === event.currentTarget) setIsIndexCodeModalOpen(false);
          }}
        >
          <div className="drafting-index-modal__header">
            <div>
              <h3>Add Index Codes</h3>
              <p>Search by code or description, then add the ones you want into this assistant chat.</p>
            </div>
            <button type="button" className="drafting-index-modal__close" onClick={() => setIsIndexCodeModalOpen(false)} aria-label="Close">
              ×
            </button>
          </div>

          <div className="drafting-index-modal__toolbar">
            <input
              ref={indexCodeInputRef}
              aria-label="Filter index codes"
              value={indexCodeFilterText}
              onChange={(event) => setIndexCodeFilterText(event.target.value)}
              placeholder="Filter index codes by code or description"
              className="field drafting-index-modal__search"
            />
            <div className="drafting-index-modal__count">
              {indexCodes.length === 0 ? "No codes selected" : `${indexCodes.length} selected`}
            </div>
          </div>

          <div className="drafting-index-modal__list">
            {groupedIndexCodeOptions.map(([family, options]) => (
              <details key={family} className="drafting-index-modal__family" open>
                <summary>
                  {family} family · {options.length} code{options.length === 1 ? "" : "s"}
                </summary>
                <div className="drafting-index-modal__family-list">
                  {options.map((option) => {
                    const selected = indexCodes.includes(option.code);
                    return (
                      <div key={option.code} className="drafting-index-modal__option">
                        <div className="drafting-index-modal__option-body">
                          <div className="drafting-index-modal__option-topline">
                            <strong>{option.code}</strong>
                          </div>
                          <div className="drafting-index-modal__option-description">{option.description}</div>
                          {(option.ordinance || option.rules) ? (
                            <div className="drafting-index-modal__option-meta">
                              {option.ordinance ? `Ord. ${option.ordinance}` : ""}
                              {option.ordinance && option.rules ? " · " : ""}
                              {option.rules ? `R&R ${option.rules}` : ""}
                            </div>
                          ) : null}
                        </div>
                        <button
                          type="button"
                          className={`drafting-index-modal__add ${selected ? "is-selected" : ""}`}
                          onClick={() => addIndexCode(option.code)}
                          disabled={selected}
                          aria-label={selected ? `${option.code} added` : `Add index code ${option.code}`}
                        >
                          {selected ? "Added" : "+"}
                        </button>
                      </div>
                    );
                  })}
                </div>
              </details>
            ))}
          </div>

          <div className="drafting-index-modal__footer">
            <div className="drafting-index-modal__selected-line">
              {indexCodes.length > 0 ? `Selected: ${indexCodes.join(", ")}` : "Select one or more index codes to narrow the assistant search."}
            </div>
            <button type="button" className="button-secondary" onClick={() => setIsIndexCodeModalOpen(false)}>
              Done
            </button>
          </div>
        </dialog>
      ) : null}

      <style jsx>{`
        .assistant-workspace {
          margin-top: -1.32rem;
          margin-bottom: -2.55rem;
          height: calc(100dvh - 3.35rem);
          min-height: 35rem;
          grid-template-rows: auto minmax(0, 1fr);
          gap: 0.7rem;
          min-width: 0;
        }

        .assistant-composer {
          border-top: 1px solid var(--border);
          background: var(--surface, white);
          padding: 0.55rem 0.65rem;
          min-width: 0;
        }

        .assistant-composer--start {
          border-top: 0;
          padding: clamp(0.7rem, 2.4vw, 1.65rem);
        }

        .assistant-composer-label {
          display: block;
          font-weight: 700;
          font-size: clamp(1rem, 2.2vw, 1.25rem);
          margin-bottom: 0.65rem;
        }

        .assistant-examples {
          display: flex;
          flex-wrap: wrap;
          gap: 0.45rem;
          margin-top: 0.7rem;
        }

        .assistant-examples button {
          appearance: none;
          max-width: 100%;
          color: #174d82;
          background: #f6f9fc;
          border: 1px solid var(--border-strong);
          border-radius: 0.6rem;
          padding: 0.46rem 0.65rem;
          font: inherit;
          font-size: 0.86rem;
          text-align: left;
          cursor: pointer;
        }

        .assistant-examples button:hover {
          background: #eaf2fa;
        }

        .assistant-toolbar {
          display: grid;
          grid-template-columns: minmax(0, 1fr) auto;
          align-content: start;
          align-items: start;
          gap: 0.35rem 0.65rem;
          padding: 0.4rem 0.65rem;
          border-top: 1px solid var(--border);
          overflow: auto;
        }

        .assistant-active-filters {
          grid-column: 1 / -1;
          display: flex;
          flex-wrap: wrap;
          gap: 0.35rem 0.65rem;
          align-items: center;
        }

        .assistant-active-filters ul {
          display: flex;
          flex-wrap: wrap;
          gap: 0.35rem;
          max-width: 100%;
          max-height: 18dvh;
          overflow-y: auto;
          margin: 0;
          padding: 0.2rem;
          list-style: none;
        }

        .assistant-active-filters li {
          max-width: 100%;
          overflow-wrap: anywhere;
          white-space: normal;
        }

        .assistant-active-filters li button {
          color: #174d82;
          flex: 0 0 auto;
          width: 1.5rem;
          height: 1.5rem;
          display: grid;
          place-items: center;
        }

        .assistant-default-scope {
          grid-column: 1 / -1;
          color: var(--muted);
          font-size: 0.8rem;
        }

        .assistant-index-dialog {
          margin: auto;
          max-width: calc(100vw - 2rem);
          padding: 0;
        }

        .assistant-index-dialog:not([open]) {
          display: none;
        }

        .assistant-index-dialog::backdrop {
          background: rgba(15, 22, 33, 0.32);
        }

        .assistant-generation-status {
          margin: 0.4rem 0 0.75rem;
          font-size: 0.88rem;
        }

        .assistant-more-sources summary {
          color: var(--muted);
          cursor: pointer;
          font-size: 0.8rem;
          font-weight: 700;
        }

        :global(.assistant-answer) {
          line-height: 1.68;
        }

        :global(.assistant-answer-paragraph) {
          margin-bottom: 0.55rem;
          white-space: pre-wrap;
        }

        :global(.assistant-answer small) {
          color: var(--muted);
        }

        :global(.assistant-claim-passages summary) {
          width: fit-content;
          cursor: pointer;
          color: #174d82;
          font-size: 0.85rem;
          font-weight: 700;
        }

        :global(.assistant-claim-passages figure) {
          margin: 0.25rem 0 0.6rem;
          padding: 0.55rem 0.65rem;
          background: #f6f9fc;
          border-left: 2px solid #a8c0dc;
          font-size: 0.88rem;
        }

        :global(.assistant-claim-passages figcaption) {
          font-weight: 700;
        }

        :global(.assistant-claim-passages blockquote) {
          margin: 0.3rem 0;
        }

        :global(.assistant-claim-passages figure div) {
          display: flex;
          flex-wrap: wrap;
          gap: 0.3rem 0.85rem;
        }

        .assistant-filters summary {
          width: fit-content;
          padding: 0.2rem 0;
          cursor: pointer;
          font-size: 0.85rem;
          font-weight: 600;
        }

        .assistant-save-status {
          align-self: start;
          padding: 0.24rem 0;
          color: var(--muted);
          font-size: 0.77rem;
        }

        .assistant-storage-feedback {
          grid-column: 1 / -1;
          font-size: 0.85rem;
        }

        .assistant-filter-controls {
          padding: 0.42rem 0.18rem;
          max-height: 30dvh;
          overflow-y: auto;
          display: flex;
          flex-wrap: wrap;
          align-items: center;
          gap: 0.45rem;
          font-size: 0.85rem;
        }

        .assistant-judge-filter {
          display: flex;
          align-items: center;
          flex-wrap: wrap;
          gap: 0.35rem;
          max-width: 100%;
        }

        .assistant-judge-filter input {
          max-width: 100%;
          border: 1px solid var(--border-strong);
          border-radius: 0.5rem;
          padding: 0.26rem 0.5rem;
        }

        .assistant-judge-filter span {
          color: var(--muted);
        }

        .assistant-question-feedback {
          margin: 0.2rem 0.5rem;
          font-size: 0.8rem;
        }

        .assistant-question-feedback.assistant-question-error {
          color: #8b2a2a;
        }

        .assistant-workspace textarea:focus-visible {
          outline-offset: 2px;
        }

        @media (max-width: 860px) {
          .assistant-workspace {
            margin-block: 0;
            height: calc(100dvh - 19rem);
            min-height: 22rem;
          }
        }

        @media (max-width: 580px) {
          .assistant-toolbar:has(.assistant-filters[open]) {
            grid-template-columns: minmax(0, 1fr);
          }
        }

        @keyframes assistant-thinking {
          0%, 80%, 100% {
            transform: scale(0.72);
            opacity: 0.45;
          }
          40% {
            transform: scale(1);
            opacity: 1;
          }
        }

        @keyframes assistant-cursor {
          0%, 100% {
            opacity: 0;
          }
          50% {
            opacity: 1;
          }
        }

        .assistant-stream-cursor {
          display: inline-block;
          width: 0.55ch;
          height: 1.15em;
          margin-left: 0.08rem;
          vertical-align: -0.18em;
          border-radius: 2px;
          background: rgba(23, 77, 130, 0.55);
          animation: assistant-cursor 0.9s infinite ease-in-out;
        }

        :global(.assistant-citations) {
          margin-top: 0.5rem;
          padding-top: 0.45rem;
        }

        :global(.assistant-citations[open]) {
          margin-top: 0.8rem;
          padding-top: 0.72rem;
        }
      `}</style>
    </main>
  );
}
