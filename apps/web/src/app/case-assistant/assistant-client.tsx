"use client";

import { Suspense, type FormEvent, useEffect, useMemo, useRef, useState } from "react";
import { assistantGenerationStatus, assistantChatRequestSchema, assistantContextWindow, assistantContextLimits, assistantQuestionError, boundAssistantRetrievalQuery, canonicalIndexCodeOptions } from "@beedle/shared";
import { dedupeIndexCodeOptions } from "@/lib/ui-helpers";
import { ArrowUp, ExternalLink, SlidersHorizontal, X } from "lucide-react";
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
import { useRouter } from "next/navigation";
import { EvidenceReply } from "./evidence-reply";
import { prepareSearch, takeAssistantDraft, rememberHistory } from "@/lib/workspace-session";
import { workspaceAnswers, privateWorkspace, privateOperator, protectedAssistant } from "@/lib/deployment";
import { useAssistantNavigation } from "@/lib/assistant-navigation";
import { distinctCitedPassages } from "@/lib/citation-passages";
import { AssistantAnswer } from "./assistant-answer";

const exampleQuestions = [
  "What kinds of repair problems have led to rent reductions?",
  "What evidence did the Board consider when deciding rent increases?"
];

function buildDecisionHref(documentId: string, message: ChatMessage, paragraphAnchor?: string) {
  const fragment = paragraphAnchor ? `#${encodeURIComponent(paragraphAnchor)}` : "";
  if (protectedAssistant) return `/ingest/assistant/decisions/${encodeURIComponent(documentId)}${fragment}`;
  const scope = message.effectiveScope;
  const source = message.citations?.find(citation => citation.documentId === documentId)
    ?? message.retrievedSources?.find(citation => citation.documentId === documentId);
  const includeProvisional = source?.corpusTier === "provisional" || scope?.approvedOnly === false;
  if (privateWorkspace) return `/search/decision/${encodeURIComponent(documentId)}?corpusMode=${includeProvisional ? "trusted_plus_provisional" : "trusted_only"}${fragment}`;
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
  if (message.fallbackReason === "budget_unavailable") {
    return `The shared answer budget couldn’t be confirmed.${passages}`;
  }
  if (message.fallbackReason === "compute_limited") {
    return `The Assistant reached a temporary answer limit.${passages}`;
  }
  return `The Assistant couldn’t generate an answer.${passages}`;
}

function reduceOperatorMotion() {
  return privateOperator && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
}

function thinkingDots() {
  return (
    <span style={{ display: "inline-flex", gap: "0.3rem", alignItems: "center", padding: "0.2rem 0" }}>
      {[0, 1, 2].map((index) => (
        <span
          key={index}
          style={{
            width: "0.44rem",
            height: "0.44rem",
            borderRadius: "999px",
            background: "var(--accent-strong)",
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
  const router = useRouter();
  const [indexCodeFilterText, setIndexCodeFilterText] = useState("");
  const [isIndexCodeModalOpen, setIsIndexCodeModalOpen] = useState(false);
  const [judgeFilterText, setJudgeFilterText] = useState(() => (activeThread?.judgeNames ?? []).join("; "));
  const [draft, setDraftText] = useState(initialDraft);
  useEffect(()=>{
    const seed=activeThread && takeAssistantDraft(activeThread.id);
    if (seed) setDraft(seed);
  },[activeThread?.id]);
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
  const inherited=Object.entries(activeThread?.extraFilters??{}).filter(([key,value])=>value && (key!=="indexCodeOperator" || indexCodes.length));
  const activeFilterCount = indexCodes.length + judgeNames.length + focusedIds.length + inherited.length + Number(Boolean(activeThread?.trustedOnly));
  const decisionTitles = useMemo(() => {
    const titles = new Map(activeThread?.decisionChoices?.map(row=>[row.documentId,row.citation] as const));
    for (const message of activeThread?.messages ?? []) {
      for (const source of [...(message.retrievedSources ?? []), ...(message.citations ?? [])]) {
        const label = source.citation && source.title && source.title!==source.citation
          ? source.citation+" · "+source.title : source.citation || source.title;
        titles.set(source.documentId, workspaceAnswers ? label : source.title);
      }
    }
    return titles;
  }, [activeThread?.messages,activeThread?.decisionChoices]);
  const loading = messages.some(message=>message.pending);
  const latest=messages.at(-1);
  const announcement=loading ? 'Searching decisions…' : latest?.role!=='assistant' ? '' :
    failedAssistantRequest(latest) ? (latest.content.startsWith('Stopped waiting.')?'Stopped waiting.':'Question failed. Check your draft before sending again.') :
    'Answer ready. '+(latest.citations?.length ?? 0)+' decisions cited.';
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

  // A save can rehydrate the same messages into a new array. Only move
  // the reader when a turn actually starts, completes or streams.
  const {id:lastId,role:lastRole,pending:lastPending}=messages.at(-1) ?? {};
  useEffect(() => {
    const scroller = scrollerRef.current;
    if (!scroller) return;
    const lastTurnHeight = scroller.lastElementChild?.getBoundingClientRect().height ?? 0;
    // Keep the beginning of a long completed answer visible when it arrives.
    const showAnswerStart = !protectedAssistant && lastRole === "assistant"
      && !lastPending && lastTurnHeight > scroller.clientHeight;
    scroller.scrollTo({
      top: showAnswerStart ? scroller.scrollHeight - lastTurnHeight : scroller.scrollHeight,
      behavior: protectedAssistant && !reduceOperatorMotion() ? "smooth" : "instant"
    });
  }, [lastId, lastRole, lastPending, streamingState]);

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
      ...thread, indexCodes: [], judgeNames: [], selectedDocumentIds: [], extraFilters:undefined, trustedOnly:undefined, updatedAt: Date.now()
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

  function fillComposer(text?:string, ids?:string[]) {
    if (!activeThread || loading) return;
    if (text && draft.trim() && draft !== text && !window.confirm("Replace your unsent question?")) return;
    if (ids) updateThread(activeThread.id,thread=>({...thread,selectedDocumentIds:ids,updatedAt:Date.now()}));
    if (text) setDraft(text);
    composerRef.current?.focus();
  }

  function stopWaiting(id:string, question:string) {
    browserAssistantStore().stopWaiting(id, createMessage("assistant",
      "Stopped waiting. The service may still finish the request.", {
        assessmentVersion:"claims-1",evidenceStatus:"no_evidence",fallbackReason:"request_failed"
      }));
    if (!draft.trim()) setDraft(question);
    composerRef.current?.focus();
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
      trustedOnly:thread.trustedOnly || undefined,
      filters:{...thread.extraFilters,indexCodeOperator:thread.indexCodes.length ? thread.extraFilters?.indexCodeOperator : undefined,indexCodes:thread.indexCodes,judgeNames:judgeFilterText.split(";").map(name=>name.trim()).filter(Boolean),documentIds:thread.selectedDocumentIds?.length?thread.selectedDocumentIds:undefined},
      previousResearch:previousAssistant?.referenceContext||undefined,limit:6});
    if(!request.success){setError(request.error.issues.map(issue=>issue.message).join("; "));return;}
    const pendingMessage = createMessage("assistant", "Thinking through the corpus…", { pending: true });
    const nextMessages = [...thread.messages.map(message=>message.streaming?{...message,streaming:false}:message), userMessage, pendingMessage];

    store.update(thread.id, current => ({
      ...current,
      title: current.customTitle ?? deriveThreadTitle(nextMessages),
      updatedAt: Date.now(),
      interrupted:false,
      messages: nextMessages
    }));

    setDraft("");
    setError(null);

    try {
      const response = await runAssistantChat(request.data, workspaceAnswers ? store.beginWait(pendingMessage.id) : undefined);

      const assistantMessage = createMessage("assistant", response.answer, {
          effectiveScope:response.effectiveScope,referenceContext:response.referenceContext,
          retrievalContext:response.retrievalContext,
          citations: response.citations, claims: response.claims, retrievedSources: response.retrievedSources, evidenceStatus: response.evidenceStatus,assessmentVersion:response.assessmentVersion,
          evidenceCapturedAt: response.evidenceCapturedAt,evidenceCorpusRevision: response.evidenceCorpusRevision,
          model: response.model,fallbackReason:response.fallbackReason,omittedClaims:response.omittedClaims,
          scopeLabel: response.scopeLabel,
          query: response.retrievalContext?.query || boundAssistantRetrievalQuery(trimmed).query,
          indexCodes: thread.indexCodes,
          streaming: protectedAssistant && !reduceOperatorMotion()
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
      const stillPending=store.snapshot().threads.find(t=>t.id===thread.id)?.messages.some(m=>m.id===pendingMessage.id && m.pending);
      store.complete(pendingMessage.id, assistantMessage);
      if ((privateWorkspace || privateOperator) && stillPending && composerRef.current && !composerRef.current.value.trim()) {
        setDraft(trimmed);
      }
    }
  }

  async function onSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    await sendMessage(draft);
  }

  return (
    <main className="page-shell case-assistant-layout assistant-workspace" data-assistant-surface={protectedAssistant ? "operator" : "app"}>
      {(privateWorkspace || privateOperator) && <span className="sr-only workspace-announcement" role="status" aria-live="polite" aria-atomic="true">{announcement}</span>}
      <section className="page-hero assistant-hero">
        <div>
          <p className="page-eyebrow">Corpus Research</p>
          <h1 className="page-title assistant-hero__title">Assistant</h1>
        </div>
        <p className="assistant-hero__note">Grounded answers with direct passage citations from published decisions</p>
      </section>

      <section
        className={`card assistant-stage${isEmpty ? " is-empty" : ""}`}
      >
        <div
          ref={scrollerRef}
          className="assistant-scroller"
          style={{
            display: isEmpty ? "none" : "flex"
          }}
        >
          {activeThread?.interrupted?<p role="status" className="assistant-interrupted-banner">A response was pending when this chat was saved. Only its original tab can finish that request. Restate the question if that tab was closed.</p>:null}
          {messages.map((message, index) => {
            const isAssistant = message.role === "assistant";
            const isStreaming = message.streaming && streamingState?.messageId === message.id;
            const completed = isAssistant && !message.pending && !message.streaming;
            const question = messages[index-1]?.role === "user" ? messages[index-1]!.content : "";
            const showCases = workspaceAnswers && completed && !failedAssistantRequest(message) && message.assessmentVersion === "claims-1";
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
                className={`assistant-turn${isAssistant ? " is-assistant" : " is-user"}`}
              >
                <article
                  className={`assistant-bubble${isAssistant ? " assistant-bubble--assistant" : " assistant-bubble--user"}`}
                >
                  <div className="assistant-bubble__head">
                    <strong className="assistant-bubble__role">
                      {isAssistant ? "ASSISTANT" : "YOU"}
                    </strong>
                    {isAssistant && message.scopeLabel ? (
                      <span className="assistant-bubble__scope">{message.scopeLabel}</span>
                    ) : null}
                  </div>

                  {generationStatus ? <p className="assistant-generation-status" role="status">{generationStatus}</p> : null}
                  {showCases ? (
                    <EvidenceReply message={message} question={question} decisions={decisionTitles} focus={focusedIds}
                      restricted={activeFilterCount>0} disabled={loading}
                      decisionHref={(id,anchor)=>buildDecisionHref(id,message,anchor)}
                      select={(ids,text)=>fillComposer(text,ids)} edit={text=>fillComposer(text)}
                      clear={clearFilters} search={text=>{prepareSearch(boundAssistantRetrievalQuery(text).query);router.push("/search");}}/>
                  ) : structuredAnswer ? (
                    <AssistantAnswer message={message} decisionHref={(id, anchor) => buildDecisionHref(id, message, anchor)} />
                  ) : (
                    <div role={completed && failedAssistantRequest(message) ? "alert" : undefined}
                      className="assistant-bubble__body">
                      {message.pending ? (privateWorkspace || privateOperator ? <span aria-hidden="true">{thinkingDots()}</span> : <span role="status" aria-label="Finding decisions">{thinkingDots()}</span>) : renderedContent}
                      {isStreaming ? <span className="assistant-stream-cursor" /> : null}
                    </div>
                  )}
                  {workspaceAnswers && message.pending && <button className="research-stop" type="button" onClick={()=>stopWaiting(message.id,question)}>Stop waiting</button>}
                  {!showCases && <>
                  {isAssistant && !message.pending && !message.streaming && message.assessmentVersion!=="claims-1" ? (
                    <p className="assistant-meta-note">Saved legacy response. Its claims and source links were not checked by the current evidence checks.</p>
                  ):null}
                  {isAssistant && !message.pending && !message.streaming && message.retrievalContext?.queryTruncated ? (
                    <details className="assistant-disclosure"><summary>Search used a shortened question</summary>
                      <p>The full question was retained for the answer. Restate specific issues if these search terms missed important facts.</p>
                      <p style={{whiteSpace:"pre-wrap"}}>{message.retrievalContext.query}</p>
                    </details>
                  ):null}
                  {isAssistant && !message.pending && !message.streaming && message.retrievalContext ? (
                    <details className="assistant-disclosure"><summary>Applied search and case scope</summary>
                      <p>{message.scopeLabel}</p><p>Resolution: {message.retrievalContext.resolution.replaceAll("_"," ")}</p>
                      {message.retrievalContext.clarification?<p>{message.retrievalContext.clarification}</p>:<p>{message.retrievalContext.query}</p>}
                      {message.retrievalContext.scopeChanged?<p>Filters changed since the preceding answer.</p>:null}
                      {message.retrievalContext.unrepresentedDocumentIds.length?<p>Some focused decisions have no passages in this bounded result set.</p>:null}
                    </details>
                  ):null}
                  {protectedAssistant && completed && message.claims?.length ? (
                    <details className="assistant-disclosure"><summary>Claims and quoted evidence — review required</summary>
                      {message.evidenceCapturedAt?<p>Evidence retrieved {new Date(message.evidenceCapturedAt).toLocaleString()}. Review the current original decision before relying on this saved response.</p>:null}
                      {message.claims.map(claim=><article key={claim.id} style={{padding:"0.5rem 0"}}>
                        <p>{claim.status === "source_excerpt" ? "Retrieved excerpt; relevance requires review." : "Unverified claim; quote occurrence does not establish support."}</p>
                        <p>{claim.text}</p>
                        {claim.evidence.map(span=><blockquote key={span.evidenceId+":"+span.start+":"+span.end}>
                          <strong>{span.evidenceId} · {span.sectionLabel}</strong><p>{span.quote}</p>
                          <a href={buildDecisionHref(span.documentId, message, span.paragraphAnchor)} target="_blank" rel="noopener noreferrer">Review original decision</a>
                        </blockquote>)}
                      </article>)}
                    </details>
                  ):null}
                  {isAssistant && !message.pending && !message.streaming && message.retrievedSources?.length ? (
                    <details className="assistant-disclosure assistant-more-sources"><summary>All retrieved decisions ({message.retrievedSources.length})</summary>
                      <div className="assistant-more-sources__list">
                        {message.retrievedSources.map(source=><div key={source.documentId} className="assistant-more-sources__row">
                          <a href={buildDecisionHref(source.documentId, message)} target="_blank" rel="noopener noreferrer">{source.referenceNumber?`Case ${source.referenceNumber}: `:""}{source.title} · {source.citation}</a>
                          <label className="assistant-focus-check"><input type="checkbox" aria-label={`Focus ${source.title}`} checked={Boolean(activeThread?.selectedDocumentIds?.includes(source.documentId))}
                            onChange={event=>setFocusedDecision(source.documentId,event.target.checked)} /> Focus this decision</label>
                        </div>)}
                      </div>
                    </details>
                  ):null}
                  {isAssistant && !message.pending && !message.streaming && message.citations && message.citations.length > 0 ? (
                    <details
                      className="assistant-citations"
                    >
                      <summary className="assistant-citations__summary">
                        {message.evidenceStatus === "retrieved_excerpts" ? "Quoted decisions" : "Cited decisions"} ({message.citations.length})
                      </summary>
                      <div className="assistant-citations__list">
                        {message.citations.map((citation) => (
                          <article
                            key={citation.documentId}
                            className="assistant-citation-card"
                          >
                            <div className="assistant-citation-card__head">
                              <div className="assistant-citation-card__title">
                                <strong>{citation.referenceNumber?`Case ${citation.referenceNumber}: `:""}{citation.title}</strong>
                                <span>
                                  {citation.citation} · Judge {citation.authorName || "Unknown"}
                                </span>
                              </div>
                              <a
                                href={buildDecisionHref(citation.documentId, message)}
                                target="_blank"
                                rel="noopener noreferrer"
                                className="assistant-citation-card__link"
                              >
                                Open Decision <ExternalLink size={13} aria-hidden="true" />
                              </a>
                            </div>
                            <div className="assistant-citation-card__passages">
                              {distinctCitedPassages(citation).map((passage) => (
                                <p key={passage.key}>
                                  <strong>{passage.label}:</strong> {passage.snippet}
                                </p>
                              ))}
                            </div>
                          </article>
                        ))}
                      </div>
                    </details>
                  ) : null}
                  </>}
                </article>
              </div>
            );
          })}
        </div>

        <div className={isEmpty ? "assistant-composer assistant-composer--start" : "assistant-composer"}>
          <div className={isEmpty ? "assistant-composer__inner assistant-composer__inner--start" : "assistant-composer__inner"}>
            {isEmpty ? (
              <div className="assistant-welcome">
                <label className="assistant-composer-label" htmlFor="assistant-question">Ask a question about the decisions</label>
                <p className="assistant-welcome__copy">
                  Ask in plain language about outcomes, remedies, evidence, or specific cases. Start with a question. Judge and index code are optional.
                </p>
              </div>
            ) : null}
            {error ? (
              <p role="alert" className="assistant-inline-error">{error}</p>
            ) : null}
            {historyContext.omittedMessages>0||historyContext.legacyMessageClipped?<p className="assistant-meta-note">Older messages remain visible here. Restate any earlier facts needed for this question.</p>:null}
            {showQuestionCount ? <p id="assistant-question-count" className="assistant-question-feedback">{draftLength.toLocaleString()} / {assistantContextLimits.messageChars.toLocaleString()} characters</p> : null}
            {visibleQuestionError ? <p id="assistant-question-error" className="assistant-question-feedback assistant-question-error" role="status">{visibleQuestionError}</p> : null}
            <form
              onSubmit={onSubmit}
              className="assistant-composer-box"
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
                placeholder={isEmpty ? "e.g., What kinds of repair problems have led to rent reductions?" : "Ask a follow-up…"}
                aria-label="Ask a question about the decisions"
                aria-describedby={questionDescription}
                aria-invalid={Boolean(visibleQuestionError)}
                className="assistant-composer-input"
                style={{ overflowY: composerOverflow }}
              />
              <button
                type="submit"
                disabled={!canSend}
                aria-label={loading ? "Thinking" : "Send"}
                className={`assistant-send-btn${canSend ? " is-ready" : ""}`}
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
                  }}>
                    {question}
                  </button>
                ))}
              </div>
            ) : null}
          </div>
        </div>
        <div className="assistant-toolbar">
          <details className="assistant-filters">
            <summary><SlidersHorizontal size={13} aria-hidden="true" style={{ verticalAlign: "-2px", marginRight: "0.35rem" }} />Research filters{activeFilterCount > 0 ? ` (${activeFilterCount} active)` : ""}</summary>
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
          {chatStore.status !== "unavailable" ? <span className="assistant-save-status" role="status">{!rememberHistory() ? "Temporary chat · this tab only" : chatStore.status === "saved" ? "Chats saved on this browser" : chatStore.status === "saving" ? "Saving chats…" : chatStore.status === "loading" ? "Loading saved chats…" : "Unsaved chat changes"}</span> : null}
          {activeFilterCount > 0 ? (
            <div className="assistant-active-filters">
              {workspaceAnswers && focusedIds.length>0 && <span>Focus searches selected passages from these decisions.</span>}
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
                {activeThread?.trustedOnly && <li className="drafting-index-chip">Reviewed only</li>}
                {inherited.map(([key,value])=><li key={key} className="drafting-index-chip">{key.replace(/[A-Z]/g,x=>" "+x.toLowerCase())} · {String(value)}</li>)}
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
          margin-top: -1rem;
          margin-bottom: -2.2rem;
          height: calc(100dvh - 2.6rem);
          min-height: 36rem;
          grid-template-rows: auto minmax(0, 1fr);
          gap: 0.75rem;
          min-width: 0;
        }

        .assistant-hero {
          margin-bottom: 0;
          align-items: flex-end;
          gap: 0.5rem 1rem;
        }

        .assistant-hero__title {
          font-size: clamp(1.6rem, 2.7vw, 2.15rem);
        }

        .assistant-hero__note {
          margin: 0;
          color: var(--muted);
          font-size: 0.88rem;
          line-height: 1.4;
        }

        .assistant-stage {
          padding: 0;
          overflow: hidden;
          min-height: 0;
          height: 100%;
          display: grid;
          grid-template-rows: minmax(0, 1fr) auto auto;
          background: var(--panel);
        }

        .assistant-stage.is-empty {
          grid-template-rows: minmax(0, 1fr) auto;
          background: var(--panel);
        }

        .assistant-scroller {
          overflow-y: auto;
          min-height: 0;
          padding: 1.15rem 1.35rem 1rem;
          flex-direction: column;
          align-items: stretch;
          gap: 0.95rem;
          overflow-wrap: anywhere;
          background: var(--panel);
        }

        .assistant-interrupted-banner {
          margin: 0;
          padding: 0.75rem 0.95rem;
          border-radius: 12px;
          background: var(--gold-soft);
          border: 1px solid var(--gold-border);
          color: #6f5200;
          font-size: 0.88rem;
        }

        .assistant-turn {
          display: grid;
        }

        .assistant-turn.is-assistant {
          justify-items: start;
        }

        .assistant-turn.is-user {
          justify-items: end;
        }

        .assistant-bubble {
          max-width: 100%;
        }

        .assistant-bubble--assistant {
          width: min(100%, 56rem);
          border-radius: 20px 20px 20px 6px;
          border: 1px solid var(--border-strong);
          background: var(--panel);
          padding: 1.05rem 1.2rem;
        }

        .assistant-bubble--user {
          width: fit-content;
          max-width: min(100%, 42rem);
          border-radius: 20px 20px 6px 20px;
          border: 1px solid rgba(43, 63, 143, 0.16);
          background: var(--accent);
          color: white;
          padding: 0.68rem 1rem 0.76rem;
        }

        .assistant-bubble__head {
          display: flex;
          justify-content: space-between;
          gap: 0.55rem;
          align-items: center;
          flex-wrap: wrap;
          margin-bottom: 0.42rem;
        }

        .assistant-bubble--user .assistant-bubble__head {
          margin-bottom: 0.18rem;
        }

        .assistant-bubble__role {
          font-size: 0.72rem;
          font-weight: 800;
          letter-spacing: 0.1em;
          color: var(--accent);
        }

        .assistant-bubble--user .assistant-bubble__role {
          color: rgba(255, 255, 255, 0.8);
        }

        .assistant-bubble__scope {
          color: var(--muted);
          font-size: 0.74rem;
          padding: 0.16rem 0.52rem;
          border-radius: 999px;
          background: rgba(24, 32, 51, 0.045);
          border: 1px solid var(--border);
        }

        .assistant-bubble__body {
          white-space: pre-wrap;
          line-height: 1.68;
          font-size: 0.97rem;
        }

        .assistant-bubble--user .assistant-bubble__body {
          color: white;
          font-size: 0.95rem;
        }

        .assistant-meta-note {
          margin: 0.6rem 0 0;
          color: var(--muted);
          font-size: 0.82rem;
        }

        .assistant-disclosure {
          margin-top: 0.65rem;
          padding: 0.55rem 0.75rem;
          border-radius: 12px;
          border: 1px solid var(--border);
          background: rgba(246, 244, 238, 0.55);
          font-size: 0.86rem;
        }

        .assistant-disclosure summary {
          cursor: pointer;
          font-size: 0.8rem;
          font-weight: 700;
          color: var(--muted);
        }

        .assistant-disclosure p {
          margin: 0.4rem 0 0;
          font-size: 0.84rem;
        }

        .assistant-more-sources__list {
          display: grid;
          gap: 0.45rem;
          margin-top: 0.55rem;
        }

        .assistant-more-sources__row {
          display: flex;
          align-items: center;
          justify-content: space-between;
          gap: 0.65rem;
          flex-wrap: wrap;
          padding: 0.45rem 0.55rem;
          border-radius: 9px;
          background: var(--panel);
          border: 1px solid var(--border);
        }

        .assistant-focus-check {
          display: inline-flex;
          align-items: center;
          gap: 0.35rem;
          font-size: 0.78rem;
          font-weight: 600;
          color: var(--muted);
          cursor: pointer;
          white-space: nowrap;
        }

        .assistant-citations__summary {
          cursor: pointer;
          font-size: 0.81rem;
          font-weight: 700;
          letter-spacing: 0.02em;
          color: var(--accent-ink);
        }

        .assistant-citations__list {
          display: grid;
          gap: 0.7rem;
          margin-top: 0.75rem;
        }

        .assistant-citation-card {
          border: 1px solid var(--border-strong);
          border-radius: 14px;
          padding: 0.85rem 0.95rem;
          background: rgba(246, 244, 238, 0.55);
        }

        .assistant-citation-card__head {
          display: flex;
          justify-content: space-between;
          gap: 0.75rem;
          flex-wrap: wrap;
          align-items: center;
        }

        .assistant-citation-card__title {
          display: grid;
          gap: 0.18rem;
        }

        .assistant-citation-card__title span {
          color: var(--muted);
          font-size: 0.83rem;
        }

        .assistant-citation-card__link {
          display: inline-flex;
          align-items: center;
          gap: 0.3rem;
          text-decoration: none;
          color: var(--accent);
          font-weight: 700;
          font-size: 0.84rem;
          padding: 0.32rem 0.62rem;
          border-radius: 999px;
          background: rgba(43, 63, 143, 0.08);
          border: 1px solid rgba(43, 63, 143, 0.16);
        }

        .assistant-citation-card__link:hover {
          background: rgba(43, 63, 143, 0.14);
          text-decoration: none;
        }

        .assistant-citation-card__passages {
          display: grid;
          gap: 0.45rem;
          margin-top: 0.7rem;
        }

        .assistant-citation-card__passages p {
          margin: 0;
          line-height: 1.56;
          font-size: 0.89rem;
          color: var(--ink);
        }

        .assistant-composer {
          border-top: 1px solid var(--border);
          background: var(--panel);
          padding: 0.72rem 1rem;
          min-width: 0;
        }

        .assistant-composer--start {
          border-top: 0;
          background: transparent;
          display: grid;
          align-content: center;
          justify-items: center;
          padding: clamp(1rem, 3vw, 2.25rem) clamp(0.85rem, 2.5vw, 1.75rem);
          overflow-y: auto;
        }

        .assistant-composer__inner {
          width: 100%;
          margin: 0 auto;
        }

        .assistant-composer__inner--start {
          width: min(46rem, 100%);
        }

        .assistant-welcome {
          display: grid;
          justify-items: center;
          text-align: center;
          gap: 0.42rem;
          margin-bottom: 1.15rem;
        }

        .assistant-composer-label {
          display: block;
          font-weight: 800;
          font-size: clamp(1.18rem, 2.4vw, 1.5rem);
          letter-spacing: -0.02em;
          color: var(--ink);
          margin: 0;
        }

        .assistant-welcome__copy {
          margin: 0;
          max-width: 34rem;
          color: var(--muted);
          font-size: 0.92rem;
          line-height: 1.5;
        }

        .assistant-inline-error {
          margin: 0 0 0.65rem;
          padding: 0.55rem 0.75rem;
          border-radius: 10px;
          background: rgba(196, 73, 73, 0.08);
          border: 1px solid rgba(196, 73, 73, 0.2);
          color: #8b2a2a;
          font-size: 0.88rem;
        }

        .assistant-composer-box {
          display: flex;
          align-items: flex-end;
          gap: 0.65rem;
          border: 1px solid var(--border-control);
          border-radius: 18px;
          background: #ffffff;
          padding: 0.5rem 0.55rem 0.5rem 0.85rem;
          transition: border-color 140ms ease, box-shadow 140ms ease;
        }

        .assistant-composer-box:focus-within {
          border-color: var(--accent-strong);
          box-shadow: 0 0 0 3px rgba(62, 99, 221, 0.14);
        }

        .assistant-composer-input {
          resize: none;
          min-height: 1.6rem;
          max-height: 8.75rem;
          border-radius: 10px;
          border: none;
          padding: 0.35rem 0;
          font: inherit;
          line-height: 1.5;
          background: transparent;
          color: var(--ink);
          flex: 1;
          min-width: 0;
        }

        .assistant-composer-input::placeholder {
          color: #7c8598;
        }

        .assistant-send-btn {
          width: 2.2rem;
          height: 2.2rem;
          border-radius: 12px;
          border: none;
          background: rgba(24, 32, 51, 0.1);
          color: rgba(24, 32, 51, 0.45);
          display: grid;
          place-items: center;
          cursor: not-allowed;
          flex: 0 0 auto;
          transition: transform 140ms ease, box-shadow 140ms ease, background 140ms ease;
        }

        .assistant-send-btn.is-ready {
          background: var(--accent);
          color: white;
          cursor: pointer;
        }

        .assistant-send-btn.is-ready:hover {
          background: var(--accent-ink);
        }

        .assistant-examples {
          display: grid;
          grid-template-columns: repeat(2, minmax(0, 1fr));
          gap: 0.6rem;
          margin-top: 0.9rem;
        }

        .assistant-examples button {
          appearance: none;
          display: block;
          max-width: 100%;
          color: var(--accent-ink);
          background: transparent;
          border: 1px solid var(--border-strong);
          border-radius: 10px;
          padding: 0.68rem 0.85rem;
          font: inherit;
          font-size: 0.85rem;
          font-weight: 550;
          line-height: 1.42;
          text-align: left;
          cursor: pointer;
          transition: background 140ms ease, border-color 140ms ease;
        }

        .assistant-examples button:hover {
          background: var(--accent-tint);
          border-color: var(--accent);
        }

        .assistant-toolbar {
          display: grid;
          grid-template-columns: minmax(0, 1fr) auto;
          align-content: start;
          align-items: start;
          gap: 0.35rem 0.65rem;
          padding: 0.55rem 0.95rem;
          border-top: 1px solid var(--border);
          background: rgba(246, 244, 238, 0.56);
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
          color: var(--accent);
          flex: 0 0 auto;
          width: 1.5rem;
          height: 1.5rem;
          display: grid;
          place-items: center;
        }

        .assistant-default-scope {
          grid-column: 1 / -1;
          color: var(--muted);
          font-size: 0.79rem;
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
          margin: 0.35rem 0 0.75rem;
          padding: 0.55rem 0.75rem;
          border-radius: 10px;
          background: var(--gold-soft);
          border: 1px solid var(--gold-border);
          color: #6f5200;
          font-size: 0.86rem;
        }

        .assistant-more-sources summary {
          color: var(--muted);
          cursor: pointer;
          font-size: 0.8rem;
          font-weight: 700;
        }

        :global(.assistant-answer) {
          line-height: 1.7;
        }

        :global(.assistant-answer-paragraph) {
          margin-bottom: 0.65rem;
          white-space: pre-wrap;
        }

        :global(.assistant-answer small) {
          display: block;
          margin-top: 0.5rem;
          color: var(--muted);
        }

        :global(.assistant-claim-passages) {
          margin-top: 0.35rem;
          min-width: 0;
        }

        :global(.assistant-claim-passages__label) {
          margin: 0;
          color: var(--accent-ink);
          font-size: 0.78rem;
          font-weight: 700;
          letter-spacing: 0.04em;
          text-transform: uppercase;
          white-space: normal;
        }

        /* A claim and its quotation side by side when the answer is wide enough, stacked otherwise. */
        :global(.assistant-answer) {
          container-type: inline-size;
        }

        @container (min-width: 44rem) {
          :global(.assistant-answer-paragraph.has-quote) {
            display: grid;
            grid-template-columns: minmax(0, 1fr) minmax(0, 1.15fr);
            gap: 1.1rem;
            align-items: start;
          }

          :global(.assistant-answer-paragraph.has-quote .assistant-claim-passages) {
            margin-top: 0;
          }
        }

        :global(.assistant-omitted-claims) {
          margin: 0.4rem 0 0.6rem;
          padding: 0.55rem 0.8rem;
          border: 1px solid var(--border-strong);
          border-radius: 10px;
          font-size: 0.88rem;
          line-height: 1.5;
        }

        :global(.assistant-omitted-claims summary) {
          width: fit-content;
          cursor: pointer;
          font-weight: 650;
          color: var(--ink);
        }

        :global(.assistant-omitted-claims ul) {
          margin: 0.45rem 0 0.35rem;
          padding-left: 1.2rem;
        }

        :global(.assistant-omitted-claims p) {
          margin: 0;
          color: var(--muted);
        }

        :global(.assistant-claim-passages figure) {
          margin: 0.45rem 0 0.65rem;
          padding: 0.75rem 0.9rem;
          background: rgba(246, 244, 238, 0.68);
          border: 1px solid var(--border);
          border-left: 3px solid var(--accent-strong);
          border-radius: 0 12px 12px 0;
          font-size: 0.88rem;
        }

        :global(.assistant-claim-passages figcaption) {
          font-weight: 700;
          color: var(--accent-ink);
          font-size: 0.84rem;
        }

        :global(.assistant-claim-passages blockquote) {
          margin: 0.42rem 0 0.55rem;
          line-height: 1.62;
          color: var(--ink);
        }

        :global(.assistant-claim-passages figure div) {
          display: flex;
          flex-wrap: wrap;
          gap: 0.35rem 0.9rem;
          font-size: 0.83rem;
          font-weight: 650;
        }

        .assistant-filters summary {
          width: fit-content;
          padding: 0.2rem 0;
          cursor: pointer;
          font-size: 0.84rem;
          font-weight: 650;
          color: var(--ink);
        }

        .assistant-save-status {
          align-self: start;
          padding: 0.24rem 0;
          color: var(--muted);
          font-size: 0.76rem;
        }

        .assistant-storage-feedback {
          grid-column: 1 / -1;
          font-size: 0.85rem;
        }

        .assistant-filter-controls {
          padding: 0.5rem 0.18rem;
          max-height: 30dvh;
          overflow-y: auto;
          display: flex;
          flex-wrap: wrap;
          align-items: center;
          gap: 0.5rem;
          font-size: 0.85rem;
        }

        .assistant-judge-filter {
          display: flex;
          align-items: center;
          flex-wrap: wrap;
          gap: 0.38rem;
          max-width: 100%;
          font-weight: 600;
        }

        .assistant-judge-filter input {
          max-width: 100%;
          border: 1px solid var(--border-strong);
          border-radius: 9px;
          background: #fff;
          padding: 0.32rem 0.6rem;
        }

        .assistant-judge-filter span {
          color: var(--muted);
          font-weight: 400;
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

          .assistant-hero__note {
            display: none;
          }

          .assistant-examples {
            grid-template-columns: 1fr;
          }

          .assistant-welcome {
            margin-bottom: 0.75rem;
          }

          .assistant-welcome__copy {
            display: none;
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
          background: var(--accent-strong);
          animation: assistant-cursor 0.9s infinite ease-in-out;
        }

        :global(.assistant-citations) {
          margin-top: 0.65rem;
          padding-top: 0.6rem;
          border-top: 1px solid var(--border);
        }

        :global(.assistant-citations[open]) {
          margin-top: 0.85rem;
          padding-top: 0.75rem;
        }
      `}</style>
    </main>
  );
}
