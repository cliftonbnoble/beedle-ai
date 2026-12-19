"use client";

import Link from "next/link";
import { ChevronDown, Plus, Trash2, Pencil } from "lucide-react";
import { useEffect, useId, useRef, useState } from "react";
import { browserAssistantStore, useAssistantThreads } from "@/components/assistant-thread-browser";
import { DeleteConversationDialog } from "@/components/delete-conversation-dialog";
import { assistantChatHref, useAssistantNavigation } from "@/lib/assistant-navigation";
import { createId, type ConversationThread } from "./assistant-thread-store";
import { durableThread } from "./assistant-thread-records";
import { privateWorkspace, protectedAssistant } from "@/lib/deployment";
import styles from "./assistant-conversation-sidebar.module.css";

export function AssistantConversationSidebar() {
  const { params, navigate } = useAssistantNavigation();
  const { hydrated, threads } = useAssistantThreads();
  const [historyOpen, setHistoryOpen] = useState(false);
  const [pendingDeleteId, setPendingDeleteId] = useState<string | null>(null);
  const [deleteNotice, setDeleteNotice] = useState("");
  const [editing,setEditing] = useState<string|null>(null);
  const [title,setTitle] = useState("");
  const [removed,setRemoved] = useState<ConversationThread|null>(null);
  const renameRef = useRef<HTMLButtonElement|null>(null);
  useEffect(()=>{
    if (!removed) return;
    const timeout = setTimeout(()=>setRemoved(null),15000);
    return ()=>clearTimeout(timeout);
  },[removed]);
  function closeEdit(){
    setEditing(null);
    requestAnimationFrame(()=>renameRef.current?.focus());
  }
  const newChatRef = useRef<HTMLButtonElement>(null);
  const historyToggleRef = useRef<HTMLButtonElement>(null);
  const historyId = useId();
  const pendingDelete = threads.find(thread => thread.id === pendingDeleteId);
  const ThreadLink = protectedAssistant ? "a" : Link;
  const activeThreadId = params.get("thread");

  useEffect(() => {
    if (!pendingDelete && pendingDeleteId) setPendingDeleteId(null);
  }, [pendingDelete, pendingDeleteId]);

  return (
    <section className={`app-sidebar__threads ${styles.panel}`} aria-label="Conversations">
      <div className={`app-sidebar__threads-header ${styles.heading}`}>
        <span className="app-sidebar__threads-title">Conversations</span>
      </div>
      <div className={`app-sidebar__threads-actions ${styles.actions}`}>
        <button ref={newChatRef} type="button" className="app-sidebar__threads-new" disabled={!hydrated || params.get("new") === "1"}
          onClick={() => { navigate(); setHistoryOpen(false); }}>
          <span className="app-sidebar__icon" aria-hidden="true"><Plus /></span>
          <span className="app-sidebar__label">New chat</span>
        </button>
        <button ref={historyToggleRef} type="button" className={`app-sidebar__threads-new ${styles.toggle}`}
          aria-controls={historyId} aria-expanded={historyOpen} onClick={() => setHistoryOpen(open => !open)}>
          <span className="app-sidebar__label">Chat history</span>
          <ChevronDown size={16} aria-hidden="true" />
        </button>
      </div>

      <p className="sr-only" role="status">{deleteNotice}</p>
      {removed && <div className="workspace-undo">
        <span>Chat removed</span>
        <button type="button" onClick={()=>{
          // Give the restored copy a fresh identity. A deleted, in-flight reply stays deleted.
          const thread=browserAssistantStore().add({...removed,id:createId("thread"),updatedAt:Date.now()});
          setRemoved(null);setDeleteNotice("Chat restored.");
          navigate(thread.id);setHistoryOpen(false);
        }}>Undo</button>
      </div>}
      <nav id={historyId} aria-label="Chat history" className={`app-sidebar__threads-list ${styles.history}${historyOpen ? ` ${styles.historyOpen}` : ""}`}>
        {threads.map(thread => {
          const active = activeThreadId === thread.id;
          return (
            <div key={thread.id} className={`app-sidebar__thread-row${active ? " is-active" : ""}`}>
              {editing===thread.id ? (
                <form className="thread-rename" onSubmit={event=>{
                  event.preventDefault();
                  const next=title.trim();
                  if(!next)return;
                  browserAssistantStore().update(thread.id,item=>({...item,customTitle:next,title:next,updatedAt:Date.now()}));
                  closeEdit();
                }}>
                  <input autoFocus maxLength={100} value={title} aria-label="Conversation name"
                    onKeyDown={event=>{if(event.key==="Escape")closeEdit();}}
                    onChange={event=>setTitle(event.target.value)}/>
                  <button type="submit" disabled={!title.trim()}>Save name</button>
                  <button type="button" onClick={closeEdit}>Cancel</button>
                </form>
              ) : <>
              <ThreadLink href={assistantChatHref(thread.id)} className="app-sidebar__thread-link" aria-current={active ? "page" : undefined}
                {...(protectedAssistant ? {} : { prefetch: false })}
                onClick={event => {
                  if (event.button !== 0 || event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
                  if (historyOpen) historyToggleRef.current?.focus();
                  setHistoryOpen(false);
                }}>
                <span className={`app-sidebar__thread-title ${styles.title}`}>{thread.title}</span>
              </ThreadLink>
              {privateWorkspace && <button className="thread-rename-toggle" type="button"
                ref={element=>{if(element && element.dataset.id===renameRef.current?.dataset.id) renameRef.current=element;}}
                data-id={thread.id} aria-label={`Rename conversation ${thread.title}`} title="Rename conversation"
                onClick={event=>{renameRef.current=event.currentTarget;setEditing(thread.id);setTitle(thread.title.slice(0,100));}}>
                  <Pencil size={14} aria-hidden="true"/>
              </button>}
              <button type="button" className={`app-sidebar__thread-delete ${styles.deleteButton}`} aria-label={`Delete conversation ${thread.title}`}
                title="Delete conversation" onClick={() => setPendingDeleteId(thread.id)}>
                <Trash2 aria-hidden="true" />
              </button>
              </>}
            </div>
          );
        })}
      </nav>

      {pendingDelete ? (
        <DeleteConversationDialog key={pendingDelete.id} title={pendingDelete.title} fallbackFocus={newChatRef}
          onCancel={() => setPendingDeleteId(null)} onDelete={() => {
            if (privateWorkspace) setRemoved(durableThread(pendingDelete));
            browserAssistantStore().remove(pendingDelete.id);
            setDeleteNotice(`Conversation ${pendingDelete.title} removed from active chat history.`);
            setPendingDeleteId(null);
          }} />
      ) : null}
    </section>
  );
}
