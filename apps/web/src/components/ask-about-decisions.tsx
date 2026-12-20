"use client";
import {useState} from "react";
import {useRouter} from "next/navigation";
import {assistantScopeFiltersSchema, type AssistantChatRequest} from "@beedle/shared";
import {MessageSquare} from "lucide-react";
import {privateWorkspace} from "@/lib/deployment";
import {assistantChatHref} from "@/lib/assistant-navigation";
import {activeWorkspace,prepareAssistantDraft} from "@/lib/workspace-session";
import {browserAssistantStore} from "./assistant-thread-browser";
import {createEmptyThread} from "./assistant-thread-store";

export type DecisionChoice={documentId:string;citation:string};

export function AskAboutDecisions({choices,scope,trustedOnly=false}:{
  choices:DecisionChoice[];scope?:AssistantChatRequest["filters"];trustedOnly?:boolean;
}){
  const router=useRouter();
  const [issue,setIssue]=useState("");
  const [busy,setBusy]=useState(false);
  if(!privateWorkspace || !choices.length)return null;
  async function open(){
    if(busy)return;
    setBusy(true);setIssue("");
    try {
      const user=activeWorkspace();
      const selected=assistantScopeFiltersSchema.safeParse({...scope,documentIds:choices.map(row=>row.documentId)});
      if (!selected.success || choices.some(c=>!c.citation || c.citation.length>200) ||
          new Set(choices.map(c=>c.documentId)).size!==choices.length) {
        setIssue("Narrow the filters or choose up to eight distinct decisions before opening Assistant.");
        setBusy(false);return;
      }
      const {indexCodes,judgeNames,documentIds,...extra}=selected.data;
      const store=browserAssistantStore();
      await store.start();
      if(user.account!==activeWorkspace().account || store!==browserAssistantStore())return;
      const thread=store.add({...createEmptyThread(indexCodes),judgeNames,selectedDocumentIds:documentIds,
        decisionChoices:choices,extraFilters:extra,trustedOnly});
      const draft=choices.length===1?"What did the decision order, and why?":"Compare the facts and orders in these decisions. What explains the differences?";
      prepareAssistantDraft(thread.id,draft);
      router.push(assistantChatHref(thread.id));
    } catch {
      setIssue("Couldn’t open the selected decisions. Check your session and try again.");setBusy(false);
    }
  }
  return <div className="decision-ask">
    <button type="button" className="button-secondary" disabled={busy} onClick={()=>void open()}>
      <MessageSquare size={15} aria-hidden="true"/>
      {choices.length===1?"Ask about this decision":"Compare selected ("+choices.length+")"}
    </button>
    {issue && <p role="alert">{issue}</p>}
  </div>;
}
