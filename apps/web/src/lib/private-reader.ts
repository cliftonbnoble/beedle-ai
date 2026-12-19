"use client";

import { useEffect, useMemo, useState } from 'react';
import { assistantScopeFiltersSchema, type AssistantChatRequest } from '@beedle/shared';
import { privateWorkspace } from './deployment';
import { activeWorkspace, workspaceLifetime } from './workspace-session';

// Only transfer filter values that would identify a person or contain free
// text. A link alone must not restore them on a different device or account.
type Fields = Pick<NonNullable<AssistantChatRequest['filters']>, 'partyName'|'judgeNames'|'rulesSection'|'ordinanceSection'>;
function connect(key:string) {
  const signal=workspaceLifetime();
  try {
    const expiresAt=activeWorkspace().expiresAt;
    const channel=new BroadcastChannel('beedle-filter:'+activeWorkspace().account+':'+key);
    const close=()=>{channel.close();signal.removeEventListener('abort',close);};
    signal.addEventListener('abort',close,{once:true});
    return {channel,close,signal,expiresAt};
  } catch { return null; }
}

export function useFilterLink(fields?:Fields) {
  const token=useMemo(()=>privateWorkspace && (fields?.partyName || fields?.judgeNames?.length ||
    fields?.rulesSection || fields?.ordinanceSection) ? crypto.randomUUID() : '',[fields]);
  useEffect(()=>{
    if(!token || !fields) return;
    const wire=connect(token);
    if(!wire) return;
    const {judgeNames,partyName,rulesSection,ordinanceSection}=fields;
    wire.channel.onmessage=event=>{
      if(event.data==='get' && !wire.signal.aborted && Date.now()<wire.expiresAt)
        wire.channel.postMessage({judgeNames,partyName,rulesSection,ordinanceSection});
    };
    return wire.close;
  },[token,fields]);
  return token;
}

export function useReaderFields(token:string|null) {
  const [received,setReceived]=useState<{token:string;fields:Fields}|null>(null);
  useEffect(()=>{
    if(!privateWorkspace || !token || !/^[0-9a-f-]{36}$/.test(token)) return;
    const wire=connect(token);
    if(!wire) return;
    wire.channel.onmessage=event=>{
      if(wire.signal.aborted || event.data==='get')return;
      const parsed=assistantScopeFiltersSchema.safeParse(event.data);
      if(!parsed.success)return;
      const {partyName,judgeNames,rulesSection,ordinanceSection}=parsed.data;
      if(!partyName && !judgeNames?.length && !rulesSection && !ordinanceSection)return;
      setReceived({token,fields:{partyName,judgeNames,rulesSection,ordinanceSection}});
      wire.close();
    };
    wire.channel.postMessage('get');
    const timer=setTimeout(wire.close,6000);
    return ()=>{clearTimeout(timer);wire.close();};
  },[token]);
  return received && received.token===token ? received.fields : null;
}
