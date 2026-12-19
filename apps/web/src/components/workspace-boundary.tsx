"use client";
import { createContext, useContext, useEffect, useState, type ReactNode } from 'react';
import { privateOperator, privateWorkspace } from '@/lib/deployment';
import { WorkspaceOffline, expiredEvent, getWorkspaceSession, historyPreference, rememberHistory, setWorkspaceUser, type WorkspaceUser } from '@/lib/workspace-session';
import { disposeAssistantStore } from './assistant-thread-browser';

const Session = createContext<WorkspaceUser | null>(null);
export const useWorkspaceUser = () => useContext(Session);
const logoutKey = 'beedle-private-signout';
const signedOut = 'beedle:signout';

export function WorkspaceAccount(){
  const user = useWorkspaceUser();
  const [error,setError] = useState(false);
  if (!user) return null;
  const saved = rememberHistory();
  function changeHistory(){
    if(!user || !window.confirm(saved
      ? 'Reload in temporary mode? Saved conversations stay on this device, hidden until you opt in again.'
      : 'Use only on your own device. Future chats will be encrypted in this browser for your account. Anyone using your signed-in session can read them. Reload now? Temporary chats and unsent text will be lost.')) return;
    try {
      if (saved) localStorage.removeItem(historyPreference(user));
      else localStorage.setItem(historyPreference(user),'yes');
      window.location.replace('/case-assistant');
    } catch { setError(true); }
  }
  return <details className="workspace-account">
    <summary>{user.name} · {user.operator ? 'Operator' : 'Researcher'}</summary>
    <p>{saved?'Encrypted history on this device':'Temporary chats · this tab only'}</p>
    {user.deviceHistory && <button type="button" onClick={changeHistory}>{saved?'Use temporary chats':'Remember future chats'}</button>}
    {error && <p role="alert">This browser blocked storage.</p>}
    <button type="button" onClick={()=>{
      if(window.confirm('Sign out of Beedle and all other Cloudflare Access apps on this team? Temporary chats and unsent text in your Beedle tabs will be lost. On a shared computer, also sign out of Google and close the browser. Originals stay in Downloads.'))
        window.dispatchEvent(new Event(signedOut));
    }}>Sign out</button>
  </details>;
}

function SessionGate({children}:{children:ReactNode}) {
  const [user,setUser] = useState<WorkspaceUser | null>(null);
  const [locked,setLocked] = useState('');
  const [offline,setOffline] = useState(false);
  const [warning,setWarning] = useState(false);
  const [returnTo,setReturnTo] = useState('/search');
  useEffect(()=>{
    let stopped=false, checking:AbortController|undefined, expiry:ReturnType<typeof setTimeout>|undefined;
    let active:WorkspaceUser|undefined;
    let warn:ReturnType<typeof setTimeout>|undefined;
    const cleanPage=privateOperator?'/case-assistant':
      ['/case-assistant','/dashboard','/search'].includes(location.pathname)?location.pathname:'/search';
    setReturnTo(cleanPage);
    const hide=()=>{ document.documentElement.dataset.workspaceLocked='true'; };
    const reveal=()=>{ delete document.documentElement.dataset.workspaceLocked; };
    let channel:BroadcastChannel|undefined;
    try { channel=new BroadcastChannel(logoutKey); } catch { /* Storage and session checks remain active. */ }
    const clear=()=>{
      checking?.abort();
      clearTimeout(expiry);clearTimeout(warn);
      setWorkspaceUser();
      disposeAssistantStore();
    };
    function lock(reason='Check that you used your invited account. If access is still denied, contact the workspace owner.'){
      if(stopped) return;
      stopped=true;
      hide();
      clear();
      setUser(null);setLocked(reason);setOffline(false);setWarning(false);
    }
    function signOut(){
      if(stopped) return;
      channel?.postMessage('logout');
      try { localStorage.setItem(logoutKey,crypto.randomUUID()); } catch { /* The active tab still locks. */ }
      lock('You signed out.');
      window.location.replace('/cdn-cgi/access/logout');
    }
    function storage(event:StorageEvent){
      if(event.key===null || event.key===logoutKey) lock('This browser signed out or cleared its site data.');
      else if(active && event.key===historyPreference(active)) lock('Chat storage changed in another tab. Reopen Beedle to use the new preference.');
    }
    const expired=()=>lock('Your sign-in ended. Temporary chats and unsent text were cleared.');
    const denied=()=>lock();
    const pastEnd=()=>Boolean(active && Date.now()>=active.expiresAt);
    async function verify(){
      if(stopped || document.hidden) return;
      if(pastEnd()){expired();return;}
      const attempt=new AbortController();
      checking?.abort();checking=attempt;
      let timeout=false;
      const deadline=setTimeout(()=>{timeout=true;attempt.abort();},10000);
      try {
        const next=await getWorkspaceSession(attempt.signal);
        if(stopped || attempt.signal.aborted || checking!==attempt) return;
        if(pastEnd()){expired();return;}
        if(active && (active.account!==next.account || active.operator!==next.operator || active.deviceHistory!==next.deviceHistory)){lock();return;}
        clearTimeout(expiry);clearTimeout(warn);
        const remaining=next.expiresAt-Date.now();
        expiry=setTimeout(expired,Math.max(0,remaining));
        setWarning(remaining<=300000);
        if(remaining>300000) warn=setTimeout(()=>setWarning(true),remaining-300000);
        setOffline(false);
        if (!active) channel?.postMessage({account: next.account, operator: next.operator});
        active=next;
        setWorkspaceUser(next);setUser(next);
        if(!document.hidden) reveal();
      } catch (error) {
        if (stopped || checking!==attempt || (attempt.signal.aborted && !timeout)) return;
        if (pastEnd()) {expired();return;}
        if (timeout || error instanceof WorkspaceOffline) {
          // Keep the mounted tree hidden. Only the session GET may retry.
          hide();setOffline(true);
        } else lock();
      } finally {clearTimeout(deadline);}
    }
    function visibility(){ if(document.hidden) {hide();checking?.abort();} else {void verify();} }
    function restore(event:PageTransitionEvent){ if(event.persisted) {hide();void verify();} }
    function onFocus(){ if(!stopped){hide();void verify();} }
    if(channel)channel.onmessage=({data})=>{
      if (data==='logout' || (active && (data?.account!==active.account || data?.operator!==active.operator))) lock();
    };
    window.addEventListener('storage',storage);
    window.addEventListener(signedOut,signOut);
    window.addEventListener(expiredEvent,denied);
    window.addEventListener('beedle:check-session',verify);
    window.addEventListener('pagehide',hide);
    window.addEventListener('pageshow',restore);
    window.addEventListener('focus',onFocus);
    document.addEventListener('visibilitychange',visibility);
    const poll=setInterval(()=>{if(!document.hidden) void verify();},60000);
    void verify();
    return ()=>{
      stopped=true;clear();clearInterval(poll);channel?.close();reveal();
      window.removeEventListener('storage',storage);
      window.removeEventListener(signedOut,signOut);
      window.removeEventListener(expiredEvent,denied);
      window.removeEventListener('beedle:check-session',verify);
      window.removeEventListener('pagehide',hide);
      window.removeEventListener('pageshow',restore);
      window.removeEventListener('focus',onFocus);
      document.removeEventListener('visibilitychange',visibility);
    };
  },[]);
  const status=<main className="workspace-check" data-workspace-mode={privateOperator?"operator":"member"} role="status"><h1>Beedle AI</h1>
    {locked ? <><p>Your workspace is locked. {locked}</p>
      <a className="button-primary" href={returnTo}>Sign in again</a></> : offline ? <>
        <p>Can’t reach Beedle. Your workspace is hidden until we verify your session.</p>
        <button type="button" className="button-primary" onClick={()=>window.dispatchEvent(new Event('beedle:check-session'))}>Check connection</button>
      </> : <p>Checking your session…</p>}</main>;
  if (!user) return status;
  return <Session.Provider value={user}>
    {offline && status}
    <div className="workspace-private" inert={offline}>
      {warning && <div className="workspace-expiry" role="status">Session ends at {new Date(user.expiresAt).toLocaleTimeString([], {hour:'numeric',minute:'2-digit'})}. Temporary chats and unsent text will be cleared. <a href={returnTo} target="_blank" rel="noopener noreferrer">Check sign-in in a new tab</a></div>}
      {children}
    </div>
  </Session.Provider>;
}

export function WorkspaceBoundary({children}:{children:ReactNode}) {
  return (privateWorkspace || privateOperator) ? <SessionGate>{children}</SessionGate> : children;
}
