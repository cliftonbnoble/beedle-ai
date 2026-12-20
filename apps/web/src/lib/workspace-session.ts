import { privateOperator, privateWorkspace } from './deployment';

export type WorkspaceUser = {account:string; name:string; operator:boolean; expiresAt:number; deviceHistory:boolean};
export const gatewayBase = '/gateway/v1';
export const expiredEvent = 'beedle:expired';
let assistantDraft: {id:string;text:string}|undefined;
export function prepareAssistantDraft(id:string,text:string) {
  activeWorkspace();
  assistantDraft={id,text};
}
export function takeAssistantDraft(id:string) {
  if(assistantDraft?.id!==id) return;
  const value=assistantDraft.text;
  assistantDraft=undefined;
  return value;
}
let searchDraft: string | undefined;
export function prepareSearch(terms:string) {
  activeWorkspace();
  searchDraft=terms;
}
export function takeSearchDraft() {
  const value=searchDraft;
  searchDraft=undefined;
  return value;
}
let current: WorkspaceUser | undefined;
let lifetime = new AbortController();

export function setWorkspaceUser(user?: WorkspaceUser) {
  if (!user || current?.account !== user.account) {
    assistantDraft=undefined;
    searchDraft=undefined;
    lifetime.abort();
    lifetime = new AbortController();
  }
  current = user;
}

export function workspaceLifetime() { return lifetime.signal; }

export function activeWorkspace() {
  if (!current || current.expiresAt <= Date.now()) throw new Error('Your session ended. Sign in again.');
  return current;
}

export class WorkspaceOffline extends Error {}

// Some supported browsers have AbortController without the static signal helpers.
export function abortEither(a:AbortSignal,b:AbortSignal) {
  if (typeof AbortSignal.any === 'function') return AbortSignal.any([a,b]);
  if (a.aborted || b.aborted) return a.aborted ? a : b;
  const result=new AbortController();
  const cancel=()=>{
    a.removeEventListener('abort',cancel);
    b.removeEventListener('abort',cancel);
    result.abort();
  };
  a.addEventListener('abort',cancel,{once:true});
  b.addEventListener('abort',cancel,{once:true});
  return result.signal;
}

export function abortAfter(ms:number) {
  if (typeof AbortSignal.timeout === 'function') return AbortSignal.timeout(ms);
  const result=new AbortController();
  setTimeout(()=>result.abort(),ms);
  return result.signal;
}

export async function getWorkspaceSession(signal:AbortSignal):Promise<WorkspaceUser> {
  const response = await fetch(privateOperator?'/ingest/workspace-session':gatewayBase+'/session', {
    credentials:'same-origin',cache:'no-store',redirect:'manual',signal
  }).catch(error=>{
    if (error instanceof TypeError || signal.aborted) throw new WorkspaceOffline();
    throw error;
  });
  if (response.status>=500 && !response.headers.get('content-type')?.includes('text/html'))
    throw new WorkspaceOffline();
  if (response.status !== 200 || !response.headers.get('content-type')?.includes('application/json'))
    throw new Error('Sign in to use this workspace.');
  const user: unknown = await response.json();
  if (!user || typeof user !== 'object' || !('account' in user) || typeof user.account !== 'string' ||
      !/^[a-f0-9]{64}$/.test(user.account) || !('operator' in user) || typeof user.operator !== 'boolean' ||
      !('name' in user) || typeof user.name !== 'string' || !user.name.trim() || user.name.length>80 ||
      !('expiresAt' in user) || typeof user.expiresAt !== 'number' || !Number.isSafeInteger(user.expiresAt) ||
      user.expiresAt <= Date.now() || (privateOperator && !user.operator) || user.expiresAt > Date.now()+(privateOperator?1:8)*3600_000+60_000)
    throw new Error('Invalid workspace session.');
  const deviceHistory = privateWorkspace && !privateOperator && 'deviceHistory' in user && user.deviceHistory === true &&
    window.isSecureContext && Boolean(navigator.locks && window.crypto.subtle);
  return {account:user.account,name:user.name,operator:user.operator,expiresAt:user.expiresAt,deviceHistory};
}

// A request accepted just before removal can finish before the next poll.
// Check again after reading the entire reply, without replaying the request.
export async function withSessionConfirmation<T>(read:()=>Promise<T>, signal?:AbortSignal):Promise<T> {
  const owner=activeWorkspace();
  const scope=workspaceLifetime();
  const result=await read();
  if (scope.aborted || signal?.aborted) throw new Error('Request canceled.');
  const deadline=abortEither(scope,abortAfter(10_000));
  const check=signal ? abortEither(deadline,signal) : deadline;
  try {
    const next=await getWorkspaceSession(check);
    if (check.aborted || activeWorkspace().account!==owner.account || next.account!==owner.account ||
        next.operator!==owner.operator || next.deviceHistory!==owner.deviceHistory) {
      throw new Error('Session changed.');
    }
    return result;
  } catch {
    // A canceled request from a previous session cannot lock its successor.
    if (!scope.aborted && !signal?.aborted) window.dispatchEvent(new Event(expiredEvent));
    throw new Error('Could not confirm access. Reopen the workspace.');
  }
}

export async function workspaceFetch(path:string,init:RequestInit) {
  const user=activeWorkspace();
  const headers = new Headers(init.headers);
  headers.set('X-Beedle-Workspace','1');
  headers.set('X-Beedle-Account',user.account);
  const sessionSignal = lifetime.signal;
  const signal = init.signal ? abortEither(sessionSignal,init.signal) : sessionSignal;
  if (privateOperator && path !== '/ingest/assistant/chat') throw new Error('Invalid operator operation.');
  const response = await fetch(privateOperator ? path : gatewayBase+path, {
    ...init,headers,cache:'no-store',redirect:'manual',credentials:'same-origin',signal
  });
  if (sessionSignal.aborted || current?.account !== user.account) throw new Error('Session changed.');
  if ([401,403].includes(response.status) || response.type==='opaqueredirect' ||
      response.headers.get('content-type')?.includes('text/html')) {
    window.dispatchEvent(new Event(expiredEvent));
    throw new Error('Sign in to Beedle again.');
  }
  return response;
}

// Saved links may point to an older deployment. Only IDs select an original.
export function originalHref(documentId:string, url?:string | null) {
  if (!url) return undefined;
  if (privateWorkspace) return /^[a-zA-Z0-9_-]{1,128}$/.test(documentId) ? gatewayBase+'/source/'+documentId : undefined;
  return /^https?:\/\//i.test(url) ? url : undefined;
}

export function historyPreference(user:WorkspaceUser) {
  return 'beedle-private-history-sealed:'+user.account;
}
export function rememberHistory() {
  if (privateOperator) return false;
  if (!privateWorkspace) return true;
  const user = current;
  if (!user?.deviceHistory || user.expiresAt <= Date.now()) return false;
  try { return localStorage.getItem(historyPreference(user)) === 'yes'; }
  catch { return false; }
}
