import { audited } from './audit';
import { assertionHeader, release, runtimeConfig, resolveMember, type Member } from './identity';

export const prefix = '/gateway/v1';
export type WorkspaceSettings = { WORKSPACE_CONFIG?: string };
type GatewaySettings = WorkspaceSettings & {
  WORKSPACE_HISTORY_SECRET?: string;
  WORKSPACE_PILOT_HISTORY_SECRET?: string;
  WORKSPACE_PRODUCTION_HISTORY_SECRET?: string;
};
const canSeal = (value: unknown): value is string =>
  typeof value === 'string' && /^[0-9a-f]{64}$/.test(value) && !/^([0-9a-f])\1+$/.test(value);

// Only an opted-in browser needs this capability. The root stays in Pages.
// The account was calculated from issuer, audience, origin and verified subject.
async function deviceKey(request:Request, member:Member, secret?:string) {
  if (request.method!=='POST' || new URL(request.url).search || !sameSession(request,member) ||
      !browserPost(request) || request.headers.get('X-Beedle-History')!=='device-v1') return closed(403);
  if (!canSeal(secret)) return closed(503);
  const bytes=Uint8Array.from(secret.match(/../g)!, pair=>parseInt(pair,16));
  try {
    const root=await crypto.subtle.importKey('raw',bytes,{name:'HMAC',hash:'SHA-256'},false,['sign']);
    const scope=new TextEncoder().encode(JSON.stringify(['beedle-device-history-v1',member.account]));
    const key=await crypto.subtle.sign('HMAC',root,scope);
    return protect(new Response(key,{headers:{'content-type':'application/octet-stream',
      'cross-origin-resource-policy':'same-origin'}}));
  } finally { bytes.fill(0); }
}
type Handler = (request: Request) => Promise<Response>;

export function closed(status: number) {
  return Response.json({error: status === 401 ? 'Sign in to Beedle again.' : 'Workspace access unavailable.'}, {
    status, headers: {'cache-control':'private, no-store','x-content-type-options':'nosniff','referrer-policy':'no-referrer'}
  });
}

export function protect(response: Response) {
  const headers = new Headers(response.headers);
  for (const key of ['set-cookie','access-control-allow-origin','access-control-allow-credentials',
    'access-control-allow-headers','access-control-expose-headers','cdn-cache-control','cloudflare-cdn-cache-control']) headers.delete(key);
  headers.set('cache-control','private, no-store');
  headers.set('referrer-policy','no-referrer');
  headers.set('x-content-type-options','nosniff');
  headers.set('x-frame-options','DENY');
  headers.set('x-robots-tag','noindex, nofollow');
  return new Response(response.body,{status:response.status,headers});
}

function browserPost(request:Request) {
  return request.headers.get('Origin')===new URL(request.url).origin &&
    request.headers.get('Sec-Fetch-Site')==='same-origin' &&
    request.headers.get('X-Beedle-Workspace')==='1' &&
    /^application\/json(?:\s*;\s*charset=utf-8)?$/i.test(request.headers.get('content-type') ?? '');
}

// Only concrete, canonical browser operations. No arbitrary upstream names,
// path rewrites from input, query passthrough or automatic HEAD fallback.
export function memberPath(request: Request): string | null {
  const url = new URL(request.url);
  if (!url.pathname.startsWith(prefix + '/') || url.username || url.password || url.hash) return null;
  const path = url.pathname.slice(prefix.length);
  if (request.method === 'GET') {
    if (path === '/dashboard' && !url.search) return '/admin/dashboard/summary';
    if (/^\/source\/[a-zA-Z0-9_-]{1,128}$/.test(path) && !url.search) return path;
    if (/^\/decisions\/[a-zA-Z0-9_-]{1,128}\/chunks$/.test(path) && (!url.search || url.search === '?includeText=1')) return path;
    if (/^\/references\/(rule|ordinance)\/[a-zA-Z0-9_.:-]{1,200}$/.test(path)) {
      const allowed = new Set(['catalog','revision','sha256']);
      let valid = true;
      url.searchParams.forEach((value,key) => { if (!allowed.delete(key) || value.length > 200) valid = false; });
      return valid ? path : null;
    }
  }
  if (request.method !== 'POST' || url.search || !browserPost(request)) return null;
  if (path === '/search' || path === '/search/browse') return path;
  if (path === '/api/assistant/chat' && request.headers.get('X-Beedle-Assistant') === '1') return path;
  return null;
}

// An old tab must not submit its private thread after another account signs in.
// The account hint is only a consistency check, never a source of identity.
export function sameSession(request: Request, member: Member) {
  const hint = request.headers.get('X-Beedle-Account');
  return (request.method === 'GET' && hint === null) || hint === member.account;
}

export function cleanRequest(request: Request, url: string, includeAssertion: boolean) {
  const headers = new Headers();
  const allowed = ['content-type','accept','origin','sec-fetch-site','x-beedle-assistant','x-beedle-workspace','cf-connecting-ip'];
  if (includeAssertion) allowed.push(assertionHeader, "x-beedle-account");
  for (const name of allowed) {
    const value = request.headers.get(name);
    if (value) headers.set(name,value);
  }
  // Copying the Request maintains body streaming and cancellation in workerd.
  const copy = new Request(url, request);
  return new Request(copy,{headers,redirect:'manual'});
}

function allowedPage(path: string, member: Member) {
  if (path === '/' || path === '/favicon.ico' || path.startsWith('/_next/static/')) return true;
  if (/^\/(?:case-assistant|dashboard|search|search\/decision\/[a-zA-Z0-9_-]{1,128})(?:\/|\.rsc)?$/.test(path)) return true;
  return member.operator && /^\/(?:uploads|add-decision)(?:\/|\.rsc)?$/.test(path);
}

export async function gateway(request: Request, env: GatewaySettings, pages: Handler, api: Handler) {
  return audited(request,'browser',async identify=>{
    let config;
    try { config = await runtimeConfig(env.WORKSPACE_CONFIG); } catch { return closed(503); }
    const url = new URL(request.url);
    if (url.origin !== config.origin) return closed(403);
    const member = await resolveMember(request,config,undefined,release ? 1800 : undefined);
    if (!member) return closed(401);
    identify({role:member.operator?'operator':'member',id:member.account});
    try {
      // The two-reader pilot must never inherit a general preview history root.
      // Only the validated pilot origin and its exact reader roster can opt in.
      const pilot=config.pilotMode==='two-readers';
      const production=release?.target==='production';
      const historyRoot=production ? env.WORKSPACE_PRODUCTION_HISTORY_SECRET :
        pilot ? env.WORKSPACE_PILOT_HISTORY_SECRET : env.WORKSPACE_HISTORY_SECRET;
      if(release && (!canSeal(historyRoot) || env.WORKSPACE_HISTORY_SECRET!==undefined ||
        (production ? env.WORKSPACE_PILOT_HISTORY_SECRET : env.WORKSPACE_PRODUCTION_HISTORY_SECRET)!==undefined))return closed(503);
      if (url.pathname === prefix + '/session' && request.method === 'GET' && !url.search)
        return protect(Response.json({...member,deviceHistory:canSeal(historyRoot)}));
      if (url.pathname === prefix + '/history-key')
        return pilot && !canSeal(historyRoot) ? closed(403) : await deviceKey(request,member,historyRoot);
      if (url.pathname.startsWith(prefix + '/')) {
        if (!sameSession(request, member) || !memberPath(request)) return closed(403);
        const forwarded=cleanRequest(request,url.href,true);
        if(release)forwarded.headers.set('x-beedle-private-revision',release.revision);
        const reply = await api(forwarded);
        if(release && reply.headers.get('x-beedle-private-revision')!==release.revision)return closed(503);
        if (reply.status >= 300 && reply.status < 400) return closed(502);
        return protect(reply);
      }
      if (!['GET','HEAD'].includes(request.method) || !allowedPage(url.pathname,member)) return closed(403);
      // Preserve Next's RSC & prefetch headers, never expose Access credentials.
      // Translate only Next's decision chunk to the packaged viewer path.
      // Never decode other paths or encoded separators.
      if (/^\/_next\/static\/chunks\/app\/search\/decision\/(?:%5[Bb]documentId%5[Dd]|\[documentId\])\/page-[a-f0-9]+\.js$/.test(url.pathname))
        url.pathname=url.pathname.replace(/(?:%5[Bb]documentId%5[Dd]|\[documentId\])/,'viewer');
      const safe = cleanRequest(request,url.href,false);
      for (const name of ['rsc','next-router-prefetch','next-router-state-tree','next-url','if-none-match']) {
        const value = request.headers.get(name);
        if (value) safe.headers.set(name,value);
      }
      const response = await pages(safe);
      const location = response.headers.get('location');
      if (location && new URL(location,config.origin).origin !== config.origin) return closed(403);
      return protect(response);
    } catch { return closed(503); }
  });
}
