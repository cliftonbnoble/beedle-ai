// Private preview only. This file is never imported into a browser bundle.
import { semanticSmoke } from './release-smoke.mjs';
import { assertCanaryEvidence, publicAssistantCanary } from './public-assistant-smoke.mjs';

const preview = 'https://beedle-api-preview.clifton23.workers.dev';
const alias = /^https:\/\/[a-z0-9][a-z0-9-]{0,61}\.beedle-ai\.pages\.dev$/;
const privateOrigin = value => value === 'https://owner.beedle-owner-pilot.pages.dev' || alias.test(value);
function check(value) {
  if (!value) throw Error('Private preview check failed');
}

function uncached(response) {
  const directives=(response.headers.get('cache-control')??'').toLowerCase().split(',').map(x=>x.trim());
  return directives.includes('no-store') && !directives.includes('public');
}

export function previewTransport({clientId,clientSecret}, send=fetch) {
  check(/^[a-f0-9]{32}\.access$/.test(clientId) && typeof clientSecret==='string' && /^[!-~]{24,256}$/.test(clientSecret));
  return async (target, init) => {
    const url=new URL(target);
    const read=init.method==='GET' && (url.pathname==='/admin/release-readiness' || /^\/source\/[a-zA-Z0-9_-]{1,128}$/.test(url.pathname));
    const search=init.method==='POST' && url.pathname==='/search' && typeof init.body==='string';
    check(url.origin===preview && !url.username && !url.password && !url.search && !url.hash && (read || search));
    const headers={'CF-Access-Client-Id':clientId,'CF-Access-Client-Secret':clientSecret,'cache-control':'no-cache','user-agent':'Beedle-Release-Smoke/1.0',
      ...(search?{'content-type':'application/json'}:{})};
    let r;
    try {
      r=await send(url,{method:init.method,body:search?init.body:undefined,headers,signal:init.signal,
        credentials:'omit',redirect:'manual',cache:'no-store'});
    } catch { throw Error('Private preview transport unavailable'); }
    if (r.redirected || r.status>=300 && r.status<400 || r.headers.has('location') ||
        /^text\/html/i.test(r.headers.get('content-type')??'') ||
        r.ok && (!uncached(r) ||
        (!url.pathname.startsWith('/source/') && !/^application\/json(?:;|$)/i.test(r.headers.get('content-type')??'')))) {
      void r.body?.cancel().catch(()=>{});
      throw Error('Unexpected private preview response');
    }
    return r;
  };
}

// Policy must redirect to this team or explicitly deny. Never follow a challenge.
export async function anonymousDenial(endpoint,issuer,send=fetch) {
  try { return await checkAnonymousDenial(endpoint,issuer,send); }
  catch { throw Error('Private preview check failed'); }
}

async function checkAnonymousDenial(endpoint,issuer,send) {
  const target=new URL(endpoint);
  check((target.origin===preview || privateOrigin(target.origin)) && !target.username && !target.password &&
    !target.search && !target.hash && /^https:\/\/[a-z0-9-]+\.cloudflareaccess\.com$/.test(issuer));
  const response=await send(target,{method:'GET',credentials:'omit',redirect:'manual',cache:'no-store',signal:AbortSignal.timeout(10000)});
  const reader=response.body?.getReader();
  try {
    check(!response.redirected);
    const location=response.headers.get('location');
    if (location!==null) {
      const login=new URL(location);
      check([302,303,307].includes(response.status) && !login.username && !login.password &&
        login.origin===issuer && login.pathname==='/cdn-cgi/access/login/'+target.hostname && uncached(response));
      return 'challenge';
    }
    check([401,403].includes(response.status) && uncached(response));
    // A status alone is insufficient. Accept only the exact
    // bounded error emitted by closed(). Never include response data in output.
    const type=response.headers.get('content-type');
    check(type!==null && /^application\/json(?:;|$)/i.test(type));
    const message=response.status===401?'Sign in to Beedle again.':'Workspace access unavailable.';
    const expected=new TextEncoder().encode(JSON.stringify({error:message}));
    let offset=0;
    while(reader) {
      const {value,done}=await reader.read();
      if(done) break;
      check(type!==null && offset+value.length<=expected.length);
      for(const byte of value)check(byte===expected[offset++]);
    }
    check(offset===expected.length);
    return 'denied';
  } finally { void reader?.cancel().catch(()=>{}); }
}

export async function machinePreviewSmoke(options, credentials, issuer, send=fetch) {
  check(options.environment==='preview' && options.apiBase===preview);
  const denial=await anonymousDenial(preview+'/admin/release-readiness',issuer,send);
  check(denial==='challenge');
  const proof=await semanticSmoke({...options,fetchImpl:previewTransport(credentials,send)});
  return {denial,proof};
}

// A separate test on a signed-in Playwright Page. Never read or export session
// cookies. No tracing, screenshots, or repeated paid requests in this check.
export async function memberPreviewSmoke(page, origin, plan, corpusRevision) {
  check(privateOrigin(origin) && new URL(page.url()).origin===origin);
  const canary=publicAssistantCanary(plan);
  check(/^[a-zA-Z0-9_-]{1,128}$/.test(canary.documentId));
  const original=origin+'/gateway/v1/source/'+canary.documentId;
  const {answer,digest}=await page.evaluate(async ({origin,original,canary})=>{
    if(location.origin!==origin) throw Error('Preview changed');
    async function bounded(path,max,init={},binary=false) {
      const r=await fetch(path,{...init,credentials:'same-origin',mode:'same-origin',cache:'no-store',redirect:'error',
        signal:AbortSignal.timeout(45000)});
      const type=r.headers.get('content-type')??'';
      const directives=(r.headers.get('cache-control')??'').toLowerCase().split(',').map(x=>x.trim());
      if(r.status!==200 || !directives.includes('no-store') || directives.includes('public') || r.headers.has('x-beedle-source-fallback') ||
         (binary?/^text\/html/i.test(type):!/^application\/json(?:;|$)/i.test(type))) throw Error('Preview rejected');
      const reader=r.body.getReader(), parts=[];
      let size=0;
      for(;;) {
        const {value,done}=await reader.read();
        if(done)break;
        size+=value.length;
        if(size>max){ await reader.cancel();throw Error('Body exceeds bound'); }
        parts.push(value);
      }
      const body=new Blob(parts);
      return binary ? body.arrayBuffer() : JSON.parse(await body.text());
    }
    const session=await bounded('/gateway/v1/session',4096);
    if(!/^[a-f0-9]{64}$/.test(session.account) || !(session.expiresAt>Date.now()+90000))throw Error('Session unavailable');
    const headers={'X-Beedle-Account':session.account};
    const bytes=await bounded(original,16*1024*1024,{headers},true);
    const digest=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',bytes)),b=>b.toString(16).padStart(2,'0')).join('');
    if (digest!==canary.sha256)throw Error('Preview original mismatch');
    const answer=await bounded('/gateway/v1/api/assistant/chat',128*1024,{method:'POST',
      headers:{...headers,'Content-Type':'application/json','X-Beedle-Assistant':'1','X-Beedle-Workspace':'1'},
      body:JSON.stringify({messages:[{role:'user',content:canary.question}],filters:{documentIds:[canary.documentId]},limit:1})});
    return {answer,digest};
  },{origin,original,canary}).catch(()=>{throw Error('Signed-in preview check failed');});
  check(digest===canary.sha256);
  assertCanaryEvidence(answer,corpusRevision,canary,original);
  return {passed:true};
}
