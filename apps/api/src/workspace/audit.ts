import {release} from './identity';

// Explicit, low-cardinality values only. Do not serialize a Request, exception,
// query string, path segment, client-supplied trace ID or the browser account.
const templates: [RegExp,string][] = [
  [/^\/(?:gateway\/v1\/)?search$/, 'search'],
  [/^\/gateway\/v1\/search\/browse$/, 'browse'],
  [/^\/gateway\/v1\/session$/, 'session'],
  [/^\/gateway\/v1\/history-key$/, 'device-history'],
  [/^\/(?:gateway\/v1\/)?dashboard$/, 'dashboard'],
  [/^\/(?:gateway\/v1\/api\/assistant\/chat|case-assistant)$/, 'assistant'],
  [/^\/(?:gateway\/v1\/)?source\/[^/]+$/, 'original'],
  [/^\/gateway\/v1\/references\/[^/]+\/[^/]+$/, 'reference'],
  [/^\/gateway\/v1\/decisions\/[^/]+\/chunks$/, 'chunks'],
  [/^\/search\/decision\/[^/]+$/, 'reader'],
  [/^\/(uploads|add-decision)$/, 'uploads'],
  [/^\/admin\/release-readiness$/, 'readiness'],
  [/^\/(?:_next\/static\/.*|favicon\.ico)$/, 'asset'],
  [/^\/ingest\/(?:workspace-session|session)$/, 'operator-session'],
  [/^\/ingest\/assistant\/chat$/, 'operator-chat'],
  [/^\/ingest\/assistant\/decisions\/[^/]+(?:\/original)?$/, 'operator-reader'],
  [/^\/ingest\/(?:upload|upload-key|decision-upload)$/, 'intake'],
  [/^\/ingest\/requests\/[^/]+(?:\/[^/]+)?$/, 'operator-review'],
  [/^\/$/, 'home']
];

type Principal = {role:'operator'|'member'|'machine'; id:string};
export async function audited(request: Request, surface: 'browser'|'probe'|'operator',
  run: (identify: (principal:Principal)=>void) => Promise<Response>) {
  let principal: Principal | undefined;
  const trace = crypto.randomUUID();
  const result = await run(actor=>{principal=actor;});
  const path = new URL(request.url).pathname;
  const route = templates.find(([match])=>match.test(path))?.[1] ?? 'unknown';
  let actor: string | null = null;
  if (principal) {
    const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(
      JSON.stringify(['workspace-audit-v1',surface,principal.id])));
    actor = Array.from(new Uint8Array(hash,0,16),n=>n.toString(16).padStart(2,'0')).join('');
  }
  const event = { trace, at:new Date().toISOString(), environment:release?.target ?? 'preview', surface,
    route, actor, role:principal?.role ?? 'unknown',
    method:['GET','POST','HEAD','OPTIONS'].includes(request.method)?request.method:'other',
    outcome:result.status<400?'allow':[401,403].includes(result.status)?'deny':'error', status:result.status };
  console.info(JSON.stringify(event));
  result.headers.set('x-beedle-request-id',trace);
  return result;
}
