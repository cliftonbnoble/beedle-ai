// Dedicated preview release entry point, separate from the member binding.
// This module is never installed on the public or production Worker.
import { audited } from './audit';
import { jwtVerify } from 'jose';
import api from '../index';
import type { Env } from '../lib/types';
import { assertionHeader, machineSettings, remoteKeys } from './identity';
import { cleanRequest, closed, protect } from './gateway';

const origin = 'https://beedle-api-preview.clifton23.workers.dev';

type MachineEnv = Env & { WORKSPACE_MACHINE_CONFIG?: string };
export async function machineCheck(r: Request, env: MachineEnv, forward: (r: Request) => Promise<Response>) {
  return audited(r,'probe',async identify=>{
    const url = new URL(r.url);
    if (env.APP_ENV !== 'preview' || url.origin !== origin || url.search || url.hash) return closed(403);
    const assertion = r.headers.get(assertionHeader);
    if (!assertion || assertion.includes(',') || assertion.length > 16_384) return closed(401);
    let settings;
    try {
      settings = machineSettings.parse(JSON.parse(env.WORKSPACE_MACHINE_CONFIG ?? ''));
    } catch { return closed(503); }
    const {issuer, audience, clientId} = settings;
    try {
      const {payload, protectedHeader} = await jwtVerify(assertion, remoteKeys(issuer), {
        issuer, audience, algorithms: ['RS256'], requiredClaims: ['iat','exp','type','common_name','sub'],
        maxTokenAge: '1h', clockTolerance: 0
      });
      if (!protectedHeader.kid || payload.type !== 'app' || payload.common_name !== clientId ||
          payload.sub !== '' || payload.email !== undefined || !payload.iat || !payload.exp ||
          payload.exp <= payload.iat || payload.exp - payload.iat > 3600 ||
          (Array.isArray(payload.aud) && payload.aud.length !== 1)) return closed(401);
    } catch { return closed(401); }

    identify({role:'machine',id:clientId});
    const path = url.pathname;
    const allowed = r.method === 'GET' && (path === '/admin/release-readiness' || /^\/source\/[a-zA-Z0-9_-]{1,128}$/.test(path)) ||
      r.method === 'POST' && path === '/search' && r.headers.get('content-type') === 'application/json';
    if (!allowed || r.headers.has('origin') || r.headers.has('sec-fetch-site')) return closed(403);
    try {
      const response = await forward(cleanRequest(r,r.url,false));
      return response.status >= 300 && response.status < 400 ? closed(502) : protect(response);
    } catch { return closed(503); }
  });
}

export default {
  async fetch(request: Request, bindings: MachineEnv, ctx: ExecutionContext) {
    const { WORKSPACE_MACHINE_CONFIG: _machine, ...env } = bindings;
    return machineCheck(request, bindings, safe => api.fetch(safe, env, ctx));
  }
} satisfies ExportedHandler<MachineEnv>;
