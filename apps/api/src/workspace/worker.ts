// Defaults to preview. Only a pinned release and a private service binding may
// invoke this Worker. It has no public URL, queue handlers or operator RPCs.
import api, { routeInventory } from '../index';
import type {Env} from '../lib/types';
import {closed, cleanRequest, memberPath, sameSession, prefix, protect, type WorkspaceSettings} from './gateway';
import {matchesPin, release, runtimeConfig, resolveMember} from './identity';

const grants = routeInventory.filter(row => row.policy === 'Member' || row.policy === 'Summary').map(row => ({
  method:row.method,
  pattern:new RegExp('^'+row.path.split('/').map(part=>part.startsWith(':')?'[^/]+':part).join('/')+'$')
}));

export default {
  async fetch(request:Request, bindings:Env & WorkspaceSettings, ctx:ExecutionContext) {
    if (bindings.APP_ENV !== (release?.target ?? 'preview')) return closed(503);
    if (release && (bindings.DEPLOYMENT_READY!=='true' || bindings.RELEASE_REVISION!==release.revision ||
      typeof bindings.CORPUS_PARTITIONS_JSON!=='string' || typeof bindings.CORPUS_COLLECTION_INVENTORY!=='string' ||
      request.headers.get('x-beedle-private-revision')!==release.revision ||
      !await matchesPin(JSON.stringify([bindings.CORPUS_PARTITIONS_JSON,bindings.CORPUS_COLLECTION_INVENTORY]),release.corpus)))return closed(503);
    let config;
    try { config = await runtimeConfig(bindings.WORKSPACE_CONFIG); } catch { return closed(503); }
    const url = new URL(request.url);
    if (url.origin !== config.origin) return closed(403);
    const member = await resolveMember(request,config,undefined,release ? 1800 : undefined);
    if (!member) return closed(401);
    const path = memberPath(request);
    if (!sameSession(request,member) || !path || !grants.some(row=>row.method===request.method && row.pattern.test(path))) return closed(403);
    const {WORKSPACE_CONFIG: _config, ...resources} = bindings;
    const env:Env = {
      ...resources,
      WORKSPACE_ACTOR:member.account,
      WORKSPACE_SCOPE:member.account + (member.operator ? ':operator' : ':reader'),
      SOURCE_PROXY_BASE_URL: config.origin + prefix,
      CORS_ALLOWED_ORIGINS: config.origin
    };
    const upstream = cleanRequest(request, config.origin + path + url.search, false);
    const response=protect(await api.fetch(upstream,env,ctx));
    if(release)response.headers.set('x-beedle-private-revision',release.revision);
    return response;
  }
} satisfies ExportedHandler<Env & WorkspaceSettings>;
