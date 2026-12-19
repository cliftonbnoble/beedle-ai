import type {createAssistantPortal, PortalEnv} from '../assistant-portal';
import {assistantOperatorOrigins} from '../services/assistant-operator-model';
import {operatorSettings, resolveMember} from './identity';
import {closed, protect} from './gateway';
import {audited} from './audit';

const origin = assistantOperatorOrigins.preview;
export type OperatorSettings = { WORKSPACE_OPERATOR_CONFIG?:string };
type Portal=ReturnType<typeof createAssistantPortal>;

// This additional boundary is enabled at build time for the isolated portal.
// The existing Access context, exact operator, CSRF and intake checks still run.
export async function privateOperator(request:Request,bindings:PortalEnv & OperatorSettings,
  context:Parameters<Portal['fetch']>[2], portal:Portal) {
  return audited(request,'operator',async identify=>{
    const url=new URL(request.url);
    if(url.origin!==origin || bindings.UPLOAD_ORIGIN!==origin) return closed(403);
    const {WORKSPACE_OPERATOR_CONFIG:raw,...env}=bindings;
    let config;
    try {config=operatorSettings.parse(JSON.parse(raw??''));} catch {return closed(503);}
    if(config.audience!==env.UPLOAD_ACCESS_AUD || config.audience===config.memberAudience ||
      !config.operator.operator || config.operator.email!==env.UPLOAD_OPERATOR_EMAIL?.toLowerCase())return closed(403);
    const actor=await resolveMember(request,{issuer:config.issuer,origin,audience:config.audience,
      members:[config.operator]},undefined,3600);
    if(!actor?.operator)return closed(401);
    identify({role:'operator',id:actor.account});
    // The private portal accepts mutations only from its own browser surface.
    // An authenticated user or a client-supplied upload header alone is insufficient.
    if (request.method==='POST' && (request.headers.get('origin')!==origin ||
        request.headers.get('sec-fetch-site')!=='same-origin')) return closed(403);
    const session=url.pathname==='/ingest/workspace-session';
    if(session && (request.method!=='GET'||url.search))return closed(403);
    if(url.pathname==='/ingest/assistant/chat' && request.headers.get('x-beedle-account')!==actor.account)return closed(403);
    const headers=new Headers(request.headers);
    for(const key of ['cookie','authorization','cf-access-jwt-assertion','cf-access-authenticated-user-email',
      'cf-access-client-id','cf-access-client-secret','x-beedle-account'])headers.delete(key);
    try {
      const clean=session?new Request(origin+'/ingest/session'):new Request(request,{headers,redirect:'manual'});
      const response=await portal.fetch(clean,{...env,APP_SITE_ORIGIN:config.memberOrigin},context);
      if(session) return response.status===204?protect(Response.json(actor)):closed(403);
      if(response.status===302 && ['/dashboard','/search'].includes(url.pathname))
        return protect(Response.redirect(config.memberOrigin+url.pathname,302));
      return protect(response);
    } catch {return closed(503);}
  });
}
