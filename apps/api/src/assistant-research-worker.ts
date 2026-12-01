import { WorkerEntrypoint } from 'cloudflare:workers';
import { deploymentEnvironment } from './lib/deployment';
import { json, ServiceUnavailableError, toErrorResponse } from './lib/http';
import type { Env } from './lib/types';
import { runAssistantChat } from './services/assistant-chat';
import type { AssistantModelCompletion } from './services/assistant-openrouter';
import { decisionPage } from './services/assistant-decision-reader';
import { readOnlyResearchEnvironment } from './services/assistant-read-only';
import { documentPartitionEnvironment } from './services/corpus-partitions';
import { handleGetSource } from './routes/source';

// A named service binding exposes research to the authenticated portal. The
// default HTTP router retains its existing read-only corpus and model gates.
export class AssistantResearch extends WorkerEntrypoint<Env> {
  #researchEnvironment(target:string) {
    const env=deploymentEnvironment(this.env);
    if(env.APP_ENV==='local' || env.APP_ENV!==target || env.RELEASE_MAINTENANCE_ONLY==='true')
      throw new ServiceUnavailableError('Assistant corpus unavailable');
    return readOnlyResearchEnvironment(env);
  }

  async chat(target:string,input:unknown,complete:AssistantModelCompletion):Promise<Response> {
    try {
      const result=await runAssistantChat(this.#researchEnvironment(target),input,{
        corpusMode:'trusted_plus_provisional',openRouter:complete
      });
      const origin=target==='production'?'https://beedle-upload-operator.clifton23.workers.dev':'https://beedle-upload-staging.clifton23.workers.dev';
      const link=(rows:typeof result.citations)=>rows.map(row=>({...row,sourceLink:origin+'/ingest/assistant/decisions/'+encodeURIComponent(row.documentId)}));
      return json({...result,citations:link(result.citations),retrievedSources:link(result.retrievedSources)},{headers:{'Cache-Control':'private, no-store'}});
    } catch(error){return toErrorResponse(error);}
  }

  async decision(target:string,id:string,original:boolean):Promise<Response> {
    try {
      if(!/^[a-z0-9_-]{1,128}$/i.test(id))return new Response(null,{status:404});
      const env=this.#researchEnvironment(target);
      if(!original)return await decisionPage(env,id);
      const request=Object.assign(new Request(env.SOURCE_PROXY_BASE_URL),{params:{documentId:id}});
      return await handleGetSource(request,await documentPartitionEnvironment(env,id));
    } catch(error){return toErrorResponse(error);}
  }
}
