import { assistantChatRequestSchema } from '@beedle/shared';
import gateway from './corpus-upload-gateway';
import { handleCorpusUploadIntake } from './corpus-upload-intake';
import { json, readJson, ServiceUnavailableError, toErrorResponse } from './lib/http';
import type { Env } from './lib/types';
import type { AssistantResearch } from './assistant-research-worker';
import { completeAssistantViaOpenRouter, type AssistantModelCompletion } from './services/assistant-openrouter';
import { corpusUploadClaimQuery } from '../scripts/lib/corpus-upload-targets.mjs';

type Gateway = Parameters<typeof gateway.fetch>[1];
type AccessContext = Parameters<typeof gateway.fetch>[2];
type PortalEnv = Gateway & {
  ASSISTANT_RESEARCH: Pick<AssistantResearch,'chat'|'decision'>;
  ASSISTANT_OPENROUTER_KEY?: string;
  ASSISTANT_BUDGET_DB: D1Database;
  ASSISTANT_BUDGET_ID: string;
};
type Assets = Readonly<Record<string, {type:string; gzip:string}>>;
const production = 'https://beedle-upload-operator.clifton23.workers.dev';
const staging = 'https://beedle-upload-staging.clifton23.workers.dev';
const privateHeaders = {
  'Cache-Control':'private, no-store','X-Content-Type-Options':'nosniff',
  'X-Frame-Options':'DENY','X-Robots-Tag':'noindex, nofollow','Referrer-Policy':'no-referrer'
};
const budgetPolicy = JSON.stringify({llm:{perMinute:6,perDay:24},embedding:{perMinute:1,perDay:1},vector_write:{perMinute:1,perDay:1}});
const decisions = /^\/ingest\/assistant\/decisions\/([a-z0-9_-]{1,128})(\/original)?$/i;
const denied = () => new Response(null,{status:404,headers:privateHeaders});

function privateReply(reply:Response) {
  const headers=new Headers(reply.headers);
  for(const [name,value] of Object.entries(privateHeaders)) headers.set(name,value);
  return new Response(reply.body,{status:reply.status,headers});
}

export function createAssistantPortal(assets: Assets) {
  return {
    async fetch(request:Request,env:PortalEnv,ctx:AccessContext):Promise<Response> {
      const url=new URL(request.url);
      if(url.origin!==env.UPLOAD_ORIGIN || (url.origin!==staging && url.origin!==production)) return denied();
      const target=url.origin===production?'production':'preview';
      const { ASSISTANT_OPENROUTER_KEY:apiKey,ASSISTANT_BUDGET_DB:budget,ASSISTANT_RESEARCH:research,...uploadEnv }=env;
      // The private rehearsal uses its existing in-process intake. Production
      // always delegates uploads to its existing authenticated service binding.
      const intake=uploadEnv.CORPUS_UPLOAD_INTAKE ?? (target==='preview' ? {
        fetch:(req:Request)=>handleCorpusUploadIntake(req,uploadEnv as unknown as Env)
      }:undefined);
      if(!intake) return new Response(null,{status:503,headers:privateHeaders});
      const operator={...uploadEnv,CORPUS_UPLOAD_INTAKE:intake};
      const page=url.pathname==='/case-assistant';
      const chat=url.pathname==='/ingest/assistant/chat';
      const decision=decisions.exec(url.pathname);
      const landing=url.pathname==='/ingest/assistant';
      const asset=url.pathname.startsWith('/_next/static/') && Object.hasOwn(assets,url.pathname);
      const site=target==='production'?'https://beedle-ai.pages.dev':'https://upload-queue-d945a33.beedle-ai.pages.dev';
      const destination=url.pathname==='/add-decision'?'/ingest/upload':
        (url.pathname==='/dashboard' || url.pathname==='/search')?site+url.pathname:undefined;
      if(!page && !chat && !decision && !landing && !asset && !destination) return gateway.fetch(request,operator,ctx);
      if(request.method!==(chat?'POST':'GET') || (!page && url.search)) return denied();

      const session=await gateway.fetch(new Request(url.origin+'/ingest/session'),operator,ctx);
      if(session.status!==204) return session;
      try {
        if(chat){
          if(request.headers.get('Origin')!==url.origin || request.headers.get('Sec-Fetch-Site')!=='same-origin' ||
             request.headers.get('X-Beedle-Assistant')!=='1') return json({error:'Use the signed-in Assistant page'},{status:403,headers:privateHeaders});
          const input=assistantChatRequestSchema.parse(await readJson(request,{maxBytes:48*1024}));
          if(!apiKey || !budget || !env.ASSISTANT_BUDGET_ID) throw new ServiceUnavailableError('Assistant model is unavailable');
          let requested=false;
          const complete:AssistantModelCompletion=async(messages,deadlineAt)=>{
            if(requested) throw new ServiceUnavailableError('Assistant completion already requested');
            requested=true;
            const claim=await budget.prepare(corpusUploadClaimQuery).first<{partitionIndex:number;resourceId:string}>();
            if(claim?.partitionIndex!==17 || claim.resourceId!==env.ASSISTANT_BUDGET_ID)
              throw new ServiceUnavailableError('Assistant budget storage is unavailable');
            return completeAssistantViaOpenRouter({apiKey,budget:{APP_ENV:target,DB:budget,COMPUTE_BUDGETS_JSON:budgetPolicy}},
              messages,{deadlineAt,signal:request.signal});
          };
          return privateReply(await research.chat(target,input,complete));
        }
        if(decision) return privateReply(await research.decision(target,decision[1]!,Boolean(decision[2])));
        if(destination || landing) return new Response(null,{status:302,headers:{...privateHeaders,Location:destination??'/case-assistant'}});
        const rsc=request.headers.get('RSC')==='1';
        if(page && !rsc && url.search){
          const params=new URLSearchParams();
          const thread=url.searchParams.get('thread');
          if(url.searchParams.get('new')==='1') params.set('new','1');
          else if(thread && thread.length<=200) params.set('thread',thread);
          return new Response(null,{status:302,headers:{...privateHeaders,Location:'/case-assistant'+(params.size?'#'+params:'')}});
        }
        const entry=assets[page?(rsc?'/case-assistant.rsc':'/case-assistant.html'):url.pathname];
        if(!entry) return denied();
        const bytes=Uint8Array.from(atob(entry.gzip),c=>c.charCodeAt(0));
        const body=new Blob([bytes]).stream().pipeThrough(new DecompressionStream('gzip'));
        return new Response(body,{headers:{...privateHeaders,'Content-Type':entry.type,...(page?{Vary:'RSC'}:{})}});
      } catch(error){return privateReply(toErrorResponse(error));}
    }
  } satisfies ExportedHandler<PortalEnv>;
}
