import { WorkerEntrypoint } from 'cloudflare:workers';
import { z } from 'zod';
import { createAssistantPortal, type PortalEnv } from './assistant-portal';
import { privateOperator, type OperatorSettings } from './workspace/operator';
import { RequestQuotaError } from './lib/http';
import { ProviderOperationError, type ProviderFailure } from './lib/provider-operation';
import { completeAssistantViaOpenRouter, type AssistantModelMessages } from './services/assistant-openrouter';
import { assistantOperatorModelRoute, assistantOperatorOrigins } from './services/assistant-operator-model';

type Target = keyof typeof assistantOperatorOrigins;
type CompletionReply =
  | {ok:true; result:{model:string; content:string}}
  | {ok:false; reason:ProviderFailure|'compute_limited'|'budget_unavailable'};
export type AssistantModelBinding = {
  completePublicAssistant(target:Target, messages:AssistantModelMessages, deadlineAt:number):Promise<CompletionReply>;
};

const prompt = z.tuple([
  z.object({role:z.literal('system'), content:z.string().min(1).max(4096)}).strict(),
  z.object({role:z.literal('user'), content:z.string().min(1).max(96*1024)}).strict()
]);

export function createAssistantOperator(assets: Parameters<typeof createAssistantPortal>[0], privatePreview = false) {
  const portal = createAssistantPortal(assets);
  return class AssistantOperator extends WorkerEntrypoint<PortalEnv & OperatorSettings> implements AssistantModelBinding {
    fetch(request:Request) {
      if (privatePreview) return privateOperator(request,this.env,this.ctx,portal);
      return portal.fetch(request, this.env, this.ctx);
    }

    async completePublicAssistant(target:unknown, messages:unknown, deadlineAt:number):Promise<CompletionReply> {
      // Only the API's service binding can invoke this method. HTTP still enters the Access gate.
      if (privatePreview && target!=='preview') return {ok:false,reason:'unconfigured'};
      if ((target!=='production' && target!=='preview') || this.env.UPLOAD_ORIGIN !== assistantOperatorOrigins[target])
        return {ok:false, reason:'unconfigured'};
      const parsed = prompt.safeParse(messages);
      if (!parsed.success || !Number.isSafeInteger(deadlineAt) ||
          new TextEncoder().encode(JSON.stringify(parsed.data)).byteLength > 128*1024)
        return {ok:false, reason:'unconfigured'};
      const remaining = Math.min(deadlineAt, Date.now()+18_000);
      if (remaining<=Date.now()) return {ok:false, reason:'timeout'};
      try {
        const route = await assistantOperatorModelRoute(this.env, target);
        const result = await completeAssistantViaOpenRouter(route, parsed.data, {deadlineAt:remaining});
        return {ok:true, result};
      } catch (error) {
        const reason = error instanceof RequestQuotaError ? 'compute_limited'
          : error instanceof ProviderOperationError ? error.reason : 'budget_unavailable';
        return {ok:false, reason};
      }
    }
  };
}
