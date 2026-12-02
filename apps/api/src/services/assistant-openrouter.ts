import { z } from 'zod';
import type { Env } from '../lib/types';
import { boundedCompletion, ProviderOperationError, type OperationContext } from '../lib/provider-operation';
import { reserveComputeBudget } from './compute-budget';

export const assistantOpenRouterModels = ['openai/gpt-5-mini', 'google/gemini-3.5-flash'] as const;
type Model = typeof assistantOpenRouterModels[number];
export type AssistantModelMessages = readonly [{role:'system';content:string},{role:'user';content:string}];

export type AssistantModelCompletion = (messages:AssistantModelMessages,deadlineAt:number) => Promise<{model:string;content:string}>;

export type AssistantOpenRouterRoute = {
  apiKey: string;
  // This storage holds the compute counters separately from the decision corpus.
  budget: Pick<Env, 'APP_ENV' | 'DB' | 'COMPUTE_BUDGETS_JSON' | 'TELEMETRY'>;
  models?: readonly [Model, Model?];
};

const endpoint = 'https://openrouter.ai/api/v1/chat/completions';
const priceCeilings: Record<Model, {prompt:number;completion:number}> = {
  'google/gemini-3.5-flash': {prompt:1.50, completion:9},
  'openai/gpt-5-mini': {prompt:0.25, completion:2},
};
const promptQuoteSchema = z.object({evidence:z.array(z.object({quotes:z.array(z.object({
  quoteId:z.string().max(40).regex(/^S[1-9]\d*\.[1-9]\d*$/), text:z.string().min(20).max(1200)
}))}))});

const outputSchema = (quoteIds:string[]) => ({
  type:'object', additionalProperties:false, required:['claims'],
  properties:{claims:{type:'array',items:{
    type:'object', additionalProperties:false, required:['text','evidence'],
    properties:{text:{type:'string'},evidence:{type:'array',items:{
      type:'object', additionalProperties:false, required:['quoteId'],
      properties:{quoteId:{type:'string',enum:quoteIds}}
    }}}
  }}}
});
const retryable = (error: unknown) => error instanceof ProviderOperationError && (
  error.reason === 'timeout' || error.reason === 'network_failure' || error.reason === 'provider_rate_limited' ||
  (error.reason === 'provider_rejected' && typeof error.status === 'number' && error.status >= 500)
);

export async function completeAssistantViaOpenRouter(route:AssistantOpenRouterRoute, messages:AssistantModelMessages, context:OperationContext) {
  const [primary, fallback] = route.models ?? assistantOpenRouterModels;
  if (!route.apiKey.trim() || !Object.hasOwn(priceCeilings,primary) ||
      (fallback && (!Object.hasOwn(priceCeilings,fallback) || fallback === primary)))
    throw new ProviderOperationError('unconfigured');
  if (context.signal?.aborted) throw new ProviderOperationError('cancelled');
  if (context.deadlineAt !== undefined && context.deadlineAt<=Date.now()) throw new ProviderOperationError('timeout');
  // The structured prompt was packed by the research service. Only the quote ID fields
  // form the allowlist. User questions and excerpt strings cannot add candidates.
  let quoteIds:string[];
  try {
    quoteIds=promptQuoteSchema.parse(JSON.parse(messages[1].content)).evidence.flatMap(source=>source.quotes.map(quote=>quote.quoteId));
  } catch {
    throw new ProviderOperationError('unconfigured');
  }
  if (!quoteIds.length || new Set(quoteIds).size!==quoteIds.length) throw new ProviderOperationError('unconfigured');
  const schema=outputSchema(quoteIds);
  const complete = async (model:Model, timeoutMs:number) => {
    if (context.signal?.aborted) throw new ProviderOperationError('cancelled');
    if (context.deadlineAt !== undefined && context.deadlineAt<=Date.now()) throw new ProviderOperationError('timeout');
    await reserveComputeBudget(route.budget,'llm');
    const content = await boundedCompletion(endpoint, {
      // Workers supports manual redirect handling. boundedCompletion rejects
      // the 3xx response without following it or forwarding Authorization.
      method:'POST',redirect:'manual',
      headers:{'Content-Type':'application/json',Authorization:'Bearer '+route.apiKey,'X-Title':'Beedle Assistant'},
      body:JSON.stringify({model,messages,max_tokens:1600,reasoning:{effort:'low',exclude:true},
        provider:{data_collection:'deny',zdr:true,require_parameters:true,max_price:priceCeilings[model]},
        response_format:{type:'json_schema',json_schema:{name:'beedle_evidence_claims',strict:true,schema}}})
    },context,timeoutMs);
    return {model,content};
  };
  try {
    return await complete(primary, fallback ? 9500 : 18_000);
  } catch (error) {
    if (!fallback || !retryable(error) || context.signal?.aborted ||
        (context.deadlineAt!==undefined && context.deadlineAt-Date.now()<2000)) throw error;
    context.telemetry?.tag('assistant_fallback','transient_model_route');
    return complete(fallback,7500);
  }
}
