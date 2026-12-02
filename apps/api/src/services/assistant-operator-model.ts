import { ServiceUnavailableError } from '../lib/http';
import type { AssistantOpenRouterRoute } from './assistant-openrouter';
import { corpusUploadClaimQuery } from '../../scripts/lib/corpus-upload-targets.mjs';

export type AssistantOperatorModelEnv = {
  ASSISTANT_OPENROUTER_KEY?: string;
  ASSISTANT_BUDGET_DB: D1Database;
  ASSISTANT_BUDGET_ID: string;
};

export const assistantOperatorOrigins = {
  production: 'https://beedle-upload-operator.clifton23.workers.dev',
  preview: 'https://beedle-upload-staging.clifton23.workers.dev'
} as const;

// Each primary or fallback attempt counts against these shared limits.
const modelAttempts = {
  production: {perMinute:12, perDay:48},
  preview: {perMinute:6, perDay:24}
} as const;

export async function assistantOperatorModelRoute(
  env: AssistantOperatorModelEnv, target: keyof typeof assistantOperatorOrigins
): Promise<AssistantOpenRouterRoute> {
  const {ASSISTANT_OPENROUTER_KEY: apiKey, ASSISTANT_BUDGET_DB: DB, ASSISTANT_BUDGET_ID: resourceId} = env;
  if (!apiKey?.trim() || !DB || !resourceId) throw new ServiceUnavailableError('Assistant model is unavailable');
  try {
    const claim = await DB.prepare(corpusUploadClaimQuery).first<{partitionIndex:number;resourceId:string}>();
    if (claim?.partitionIndex !== 17 || claim.resourceId !== resourceId) throw new Error('Unexpected budget storage');
  } catch {
    throw new ServiceUnavailableError('Assistant budget storage is unavailable');
  }
  const budgetPolicy = JSON.stringify({
    llm:modelAttempts[target], embedding:{perMinute:1,perDay:1}, vector_write:{perMinute:1,perDay:1}
  });
  return {apiKey, budget: {APP_ENV:target, DB, COMPUTE_BUDGETS_JSON:budgetPolicy}};
}
