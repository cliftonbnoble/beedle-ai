import { assistantChatRequestSchema } from '@beedle/shared';
import { runAssistantChat } from "../services/assistant-chat";
import { json, readJson, RequestQuotaError, RequestValidationError, ServiceUnavailableError, toErrorResponse } from "../lib/http";
import type { Env } from "../lib/types";
import { ProviderOperationError, withinProviderDeadline } from '../lib/provider-operation';
import { readOnlyResearchEnvironment } from '../services/assistant-read-only';
import { corpusPartitions } from '../services/corpus-partitions';
import type { AssistantModelCompletion } from '../services/assistant-openrouter';

export async function handleAssistantChat(request: Request, env: Env): Promise<Response> {
  try {
    const target = env.APP_ENV;
    if (target === 'local') {
      if (corpusPartitions(env)) throw new ServiceUnavailableError('Public Assistant requires a deployed corpus');
      const payload = await readJson(request);
      return json(await runAssistantChat(env, payload, {signal:request.signal}));
    }

    const parsed = assistantChatRequestSchema.safeParse(await readJson(request, {maxBytes:128*1024}));
    if (!parsed.success) throw new RequestValidationError('Check the question and filters and try again.');

    const model = env.ASSISTANT_MODEL;
    const openRouter:AssistantModelCompletion | undefined = model && (async (messages, deadlineAt) => {
      const completion = await withinProviderDeadline({signal:request.signal, deadlineAt}, 18_000,
        () => model.completePublicAssistant(target, messages, deadlineAt));
      if (completion.ok) return completion.result;
      if (completion.reason === 'compute_limited') throw new RequestQuotaError('Assistant model limit reached.', 60);
      if (completion.reason === 'budget_unavailable') throw new ServiceUnavailableError('Assistant model is unavailable');
      throw new ProviderOperationError(completion.reason);
    });
    return json(await runAssistantChat(readOnlyResearchEnvironment(env), parsed.data, {
      signal:request.signal, corpusMode:'trusted_plus_provisional', openRouter
    }));
  } catch (error) {
    return toErrorResponse(error);
  }
}
