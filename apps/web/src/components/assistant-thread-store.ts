import { type AssistantChatRequest, type AssistantChatResponse } from "@beedle/shared";

export type ChatRole = "user" | "assistant";

export type ChatMessage = {
  id: string;
  role: ChatRole;
  content: string;
  citations?: AssistantChatResponse["citations"];
  claims?: AssistantChatResponse["claims"];
  retrievedSources?: AssistantChatResponse["retrievedSources"];
  assessmentVersion?: AssistantChatResponse["assessmentVersion"];
  evidenceStatus?: AssistantChatResponse["evidenceStatus"];
  evidenceCapturedAt?: AssistantChatResponse["evidenceCapturedAt"];
  evidenceCorpusRevision?: AssistantChatResponse["evidenceCorpusRevision"];
  effectiveScope?: AssistantChatResponse["effectiveScope"];
  referenceContext?: AssistantChatResponse["referenceContext"];
  retrievalContext?: AssistantChatResponse["retrievalContext"];
  model?: string;
  fallbackReason?: string | null;
  omittedClaims?: AssistantChatResponse["omittedClaims"];
  pending?: boolean;
  streaming?: boolean;
  scopeLabel?: string;
  query?: string;
  indexCodes?: string[];
};

export type ConversationThread = {
  id: string;
  title: string;
  customTitle?: string;
  extraFilters?: AssistantChatRequest['filters'];
  trustedOnly?: boolean;
  decisionChoices?: Array<{documentId:string;citation:string}>;
  indexCodes: string[];
  judgeNames?: string[];
  selectedDocumentIds?: string[];
  createdAt: number;
  updatedAt: number;
  messages: ChatMessage[];
  interrupted?: boolean;
};

export const assistantStorageKey = "beedle-assistant-threads-v1";

export function failedAssistantRequest(message: ChatMessage | undefined) {
  return message?.role === "assistant" && (
    message.fallbackReason === "request_failed" || message.fallbackReason === "operator_access_required" ||
    (!message.model && message.content.startsWith("I couldn't complete that chat request yet."))
  );
}

export function acceptedChatTurns(messages: ChatMessage[]): ChatMessage[] {
  // Keep failed requests visible locally without using them as research context.
  return messages.filter((message, index) => !failedAssistantRequest(message)
    && !(message.role === "user" && failedAssistantRequest(messages[index + 1])));
}

export function createId(prefix: string) {
  return `${prefix}-${crypto.randomUUID()}`;
}

export function createMessage(role: ChatRole, content: string, extras?: Partial<ChatMessage>): ChatMessage {
  return {
    id: createId(role),
    role,
    content,
    ...extras
  };
}

export function createEmptyThread(indexCodes: string[] = []): ConversationThread {
  return {
    id: createId("thread"),
    title: "New chat",
    indexCodes,
    createdAt: Date.now(),
    updatedAt: Date.now(),
    messages: []
  };
}

export function deriveThreadTitle(messages: ChatMessage[]) {
  const firstUser = messages.find((message) => message.role === "user")?.content?.trim() || "New chat";
  const words = firstUser.split(/\s+/).filter(Boolean);
  if (words.length <= 5) return firstUser.length > 42 ? `${firstUser.slice(0, 39)}...` : firstUser;
  return `${words.slice(0, 5).join(" ")}...`;
}
