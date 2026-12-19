import {
  assistantChatRequestSchema,
  assistantChatResponseSchema,
  draftConclusionsRequestSchema,
  draftConclusionsResponseSchema,
  draftExportRequestSchema,
  draftExportResponseSchema,
  browseSearchResponseSchema,
  dashboardSummarySchema,
  taxonomyConfigInspectResponseSchema,
  taxonomyResolveResponseSchema,
  legalReferenceInspectResponseSchema,
  retrievalPreviewResponseSchema,
  searchDebugResponseSchema,
  searchRequestSchema,
  searchResponseSchema,
  type AssistantChatRequest,
  type AssistantChatResponse,
  type DraftConclusionsRequest,
  type DraftConclusionsResponse,
  type DraftExportRequest,
  type DraftExportResponse,
  type BrowseSearchResponse,
  type DashboardSummary,
  type RetrievalPreviewResponse,
  type SearchDebugRequest,
  type SearchDebugResponse,
  type SearchRequest,
  type SearchResponse
} from "@beedle/shared";

export type { DashboardSummary, RetrievalPreviewResponse };

import { abortEither, gatewayBase, withSessionConfirmation, workspaceFetch } from "./workspace-session";
import { privateOperator, privateWorkspace, protectedAssistant, privateAssistantPortal, resolveApiBase } from "./deployment";
export const apiBase = privateWorkspace ? gatewayBase : resolveApiBase({
  environment: process.env.NEXT_PUBLIC_APP_ENV,
  apiUrl: process.env.NEXT_PUBLIC_API_BASE_URL
});

export class ApiError extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

// Pages render err.message directly, so it must be something a user can act on — never a raw status
// line, response body, or zod dump (the technical detail goes to console.error for debugging). 4xx
// bodies carry crafted validation messages from the API (see its toErrorResponse), so those pass
// through; 5xx bodies are generic by design and map to a retry message.
function userSafeApiMessage(status: number, body: string): string {
  let serverError = "";
  try {
    const parsed = JSON.parse(body) as { error?: unknown };
    if (parsed && typeof parsed.error === "string") serverError = parsed.error;
  } catch {
    // non-JSON body (HTML error page etc.) — never show it
  }
  if (status >= 500) return "The service hit a temporary problem. Please try again.";
  return serverError || "The request couldn't be processed. Please check your input and try again.";
}

// Response-shape validation failures (schema drift) are developer errors, not user errors: log the
// operation label and keep response contents out of logs.
function parseResponse<T>(schema: { parse: (value: unknown) => T }, json: unknown, label: string): T {
  try {
    return schema.parse(json);
  } catch {
    console.error(`Unexpected ${label} response shape`);
    throw new Error(`Received an unexpected ${label} response from the service. Please retry.`);
  }
}

async function fetchJson(path: string, init?: RequestInit, base=apiBase) {
  const response = privateWorkspace || privateOperator
    ? await workspaceFetch(path === "/admin/dashboard/summary" ? "/dashboard" : path, init ?? {})
    : await fetch(`${base}${path}`, {
    credentials: "include",
    ...init
  });
  if (response.type === "opaqueredirect" || (init?.redirect === "manual" && response.status === 0)) {
    throw new ApiError(403, "Operator access required");
  }
  if (!response.ok) {
    const body = await response.text();
    console.error(`API request failed (HTTP ${response.status})`);
    throw new ApiError(response.status, userSafeApiMessage(response.status, body));
  }
  return response.json();
}

// Lightweight shape guard for the large, evolving admin-ingestion responses. A full zod
// schema for these payloads would be brittle (and would reject valid responses on any field
// drift); instead we validate the top-level structure the UI relies on so a null/array/error
// shaped or `documents`-less response fails loudly here rather than as an opaque crash deep in
// render. Returns the original value (typed `any`) so consuming components keep their own types.
// eslint-disable-next-line @typescript-eslint/no-explicit-any
function expectObjectResponse(json: unknown, label: string, requireArrayKey?: string): any {
  const isPlainObject = json !== null && typeof json === "object" && !Array.isArray(json);
  const hasRequiredArray =
    !requireArrayKey || (isPlainObject && Array.isArray((json as Record<string, unknown>)[requireArrayKey]));
  if (!isPlainObject || !hasRequiredArray) {
    throw new Error(`Unexpected ${label} response shape`);
  }
  return json;
}

export async function runSearch(input: SearchRequest, options: { signal?: AbortSignal } = {}): Promise<SearchResponse> {
  const payload = searchRequestSchema.parse(input);
  const json = await fetchJson("/search", {
    method: "POST",
    signal: options.signal,
    headers: { "content-type": "application/json" },
    body: JSON.stringify(payload)
  });
  return parseResponse(searchResponseSchema, json, "search");
}

export async function runBrowseSearch(input: SearchRequest, signal: AbortSignal): Promise<BrowseSearchResponse> {
  const payload = searchRequestSchema.parse(input);
  const json = await fetchJson("/search/browse", {
    method: "POST", signal,
    headers: { "content-type": "application/json" },
    body: JSON.stringify(payload)
  });
  return parseResponse(browseSearchResponseSchema, json, "browse search");
}

export async function getDecisionRetrievalPreview(documentId: string, options: { signal?: AbortSignal } = {}): Promise<RetrievalPreviewResponse> {
  const json = await fetchJson(`/decisions/${encodeURIComponent(documentId)}/chunks?includeText=1`, { signal: options.signal });
  const result = parseResponse(retrievalPreviewResponseSchema, json, "retrieval preview");
  if (result.document.documentId !== documentId || result.chunks.some(chunk => chunk.documentId !== documentId))
    throw new Error("Received a different decision from the service. Please retry.");
  return result;
}

export async function getDashboardSummary(): Promise<DashboardSummary> {
  const json = await fetchJson("/admin/dashboard/summary");
  return parseResponse(dashboardSummarySchema, json, "dashboard summary");
}

const ASSISTANT_CHAT_TIMEOUT_MS = 55_000;

export async function runAssistantChat(input: AssistantChatRequest, signal?: AbortSignal): Promise<AssistantChatResponse> {
  const payload = assistantChatRequestSchema.parse(input);
  const base=protectedAssistant && privateAssistantPortal ? new URL(privateAssistantPortal).origin : apiBase;
  const send=async()=>{
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), ASSISTANT_CHAT_TIMEOUT_MS);
    try {
      const requestSignal = signal ? abortEither(signal,controller.signal) : controller.signal;
      const read = () => fetchJson(protectedAssistant ? "/ingest/assistant/chat" : "/api/assistant/chat", {
        method: "POST",
        credentials: protectedAssistant ? "include" : "omit",
        redirect: "manual",
        cache: "no-store",
        signal: requestSignal,
        headers: { "content-type": "application/json", "X-Beedle-Assistant": "1" },
        body: JSON.stringify(payload)
      },base);
      return privateWorkspace || privateOperator
        ? await withSessionConfirmation(read, requestSignal)
        : await read();
    } catch (error) {
      if (error instanceof DOMException && error.name === "AbortError") {
        throw new ApiError(504, "The Assistant request timed out. Please try again.");
      }
      throw error;
    } finally {
      clearTimeout(timer);
    }
  };
  let json:unknown;
  try {
    json=await send();
  } catch(error) {
    // This exact gateway refusal happens before reading the question or
    // reserving model budget. A fresh, independent operator check must pass
    // before a single resubmission, which the gateway authenticates again.
    if(privateOperator || !protectedAssistant || !(error instanceof ApiError) || error.status!==403 ||
       error.message!=="Operator access required")throw error;
    const session=await fetch(base+"/ingest/session",{credentials:"include",cache:"no-store",redirect:"manual"});
    if(session.status!==204)throw error;
    json=await send();
  }
  return parseResponse(assistantChatResponseSchema, json, "assistant chat");
}

export async function runDraftConclusions(input: DraftConclusionsRequest): Promise<DraftConclusionsResponse> {
  const payload = draftConclusionsRequestSchema.parse(input);
  const json = await fetchJson("/api/draft/conclusions", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(payload)
  });
  return parseResponse(draftConclusionsResponseSchema, json, "draft conclusions");
}

export async function runDraftExport(input: DraftExportRequest): Promise<DraftExportResponse> {
  const payload = draftExportRequestSchema.parse(input);
  const json = await fetchJson("/api/draft/export", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(payload)
  });
  return parseResponse(draftExportResponseSchema, json, "draft export");
}

export async function getTaxonomyConfig() {
  const json = await fetchJson("/admin/config/taxonomy");
  return parseResponse(taxonomyConfigInspectResponseSchema, json, "taxonomy config");
}

export async function resolveTaxonomyCaseType(caseType: string) {
  const json = await fetchJson("/admin/config/taxonomy/resolve", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ case_type: caseType })
  });
  return parseResponse(taxonomyResolveResponseSchema, json, "taxonomy resolve");
}

export async function listIngestionDocuments(params?: {
  status?: "all" | "staged" | "searchable" | "approved" | "rejected" | "pending";
  fileType?: "decision_docx" | "law_pdf";
  hasWarnings?: boolean;
  missingRequired?: boolean;
  unresolvedReferencesOnly?: boolean;
  criticalExceptionsOnly?: boolean;
  filteredNoiseOnly?: boolean;
  lowConfidenceTaxonomyOnly?: boolean;
  missingRulesOnly?: boolean;
  missingOrdinanceOnly?: boolean;
  approvalReadyOnly?: boolean;
  reviewerReadyOnly?: boolean;
  unresolvedTriageBucket?: string;
  recurringCitationFamily?: string;
  blocked37xOnly?: boolean;
  blocked37xFamily?: string;
  blocked37xBatchKey?: string;
  safeToBatchReviewOnly?: boolean;
  estimatedReviewerEffort?: "low" | "medium" | "high";
  reviewerRiskLevel?: "low" | "medium" | "high";
  blocker?: string;
  runtimeManualCandidatesOnly?: boolean;
  realOnly?: boolean;
  taxonomyCaseTypeId?: string;
  query?: string;
  sort?:
    | "createdAtDesc"
    | "createdAtAsc"
    | "confidenceDesc"
    | "confidenceAsc"
    | "titleAsc"
    | "titleDesc"
    | "warningCountDesc"
    | "unresolvedReferenceDesc"
    | "criticalExceptionDesc"
    | "approvalReadinessDesc"
    | "reviewerReadinessDesc"
    | "reviewerEffortAsc"
    | "batchabilityDesc"
    | "unresolvedLeverageDesc"
    | "blocked37xBatchKeyAsc";
  limit?: number;
  cursor?: string;
  triageGroupKey?: string;
}) {
  const search = new URLSearchParams();
  if (params?.status) search.set("status", params.status);
  if (params?.fileType) search.set("fileType", params.fileType);
  if (params?.hasWarnings) search.set("hasWarnings", "1");
  if (params?.missingRequired) search.set("missingRequired", "1");
  if (params?.unresolvedReferencesOnly) search.set("unresolvedReferencesOnly", "1");
  if (params?.criticalExceptionsOnly) search.set("criticalExceptionsOnly", "1");
  if (params?.filteredNoiseOnly) search.set("filteredNoiseOnly", "1");
  if (params?.lowConfidenceTaxonomyOnly) search.set("lowConfidenceTaxonomyOnly", "1");
  if (params?.missingRulesOnly) search.set("missingRulesOnly", "1");
  if (params?.missingOrdinanceOnly) search.set("missingOrdinanceOnly", "1");
  if (params?.approvalReadyOnly) search.set("approvalReadyOnly", "1");
  if (params?.reviewerReadyOnly) search.set("reviewerReadyOnly", "1");
  if (params?.unresolvedTriageBucket) search.set("unresolvedTriageBucket", params.unresolvedTriageBucket);
  if (params?.recurringCitationFamily) search.set("recurringCitationFamily", params.recurringCitationFamily);
  if (params?.blocked37xOnly) search.set("blocked37xOnly", "1");
  if (params?.blocked37xFamily) search.set("blocked37xFamily", params.blocked37xFamily);
  if (params?.blocked37xBatchKey) search.set("blocked37xBatchKey", params.blocked37xBatchKey);
  if (params?.safeToBatchReviewOnly) search.set("safeToBatchReviewOnly", "1");
  if (params?.estimatedReviewerEffort) search.set("estimatedReviewerEffort", params.estimatedReviewerEffort);
  if (params?.reviewerRiskLevel) search.set("reviewerRiskLevel", params.reviewerRiskLevel);
  if (params?.blocker) search.set("blocker", params.blocker);
  if (params?.runtimeManualCandidatesOnly) search.set("runtimeManualCandidatesOnly", "1");
  if (params?.realOnly) search.set("realOnly", "1");
  if (params?.taxonomyCaseTypeId) search.set("taxonomyCaseTypeId", params.taxonomyCaseTypeId);
  if (params?.query) search.set("query", params.query);
  if (params?.sort) search.set("sort", params.sort);
  if (typeof params?.limit === "number") search.set("limit", String(params.limit));
  if(params?.cursor)search.set("cursor",params.cursor);
  if(params?.triageGroupKey)search.set("triageGroupKey",params.triageGroupKey);
  const query = search.toString();
  const json = await fetchJson(`/admin/ingestion/documents${query ? `?${query}` : ""}`);
  return expectObjectResponse(json, "ingestion documents list", "documents");
}

export async function getIngestionDocument(documentId: string) {
  const json = await fetchJson(`/admin/ingestion/documents/${documentId}`);
  return expectObjectResponse(json, "ingestion document");
}

export async function updateIngestionMetadata(documentId: string, payload: Record<string, unknown>) {
  return fetchJson(`/admin/ingestion/documents/${documentId}/metadata`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(payload)
  });
}

export async function approveIngestionDocument(documentId: string, expectedRevision: number) {
  return fetchJson(`/admin/ingestion/documents/${documentId}/approve`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ expectedRevision })
  });
}

export async function rejectIngestionDocument(documentId: string, reason: string, expectedRevision: number, mutationId: string) {
  return fetchJson(`/admin/ingestion/documents/${documentId}/reject`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ reason, expectedRevision, mutationId })
  });
}

export async function runRetrievalDebug(input: SearchDebugRequest): Promise<SearchDebugResponse> {
  const json = await fetchJson("/admin/retrieval/debug", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(input)
  });
  return parseResponse(searchDebugResponseSchema, json, "search debug");
}

export async function inspectNormalizedReferences() {
  const json = await fetchJson("/admin/references");
  return parseResponse(legalReferenceInspectResponseSchema, json, "reference inspect");
}

function buildReviewerExportSearch(params?: {
  realOnly?: boolean;
  unresolvedTriageBucket?: string;
  blocked37xFamily?: string;
  estimatedReviewerEffort?: "low" | "medium" | "high";
  reviewerRiskLevel?: "low" | "medium" | "high";
  safeToBatchReviewOnly?: boolean;
  blocked37xBatchKey?: string;
  blocked37xOnly?: boolean;
  limit?: number;
  format?: "json" | "csv" | "markdown";
}) {
  const search = new URLSearchParams();
  if (typeof params?.realOnly === "boolean") search.set("realOnly", params.realOnly ? "1" : "0");
  if (params?.unresolvedTriageBucket) search.set("unresolvedTriageBucket", params.unresolvedTriageBucket);
  if (params?.blocked37xFamily) search.set("blocked37xFamily", params.blocked37xFamily);
  if (params?.estimatedReviewerEffort) search.set("estimatedReviewerEffort", params.estimatedReviewerEffort);
  if (params?.reviewerRiskLevel) search.set("reviewerRiskLevel", params.reviewerRiskLevel);
  if (params?.safeToBatchReviewOnly) search.set("safeToBatchReviewOnly", "1");
  if (params?.blocked37xBatchKey) search.set("blocked37xBatchKey", params.blocked37xBatchKey);
  if (params?.blocked37xOnly) search.set("blocked37xOnly", "1");
  if (typeof params?.limit === "number") search.set("limit", String(params.limit));
  if (params?.format) search.set("format", params.format);
  return search.toString();
}

export function reviewerExportUrl(params?: {
  realOnly?: boolean;
  unresolvedTriageBucket?: string;
  blocked37xFamily?: string;
  estimatedReviewerEffort?: "low" | "medium" | "high";
  reviewerRiskLevel?: "low" | "medium" | "high";
  safeToBatchReviewOnly?: boolean;
  blocked37xBatchKey?: string;
  blocked37xOnly?: boolean;
  limit?: number;
  format?: "json" | "csv" | "markdown";
}) {
  const query = buildReviewerExportSearch(params);
  return `${apiBase}/admin/ingestion/reviewer-export${query ? `?${query}` : ""}`;
}

export function reviewerAdjudicationTemplateUrl(params?: {
  realOnly?: boolean;
  unresolvedTriageBucket?: string;
  blocked37xFamily?: string;
  estimatedReviewerEffort?: "low" | "medium" | "high";
  reviewerRiskLevel?: "low" | "medium" | "high";
  safeToBatchReviewOnly?: boolean;
  blocked37xBatchKey?: string;
  blocked37xOnly?: boolean;
  limit?: number;
  format?: "json" | "csv";
}) {
  const query = buildReviewerExportSearch(params);
  return `${apiBase}/admin/ingestion/reviewer-adjudication-template${query ? `?${query}` : ""}`;
}

export async function advanceReviewerQueueIndex() {
  return fetchJson('/admin/reviewer-index/step',{method:'POST',headers:{'content-type':'application/json'},body:'{}'});
}
export async function getReviewerPeers(groupKey:string,documentId:string,cursor?:string) {
  const params=new URLSearchParams({groupKey,documentId});if(cursor)params.set('cursor',cursor);
  return fetchJson(`/admin/ingestion/reviewer-peers?${params}`);
}
