// Wrangler provides configured bindings. Optional provider capabilities also
// appear in legacy and local adapters, while the phased release omits them.
export interface Env extends Omit<WorkerBindings, "APP_ENV" | "AI" | "VECTOR_INDEX" | "VECTOR_JOBS_QUEUE" | "ASSISTANT_MODEL"> {
  APP_ENV: "local" | "preview" | "production";
  AI?: Ai;
  VECTOR_INDEX?: VectorizeIndex;
  VECTOR_JOBS_QUEUE?: Queue<import("../services/vector-jobs").VectorJobMessage>;
  TELEMETRY?: import("./telemetry").RequestTelemetry;
  SEARCH_CAPABILITIES?: Readonly<{schemaVersion:number;fts:boolean;vocabulary:boolean}>;
  SEARCH_WORK_BUDGET?: import("../services/search-work-budget").SearchWorkBudget;
  // Derived only from the reverified member token in the private entry point.
  WORKSPACE_ACTOR?: string;
  WORKSPACE_SCOPE?: string;
  RELEASE_REVISION?: string;
  RELEASE_MAINTENANCE_ONLY?: string;
  RELEASE_CONFIG_SHA256?: string;
  CORPUS_PARTITIONS_JSON?: string;
  CORPUS_COLLECTION_INVENTORY?: string;
  CORPUS_COORDINATOR_DB?: D1Database;
  CORPUS_UPLOAD_TARGETS_JSON?: string;
  CORPUS_UPLOAD_SOURCE_BUCKET?: R2Bucket;
  CORPUS_DRAFT_APPROVALS?: string;
  CORPUS_PUBLICATION_CANDIDATE_DB?: D1Database;
  CORPUS_PUBLICATION_CANDIDATE_ID?: string;
  CORPUS_LOCAL_PARTITION?: number;
  CORPUS_EXACT_INDEX_COVERAGE?: boolean;
  LLM_API_KEY?: string;
  ASSISTANT_MODEL?: import('../assistant-operator-worker').AssistantModelBinding;
}

export interface AuthoredSection {
  canonicalKey: string;
  heading: string;
  order: number;
  paragraphs: Array<{
    anchor: string;
    order: number;
    text: string;
  }>;
}

export interface ParsedDocument {
  citations: import("../services/legal-citations").ParsedCitation[];
  extraction: import("../services/text-extraction").ExtractionDiagnostics;
  sections: AuthoredSection[];
  qcFlags: {
    hasIndexCodes: boolean;
    hasRulesSection: boolean;
    hasOrdinanceSection: boolean;
  };
  plainText: string;
  extractedMetadata: {
    indexCodes: string[];
    rulesSections: string[];
    ordinanceSections: string[];
    caseNumber: string | null;
    decisionDate: string | null;
    unverifiedDecisionDate?:string;
    author: string | null;
    outcomeLabel: "grant" | "deny" | "partial" | "unclear";
    extractionConfidence: number;
  };
  warnings: string[];
}

// SQL maintenance deliberately has no provider, source-bucket or public-route capability.
export type DatabaseEnv = Pick<Env, "DB">;
