type Configuration = { environment?: string; apiUrl?: string; pagesBranch?: string; productionBranch?: string; onPages?: string };
const productionApi = "https://beedle-api.clifton23.workers.dev";
const productionWorkspace = "https://beedle-ai.pages.dev";
const protectedAssistantOrigin = "https://beedle-upload-staging.clifton23.workers.dev";

export function resolveProtectedAssistantPreview(value: string | undefined, environment: string | undefined, apiUrl: string | undefined) {
  if (!value) return false;
  if (value === "enabled" && environment === "preview" && apiUrl === protectedAssistantOrigin) return true;
  throw new Error("The protected Assistant build must use the private preview API");
}

export const protectedAssistantPreview = resolveProtectedAssistantPreview(
  process.env.NEXT_PUBLIC_PROTECTED_ASSISTANT_PREVIEW, process.env.NEXT_PUBLIC_APP_ENV, process.env.NEXT_PUBLIC_API_BASE_URL
);

export function resolvePrivateUploadPortal(environment: string | undefined): string | null {
  if (environment === "production") return "https://beedle-upload-operator.clifton23.workers.dev/ingest/upload";
  if (environment === "preview") return "https://beedle-upload-staging.clifton23.workers.dev/ingest/upload";
  return null;
}

export const privateUploadPortal = resolvePrivateUploadPortal(process.env.NEXT_PUBLIC_APP_ENV);

export function resolvePrivateAssistantPortal(environment:string|undefined) {
  const upload=resolvePrivateUploadPortal(environment);
  return upload ? new URL('/case-assistant',upload).href : null;
}
export const privateAssistantPortal=resolvePrivateAssistantPortal(process.env.NEXT_PUBLIC_APP_ENV);

function protectedAssistantBuild(value:string|undefined) {
  if(!value)return protectedAssistantPreview;
  if(value!=='enabled' || !privateAssistantPortal)throw new Error('Invalid protected Assistant build');
  return true;
}
export const protectedAssistant=protectedAssistantBuild(process.env.NEXT_PUBLIC_PROTECTED_ASSISTANT);
export function resolvePrivateWorkspace(flag?: string, environment?: string, api?: string, corpus?: string, portal?: boolean) {
  if (!flag) return false;
  if (flag === "protected-v1" && environment === "production" && api === productionWorkspace &&
      corpus === "unreviewed-provisional-v1" && !portal) return true;
  if (flag === "enabled" && environment === "preview" && corpus === "unreviewed-provisional-v1" &&
      api === "https://beedle-api-preview.clifton23.workers.dev" && !portal) return true;
  throw new Error("Private workspace requires its exact read-only build and origin");
}
export const privateWorkspace = resolvePrivateWorkspace(
  process.env.NEXT_PUBLIC_PRIVATE_WORKSPACE, process.env.NEXT_PUBLIC_APP_ENV,
  process.env.NEXT_PUBLIC_API_BASE_URL, process.env.NEXT_PUBLIC_CORPUS_POLICY, protectedAssistant
);

export function resolvePrivateOperator(flag?:string, stagingPortal?:boolean) {
  if (!flag) return false;
  if (flag==='enabled' && stagingPortal) return true;
  throw new Error('Private operator history requires the protected staging portal');
}
export const privateOperator = resolvePrivateOperator(process.env.NEXT_PUBLIC_PRIVATE_OPERATOR,protectedAssistantPreview);

// Switch back to the original renderer without removing the identity gate.
export const workspaceAnswers = privateWorkspace && process.env.NEXT_PUBLIC_WORKSPACE_ANSWERS !== "classic";

export function resolveApiBase(config: Configuration): string {
  const { environment, apiUrl } = config;
  if (!["local", "preview", "production"].includes(environment || "")) {
    throw new Error("Set NEXT_PUBLIC_APP_ENV to local, preview or production explicitly");
  }
  if (config.onPages && (!config.productionBranch || !config.pagesBranch ||
      environment !== (config.pagesBranch === config.productionBranch ? "production" : "preview"))) {
    throw new Error("Pages branch and NEXT_PUBLIC_APP_ENV disagree; set BEEDLE_PRODUCTION_BRANCH");
  }
  const url = new URL(apiUrl || (environment === "local" ? "http://127.0.0.1:8787" : "https://missing.invalid"));
  if (url.hostname.endsWith(".")) throw new Error("API URL must use a canonical hostname");
  if (url.username || url.password || url.search || url.hash || url.pathname !== "/") throw new Error("API URL must be an origin without credentials");
  const loopback = ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname);
  if (environment === "local") {
    if (!loopback || !["http:", "https:"].includes(url.protocol)) throw new Error("Local web must use a loopback API");
  } else {
    if (!apiUrl || loopback || url.protocol !== "https:" || url.hostname.endsWith(".invalid")) throw new Error("An explicit HTTPS API origin is required");
    if (environment === "preview" && url.origin === productionApi) throw new Error("Preview cannot use the production API");
    if (environment === "production" && url.origin !== (privateWorkspace ? productionWorkspace : productionApi)) throw new Error("Production API origin does not match the reviewed deployment");
  }
  return url.origin;
}
