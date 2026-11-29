import type { Env } from "../lib/types";
import { safeSourceFilename, sourceContentTypes, type SourceFormat } from "./source-format";
import { sha256Bytes } from "../lib/digests";
import { RequestConflictError } from "../lib/http";

export async function storeSourceFile(env: Env, key: string, bytes: Uint8Array, format: SourceFormat, immutableDigest?: string) {
  const stored = await env.SOURCE_BUCKET.put(key, bytes, {
    httpMetadata: {
      contentType: sourceContentTypes[format],
      contentDisposition: `attachment; filename="${safeSourceFilename(key.split("/").pop() || "source")}"`
    },
    customMetadata: { sourceFormat: format, contentValidation: "1" },
    ...(immutableDigest ? {onlyIf:{etagDoesNotMatch:'*'}} : {}),
  });
  if (immutableDigest && !stored) {
    const existing = await env.SOURCE_BUCKET.get(key);
    if (!existing || existing.size !== bytes.byteLength ||
        await sha256Bytes(new Uint8Array(await existing.arrayBuffer())) !== immutableDigest)
      throw new RequestConflictError('Stored intake source differs from its reservation');
  }
}

export function sourceLink(env: Env, key: string) {
  return `${env.R2_PUBLIC_BASE_URL.replace(/\/$/, "")}/${key}`;
}

export function effectiveSourceLink(env: Env, documentId: string, _persistedLink: string) {
  const base = (env.SOURCE_PROXY_BASE_URL || "http://127.0.0.1:8787").replace(/\/$/, "");
  return `${base}/source/${encodeURIComponent(documentId)}`;
}

export function reviewSourceLink(env: Env, documentId: string) {
  const base = (env.SOURCE_PROXY_BASE_URL || "http://127.0.0.1:8787").replace(/\/$/, "");
  return `${base}/admin/ingestion/${encodeURIComponent(documentId)}/source`;
}
