import type { SearchResponse } from "@beedle/shared";

export type SearchResultRow = SearchResponse["results"][number];

function normalize(value: string) {
  return String(value || "")
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "_")
    .replace(/^_+|_+$/g, "");
}

export function friendlySectionLabel(value: string) {
  const normalized = normalize(value);
  if (!normalized) return "Matched passage";
  if (/conclusions?_of_law|authority_discussion|analysis_reasoning/.test(normalized)) return "Conclusions of Law";
  if (/findings?_of_fact|fact_findings/.test(normalized)) return "Findings of Fact";
  if (/procedural|history|background/.test(normalized)) return "Procedural History";
  if (/order|disposition|holding/.test(normalized)) return "Order";
  return String(value || "")
    .replace(/[_-]+/g, " ")
    .replace(/\b\w/g, (char) => char.toUpperCase());
}

/** Short enough to sit above a passage as a caption. */
function isCaptionLabel(label: string) {
  return label.length <= 48 && label.split(/\s+/).length <= 7;
}

/**
 * The caption for a passage: the first usable label among the candidates.
 *
 * Some passages carry a whole sentence of the decision as their section label ("1. Petition T220845 as amended
 * is granted in part and denied in part."). A sentence is not a caption, so those are passed over.
 */
export function passageSectionLabel(candidates: Array<string | null | undefined>, fallback = "Matched passage") {
  for (const candidate of candidates) {
    const value = String(candidate || "").trim();
    if (!value) continue;
    const label = friendlySectionLabel(value);
    if (isCaptionLabel(label)) return label;
  }
  return fallback;
}
