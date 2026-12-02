import type { AssistantChatResponse } from "@beedle/shared";
import type { AssistantDecision } from "./assistant-evidence";
import type { ChunkRow } from "./search-types";

const maxChunkCharacters = 32_000;
const maxChunkParagraphs = 64;
const compact = (text: string) => text.replace(/\s+/gu, " ").trim();
const paragraphId = /^([A-Za-z0-9][A-Za-z0-9_-]{0,200})-p(0|[1-9]\d{0,8})$/u;

export type AssistantQuoteSource = Pick<ChunkRow, "paragraphAnchor" | "paragraphAnchorEnd" | "chunkText">;

export function quoteSourceParagraph(source: AssistantQuoteSource, quote: string): string | undefined {
  if (!source.paragraphAnchorEnd || source.chunkText.length > maxChunkCharacters) return;
  const start = paragraphId.exec(source.paragraphAnchor);
  const end = paragraphId.exec(source.paragraphAnchorEnd);
  if (!start || !end || start[1] !== end[1]) return;

  const startIndex = Number(start[2]);
  const count = Number(end[2]) - startIndex + 1;
  if (count < 2 || count > maxChunkParagraphs) return;
  // The decision reader uses these same double-newline boundaries when the
  // declared anchor range has one canonical ID per paragraph.
  const paragraphs = source.chunkText.split(/\n{2,}/u).map(compact).filter(Boolean);
  if (paragraphs.length !== count) return;
  const text = paragraphs.join(" ");
  const normalizedQuote = compact(quote);
  if (!normalizedQuote) return;
  const position = text.indexOf(normalizedQuote);
  if (position < 0 || text.indexOf(normalizedQuote, position + 1) >= 0) return;

  let offset = 0;
  for (const [index, paragraph] of paragraphs.entries()) {
    if (position < offset + paragraph.length) return `${start[1]}-p${startIndex + index}`;
    offset += paragraph.length + 1;
  }
}

export function anchorAssistantQuotes(claims: AssistantChatResponse["claims"], decisions: AssistantDecision[]): AssistantChatResponse["claims"] {
  const sources = new Map<string, AssistantQuoteSource>();
  for (const decision of decisions) {
    for (const passage of [decision.primaryAuthorityPassage, decision.supportingFactPassage, decision.matchedPassage,
      ...(decision.additionalPassages ?? [])]) {
      if (passage?.quoteSource) sources.set(JSON.stringify([decision.documentId, passage.chunkId]), passage.quoteSource);
    }
  }

  return claims.map(claim => ({
    ...claim,
    evidence: claim.evidence.map(span => {
      const source = sources.get(JSON.stringify([span.documentId, span.chunkId]));
      if (!source || span.paragraphAnchor !== source.paragraphAnchor) return span;
      const exactAnchor = quoteSourceParagraph(source, span.quote);
      return exactAnchor && exactAnchor !== span.paragraphAnchor ? { ...span, paragraphAnchor: exactAnchor } : span;
    })
  }));
}
