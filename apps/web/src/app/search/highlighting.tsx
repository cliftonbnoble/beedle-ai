import type { CSSProperties, ReactNode } from "react";
import {
  conceptVariantsForToken,
  searchIrregularTokenVariants,
  SHORT_SEARCH_DOMAIN_TOKENS,
  SHORT_SEARCH_FILLER_TOKENS
} from "@beedle/shared";
import { repairDisplayText } from "./text-cleanup";

function escapeRegExp(value: string) {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

const HIGHLIGHT_STOPWORDS = new Set([
  "a", "about", "am", "an", "and", "are", "as", "at", "be", "been", "being",
  "but", "by", "can", "could", "did", "do", "does", "done", "for", "from",
  "had", "has", "have", "having", "her", "him", "his", "how", "if", "in",
  "into", "is", "it", "its", "may", "might", "must", "my", "no", "not", "of",
  "on", "or", "our", "shall", "she", "should", "such", "that", "the", "their",
  "then", "there", "these", "they", "this", "to", "was", "were", "what",
  "when", "where", "which", "who", "whom", "whose", "why", "will", "with",
  "without", "would", "your"
]);

function tokenizeHighlightQuery(query: string) {
  return String(query || "")
    .split(/[\s,.;:()/"'-]+/)
    .map((term) => term.trim())
    .filter(Boolean);
}

function tokenSurfaceVariants(token: string) {
  const normalized = token.toLowerCase();
  const variants = new Set([normalized, ...(searchIrregularTokenVariants[normalized] || [])]);
  if (normalized.endsWith("ies") && normalized.length > 4) variants.add(`${normalized.slice(0, -3)}y`);
  if (/[^aeiou]y$/.test(normalized) && normalized.length > 3) variants.add(`${normalized.slice(0, -1)}ies`);
  if (normalized.endsWith("es") && normalized.length > 4) variants.add(normalized.slice(0, -2));
  if (normalized.endsWith("s") && normalized.length > 3) variants.add(normalized.slice(0, -1));
  const skipNaivePlural =
    normalized.endsWith("s") ||
    /[^aeiou]y$/.test(normalized) ||
    /(?:ed|ing|ly|ous|ful|less)$/.test(normalized);
  if (!skipNaivePlural) variants.add(`${normalized}s`);
  return Array.from(variants).filter(Boolean);
}

function highlightConceptVariantsForToken(token: string) {
  const normalized = token.toLowerCase();
  const variants = new Set<string>(tokenSurfaceVariants(normalized));
  for (const value of conceptVariantsForToken(normalized, "highlight")) {
    const item = value.toLowerCase().replace(/\s+/g, " ").trim();
    if (item) variants.add(item);
  }

  return Array.from(variants).filter(Boolean);
}

const SHORT_HIGHLIGHT_DOMAIN_TOKENS = new Set<string>(SHORT_SEARCH_DOMAIN_TOKENS);
const SHORT_HIGHLIGHT_FILLER_TOKENS = new Set<string>(SHORT_SEARCH_FILLER_TOKENS);

function meaningfulHighlightTerms(query: string) {
  const rawTerms = tokenizeHighlightQuery(query).filter(
    (term) =>
      term.length >= 3 &&
      !HIGHLIGHT_STOPWORDS.has(term.toLowerCase()) &&
      !SHORT_HIGHLIGHT_FILLER_TOKENS.has(term.toLowerCase())
  );
  const hasLongTerm = rawTerms.some((term) => (term.length >= 4 || SHORT_HIGHLIGHT_DOMAIN_TOKENS.has(term.toLowerCase())) && !/^\d+$/.test(term));
  return Array.from(
    new Set(
      rawTerms.filter(
        (term) =>
          term.length >= 4 || SHORT_HIGHLIGHT_DOMAIN_TOKENS.has(term.toLowerCase()) || !hasLongTerm || /\d/.test(term)
      )
    )
  );
}

function boundedPhrasePattern(terms: string[]) {
  return `(?<![A-Za-z0-9])${terms.map((term) => escapeRegExp(term)).join(`[\\s,.;:()/"'-]+`)}(?![A-Za-z0-9])`;
}

function conceptPhrasePatterns(groups: string[][]) {
  const patterns: string[] = [];
  for (let index = 0; index < groups.length - 1; index += 1) {
    const left = groups[index]?.slice(0, 8) || [];
    const right = groups[index + 1]?.slice(0, 8) || [];
    if (!left.length || !right.length) continue;
    const leftPattern = `(?:${left.map(escapeRegExp).join("|")})`;
    const rightPattern = `(?:${right.map(escapeRegExp).join("|")})`;
    patterns.push(`(?<![A-Za-z0-9])${leftPattern}[\\s,.;:()/"'-]+${rightPattern}(?![A-Za-z0-9])`);
    patterns.push(`(?<![A-Za-z0-9])${rightPattern}[\\s,.;:()/"'-]+${leftPattern}(?![A-Za-z0-9])`);
  }
  return patterns;
}

function buildHighlightPattern(query: string) {
  const rawTerms = tokenizeHighlightQuery(query);
  const meaningfulTerms = meaningfulHighlightTerms(query);
  const conceptGroups = meaningfulTerms.map(highlightConceptVariantsForToken).filter((group) => group.length > 0);
  const conceptTerms = Array.from(new Set(conceptGroups.flat()))
    .filter((term) => term.length >= 3 && !HIGHLIGHT_STOPWORDS.has(term))
    .sort((a, b) => b.length - a.length);
  const patterns: string[] = [];

  if (rawTerms.length >= 2) patterns.push(boundedPhrasePattern(rawTerms));
  patterns.push(...conceptPhrasePatterns(conceptGroups));
  for (const term of conceptTerms) {
    patterns.push(`(?<![A-Za-z0-9])${escapeRegExp(term)}(?![A-Za-z0-9])`);
  }

  return patterns.length > 0 ? new RegExp(patterns.join("|"), "gi") : null;
}

/**
 * The text as it is displayed, and where its first mark sits (null when nothing would be marked).
 * The offsets count in the returned text, so a caller that cuts the text must cut that one.
 */
export function locateFirstHighlight(
  text: string,
  query: string
): { text: string; firstMatch: { start: number; end: number } | null } {
  const cleanedText = repairDisplayText(text, query);
  const pattern = buildHighlightPattern(query);
  if (cleanedText && pattern) {
    for (const match of cleanedText.matchAll(pattern)) {
      if (match.index !== undefined && match[0]) {
        return { text: cleanedText, firstMatch: { start: match.index, end: match.index + match[0].length } };
      }
    }
  }
  return { text: cleanedText, firstMatch: null };
}

export function renderHighlightedSearchText(text: string, query: string, options: { markStyle?: CSSProperties } = {}): ReactNode {
  const cleanedText = repairDisplayText(text, query);
  const pattern = buildHighlightPattern(query);
  if (!cleanedText || !pattern) return cleanedText;

  const parts: ReactNode[] = [];
  let lastIndex = 0;
  for (const match of cleanedText.matchAll(pattern)) {
    const index = match.index ?? -1;
    const matchedText = match[0] || "";
    if (index < 0 || !matchedText) continue;
    if (index > lastIndex) parts.push(<span key={`text-${lastIndex}`}>{cleanedText.slice(lastIndex, index)}</span>);
    parts.push(
      <mark key={`mark-${index}`} style={options.markStyle}>
        {matchedText}
      </mark>
    );
    lastIndex = index + matchedText.length;
  }
  if (lastIndex < cleanedText.length) parts.push(<span key={`text-${lastIndex}`}>{cleanedText.slice(lastIndex)}</span>);
  return parts.length > 0 ? parts : cleanedText;
}
