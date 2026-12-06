function escapeRegExp(value: string) {
  return value.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function preserveTokenCase(source: string, replacement: string) {
  const compactSource = source.replace(/\s+/g, "");
  if (!compactSource) return replacement;
  if (compactSource === compactSource.toUpperCase()) return replacement.toUpperCase();
  if (
    compactSource[0] === compactSource[0]?.toUpperCase() &&
    compactSource.slice(1) === compactSource.slice(1).toLowerCase()
  ) {
    return `${replacement[0]?.toUpperCase() || ""}${replacement.slice(1).toLowerCase()}`;
  }
  return replacement.toLowerCase();
}

function queryRepairTerms(query: string) {
  return Array.from(
    new Set(
      String(query || "")
        .split(/[\s,.;:()/"'-]+/)
        .map((term) => term.trim())
        .filter((term) => term.length >= 3)
    )
  ).sort((a, b) => b.length - a.length);
}

const COMMON_SHORT_WORDS = new Set([
  "a", "an", "as", "at", "be", "by", "do", "go", "he", "if", "in", "is", "it",
  "me", "my", "no", "of", "on", "or", "so", "to", "up", "us", "we",
  "all", "and", "any", "are", "but", "can", "day", "did", "for", "get", "got",
  "had", "has", "her", "him", "his", "how", "its", "law", "may", "new", "not",
  "now", "off", "old", "one", "our", "out", "own", "pay", "per", "put", "run",
  "saw", "say", "see", "set", "she", "ten", "the", "too", "two", "use", "was",
  "way", "who", "why", "yet", "you",
  "also", "back", "been", "both", "case", "date", "does", "done", "door", "down",
  "each", "even", "fact", "file", "find", "from", "full", "gave", "give", "good",
  "have", "heat", "held", "here", "high", "home", "into", "just", "keep", "last",
  "late", "leak", "left", "less", "line", "live", "lock", "long", "made", "mail",
  "make", "many", "mold", "more", "most", "move", "much", "must", "name", "near",
  "need", "next", "none", "note", "only", "open", "over", "paid", "part", "past",
  "pipe", "plan", "rent", "roof", "room", "rule", "said", "same", "seen", "sent",
  "show", "side", "sign", "site", "some", "soon", "stay", "such", "take", "term",
  "test", "than", "that", "them", "then", "they", "this", "time", "told", "took",
  "true", "unit", "upon", "used", "very", "wall", "want", "week", "well", "went",
  "were", "what", "when", "will", "with", "work", "year", "your"
]);

function repairQuerySpacing(text: string, query: string) {
  let repaired = String(text || "");
  for (const term of queryRepairTerms(query)) {
    const compactTerm = term.replace(/[^A-Za-z0-9]/g, "");
    if (compactTerm.length < 3) continue;
    const loosePattern = new RegExp(
      `(?<![A-Za-z0-9])${compactTerm.split("").map(escapeRegExp).join("\\s*")}(?![A-Za-z0-9])`,
      "gi"
    );
    repaired = repaired.replace(loosePattern, (match) => {
      if (!/\s/.test(match)) return match;
      const parts = match.trim().split(/\s+/).filter(Boolean);
      if (parts.length < 2) return match;
      // Never merge adjacent valid standalone words like "he at" -> "heat" or "a part" -> "apart".
      if (parts.every((part) => part.length >= 2 && COMMON_SHORT_WORDS.has(part.toLowerCase()))) {
        return match;
      }
      if (parts.length === 2 && /^(?:a|i)$/i.test(parts[0] || "") && COMMON_SHORT_WORDS.has((parts[1] || "").toLowerCase())) {
        return match;
      }
      return preserveTokenCase(match, compactTerm);
    });
  }
  return repaired;
}

function repairSuspiciousIntraWordSpacing(text: string) {
  let repaired = String(text || "").replace(/\b(?:[A-Za-z]\s+){1,4}[A-Za-z]{2,}\b/g, (match) => {
    const parts = match.trim().split(/\s+/).filter(Boolean);
    if (parts.length < 2) return match;
    const merged = parts.join("");
    if (merged.length < 4) return match;
    if (!/^[A-Za-z]+$/.test(merged)) return match;
    if (!/^[A-Z]?[a-z]+$/.test(merged)) return match;

    const first = parts[0] || "";
    const tail = parts[parts.length - 1] || "";
    const singleLetterPrefixCount = parts.slice(0, -1).length;
    const ambiguousStandalone = /^(?:A|a|I)$/.test(first);
    if (ambiguousStandalone && singleLetterPrefixCount < 2) return match;
    // Never merge an exhibit/section letter or article into an ordinary English word (e.g., "B was", "a leak").
    if (singleLetterPrefixCount === 1 && COMMON_SHORT_WORDS.has(tail.toLowerCase())) return match;

    return preserveTokenCase(match, merged);
  });

  repaired = repaired.replace(/\b[A-Za-z](?:\s+[A-Za-z]{1,4}){1,3}\b/g, (match) => {
    const parts = match.trim().split(/\s+/).filter(Boolean);
    if (parts.length < 2) return match;
    if ((parts[0] || "").length !== 1) return match;
    if (parts.some((part) => !/^[A-Za-z]{1,4}$/.test(part))) return match;

    // Require genuine OCR single-letter fragmentation (at least 2 single-char fragments,
    // and never glue ordinary multi-character English words like "a new roof" or "I did not go").
    const singleCharParts = parts.filter((part) => part.length === 1).length;
    if (singleCharParts < 2) return match;
    if (parts.some((part) => part.length >= 2 && COMMON_SHORT_WORDS.has(part.toLowerCase()))) return match;

    const merged = parts.join("");
    if (!/^[A-Za-z]+$/.test(merged)) return match;

    const lowerMerged = merged.toLowerCase();
    const allowShortWord =
      merged.length >= 4 ||
      new Set(["the", "and", "not", "was", "are", "for"]).has(lowerMerged);
    if (!allowShortWord) return match;

    const first = parts[0] || "";
    const ambiguousStandalone = /^(?:A|a|I)$/.test(first);
    if (ambiguousStandalone && ((parts[1] || "").length !== 1 || parts.length < 3)) return match;

    return preserveTokenCase(match, merged);
  });

  return repaired;
}

export function repairDisplayText(text: string, query?: string) {
  const withNormalizedSpaces = String(text || "")
    .replace(/[\u00AD\u200B-\u200D\u2060\uFEFF]/g, "")
    .replace(/[\u00A0\u1680\u2000-\u200A\u202F\u205F\u3000]/g, " ");
  const queryRepaired = query ? repairQuerySpacing(withNormalizedSpaces, query) : withNormalizedSpaces;
  return repairSuspiciousIntraWordSpacing(queryRepaired);
}
