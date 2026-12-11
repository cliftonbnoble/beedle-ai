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

/**
 * Rejoins a search term that the text shows in pieces ("m o l d", "P etitioner", "substantia l").
 *
 * At most one piece may be longer than a letter. Two real pieces are two words: the decisions say "may pass
 * through 100%", "stated in Form II" and "where in his unit", and a search for "passthrough", "inform" or
 * "wherein" must not rewrite them.
 */
function repairQuerySpacing(text: string, query: string) {
  let repaired = String(text || "");
  for (const term of queryRepairTerms(query)) {
    const compactTerm = term.replace(/[^A-Za-z0-9]/g, "");
    if (compactTerm.length < 3) continue;
    const loosePattern = new RegExp(
      `(?<![A-Za-z0-9'’&/#-])${compactTerm.split("").map(escapeRegExp).join("\\s*")}(?![A-Za-z0-9'’&/#-])`,
      "gi"
    );
    repaired = repaired.replace(loosePattern, (match) => {
      if (!/\s/.test(match)) return match;
      const parts = match.trim().split(/\s+/).filter(Boolean);
      const longParts = parts.filter((part) => part.length > 1);
      if (longParts.length > 1) return match;
      // "a part", "a gain", "I own": an article or pronoun beside a word is ordinary prose.
      if (parts.length === 2 && /^(?:a|i)$/i.test(parts[0] || "")) return match;
      return preserveTokenCase(match, compactTerm);
    });
  }
  return repaired;
}

const SHORT_LETTER_SPACED_WORDS = new Set(["the", "and", "not", "was", "are", "for"]);

/**
 * Rejoins a word that was extracted one letter at a time ("m o l d", "D E C I S I O N").
 *
 * Only a run of single letters counts. A lone letter beside a word is left alone: in the decisions it is a
 * possessive ("tenant’s base"), an abbreviation ("PG&E bill", "O&M increase"), a designator ("Exhibit B shows",
 * "Proposition H until") or a multiplication sign ("$50.00 x approximately"), never a split word.
 */
function repairSuspiciousIntraWordSpacing(text: string) {
  return String(text || "").replace(/(?<![A-Za-z0-9'’&/#-])[A-Za-z](?:\s+[A-Za-z]){2,}(?![A-Za-z0-9'’&/#-])/g, (match) => {
    const letters = match.split(/\s+/);
    const merged = letters.join("");
    // "h h h h" is extraction residue, not a word.
    if (new Set(merged.toLowerCase()).size < 3) return match;
    const upper = merged === merged.toUpperCase();
    const ordinaryCase = merged === merged.toLowerCase() || merged.slice(1) === merged.slice(1).toLowerCase();
    // Capitals in a short run or in alphabetical order are a list of exhibit or unit letters ("A B C D E"), not a heading.
    const alphabetical = letters.every((letter, index) => index === 0 || letter > (letters[index - 1] ?? ""));
    if (upper ? letters.length < 5 || alphabetical : !ordinaryCase) return match;
    if (letters.length < 4 && !SHORT_LETTER_SPACED_WORDS.has(merged.toLowerCase())) return match;
    return merged;
  });
}

/**
 * Removes the Markdown that converting the PDF left in the text.
 *
 * The conversion escapes every character the decision itself contains ("\*" is an asterisk the decision printed,
 * "\_" a signature line), so an unescaped asterisk is markup: emphasis ("*shall not*", "[*sic*]", "Base** **Rent")
 * or a list bullet ("* Flooring. * Walls."). A table rule ("--- | ---") is markup too.
 */
export function stripMarkdownResidue(text: string) {
  return String(text || "")
    .replace(/(^|\s)-{3,}(?:\s*\|\s*-{3,})+(?=\s|$)/g, "$1")
    .replace(/\\([\\*_#[\]()~>+.!|`-])|(^|\s)\*(?=\s+\S)|\*+/g, (_match, escaped: string | undefined, bulletLead: string | undefined) => {
      if (escaped !== undefined) return escaped;
      if (bulletLead !== undefined) return `${bulletLead}•`;
      return "";
    });
}

export function repairDisplayText(text: string, query?: string) {
  const withNormalizedSpaces = stripMarkdownResidue(String(text || ""))
    .replace(/[\u00AD\u200B-\u200D\u2060\uFEFF]/g, "")
    .replace(/[\u00A0\u1680\u2000-\u200A\u202F\u205F\u3000]/g, " ");
  const queryRepaired = query ? repairQuerySpacing(withNormalizedSpaces, query) : withNormalizedSpaces;
  return repairSuspiciousIntraWordSpacing(queryRepaired);
}
