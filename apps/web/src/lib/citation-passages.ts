type CitedPassage = { chunkId: string; paragraphAnchor?: string; sectionLabel?: string; snippet?: string };

export type CitedPassages = {
  additionalPassages?: CitedPassage[];
  primaryAuthorityPassage?: CitedPassage;
  supportingFactPassage?: CitedPassage;
};

/**
 * The passages to show under a cited decision, in display order, each excerpt once.
 *
 * One passage can arrive in two roles (lead and supporting, or lead and additional), and chats saved in the browser
 * keep whatever the service returned at the time. An excerpt that another shown passage already contains is left out.
 */
export function distinctCitedPassages(citation: CitedPassages) {
  const candidates = [
    ...(citation.additionalPassages ?? []).map((passage) => ({ passage, fallbackLabel: "Excerpt" })),
    { passage: citation.primaryAuthorityPassage, fallbackLabel: "Conclusions" },
    { passage: citation.supportingFactPassage, fallbackLabel: "Findings" }
  ].flatMap(({ passage, fallbackLabel }) => {
    const text = (passage?.snippet || "").replace(/\s+/g, " ").trim();
    return passage && text ? [{ passage, text, label: passage.sectionLabel || fallbackLabel }] : [];
  });
  return candidates
    .filter(({ text }, index) => !candidates.some((other, at) =>
      at !== index && other.text.includes(text) && (other.text.length > text.length || at < index)))
    .map(({ passage, label }, index) => ({
      key: `${passage.chunkId}:${passage.paragraphAnchor ?? ""}:${index}`,
      label,
      snippet: passage.snippet ?? ""
    }));
}
