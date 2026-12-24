import type { SearchResponse } from "@beedle/shared";

type Evidence = NonNullable<SearchResponse["results"][number]["judicialEvidence"]>;

const descriptions: Record<Evidence, string> = {
  contrary: "Check the outcome. This passage may describe a different result.",
  party: "Check who received relief. The ruling refers to a different party.",
  direction: "Check who acted. The finding differs from the event in your search.",
  proof: "The judge found a failure of proof. Check which claim or defense it concerns.",
  mixed: "The ruling grants some claims and denies others. Check each issue below.",
  reported: "This passage includes a reported account. Check the ruling for the outcome.",
  request: "This passage describes a request. Check whether it was granted.",
  unconfirmed: "The requested outcome is unclear from this passage."
};

export function JudicialEvidence({ kind }: { kind?: Evidence }) {
  return kind ? <p className="search-result-card__evidence">{descriptions[kind]}</p> : null;
}
