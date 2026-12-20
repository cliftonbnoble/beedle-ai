/**
 * Plain-language reasons for generated claims that the evidence checks left out. The claims themselves are never
 * shown: a claim its quotation does not support is not something to read.
 */
const REASONS: Record<string, string> = {
  unmatched_number_or_provision: "A number, amount, date or section in the claim is not in its quotation.",
  provision_not_in_quotes: "The claim cites a rule or ordinance section its quotation does not contain.",
  possible_contradiction: "The quotation may say the opposite of the claim, for example denied rather than granted.",
  claim_not_related_to_quotes: "The quoted words did not support the claim closely enough.",
  qualifier_not_preserved: "A condition, exception or attribution from the passage was left out.",
  quote_not_in_evidence: "The claim pointed to a quotation that is not among the retrieved passages.",
  unknown_evidence_id: "The claim pointed to a quotation that is not among the retrieved passages.",
  invalid_claim_structure: "The claim was not in a form the checks could read."
};

export function omittedClaimReason(reason: string) {
  return REASONS[reason] ?? "The claim failed an evidence check.";
}

/** Counts by reason text, so two checks that mean the same thing share one line. */
export function omittedClaimLines(omitted: Array<{ reason: string; count: number }>) {
  const lines = new Map<string, number>();
  for (const { reason, count } of omitted) lines.set(omittedClaimReason(reason), (lines.get(omittedClaimReason(reason)) ?? 0) + count);
  return [...lines].map(([text, count]) => ({ text, count }));
}
