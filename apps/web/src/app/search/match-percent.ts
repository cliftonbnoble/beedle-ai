/**
 * How closely a decision matches, as a whole percentage of the best decision in the same search.
 * The best decision is 100%; decisions that tie with it are 100% too. Returns null when there is
 * nothing meaningful to compare (no positive scores), so the row shows no number at all.
 */
export function matchPercent(score: number, bestScore: number): number | null {
  if (!Number.isFinite(score) || !Number.isFinite(bestScore) || bestScore <= 0 || score <= 0) return null;
  return Math.max(1, Math.min(100, Math.round((score / bestScore) * 100)));
}

/** The best decision score among the loaded results (later pages never raise it above the first). */
export function bestDecisionScore(groups: ReadonlyArray<{ top: { score: number } }>): number {
  let best = 0;
  for (const group of groups) {
    if (Number.isFinite(group.top.score) && group.top.score > best) best = group.top.score;
  }
  return best;
}
