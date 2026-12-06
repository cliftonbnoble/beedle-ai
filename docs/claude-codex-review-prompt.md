# Adversarial Code Review Prompt for Claude & Codex (`main..new-style`)

Copy and paste the prompt below directly into **Claude** and/or **Codex** in the `/Users/cliftonnoble/Code/beedle-ai` workspace on branch `new-style`.

---

## Prompt

```text
You are conducting an adversarial senior staff-engineer code review of branch `new-style` against `main` in the Beedle AI repository (`/Users/cliftonnoble/Code/beedle-ai`).

### Context & Hard Constraints
Beedle AI searches and analyzes 14,000+ San Francisco Rent Board court decisions stored across 32 D1 partitions (`apps/api`, Cloudflare Workers) with a Next.js 15 frontend (`apps/web`) and shared contracts (`packages/shared`, `packages/prompts`).

Every change on `new-style` had to obey these strict operational invariants:
1. **Zero downtime & zero schema migrations**: No D1 DDL migrations, no FTS5 table rebuilds, and no offline re-ingestion/re-embedding of the 14,000+ corpus.
2. **Preserve security & grounding boundaries**: Cloudflare Access operator gates, strict citation/quote grounding in the Assistant, D1's ~100 bound-parameter limit, Worker CPU/work-budget caps, and no external webfont downloads (`system-ui` only).
3. **Preserve pre-existing local user files**: `.gitignore` and `docs/engineering-handoff/` were pre-existing local items and must remain untouched.

### Summary of Commits on `new-style` (`git log main..HEAD --oneline`)
1. `5ce223b` — Visual polish across Uploads, Search, Assistant, and Decision Reader (warm-parchment + navy/indigo + gold palette; `.section-card` padding fix; cleaner cards/layout without altering API contracts).
2. `a7e38d4` — **C1**: Partitioned discovery & browse stopword stripping + BM25 co-occurrence ranking (`search-partitions.ts`, `search-browse.ts`).
3. `1943df9` — **C2**: Whole-word judge alias boundaries in `judges.ts` to prevent substring hijacking (e.g., `"name"` -> `"Harrison Nam"`, `"limits"` -> `"Deborah K. Lim"`).
4. `a7d27df` — **H4**: Anchored 50+ ungrouped/malformed alternation word-boundary regexes (`\b(?:a|b|c)\b`) across `search-query-analysis.ts`, `search-query-classification.ts`, `search-evidence-policy.ts`, `search-query-plan.ts`, `search-fts.ts`, `search-pipeline.ts`.
5. `32fa13b` — **C4/C3/H1/M1/M3/M8**: Stopped single-topic query expansion hijacking on multi-concept queries (`"mold in window for an eviction"`), fixed FTS-row count vector-skip bug (`phraseFtsRowCount`), removed dead `lexicalScore` branch, tightened `lexicalScore` term-count normalization, and cleaned recall paths.
6. `14d8359` — **C5/L1/M9**: Attached `documentScore` through `orderDecisionFirst` / `diversify` / `applyLowSignalStructuralGuard` to emitted `score`, removed client-side page re-sorting in `apps/web/src/app/search/page.tsx`, cached pre-scored chunk diagnostics to eliminate duplicate scoring in `buildDecisionScopedCandidates`, and tie-broke equal scores by `decisionDate DESC` before `documentId`.
7. `67e4262` — **H2/H3/H10/L2/L3**: Retained 3-letter domain terms (`rat`, `dog`, `bed`, `bug`, `hot`, `dbi`, `nov`, `omi`, `awe`, `hud`, `adu`, `sro`) in `meaningfulLexicalTokens` & highlighter; guarded trigram `indexedLexicalSearch` for valid 2-char queries (`UD`, `AC`); added zero-downtime legal/domain morphology in `packages/shared/src/search-concepts.ts` & eliminated nonsense plurals (`evicteds`, `moldys`); snapped snippets to word boundaries with whole-word preference and dropped `context.retrievalQuery` from snippet targets; fixed `repairDisplayText` prose corruption (`"a new roof"`, `"I did not go"`, `"Exhibit B was not seen"`, `"he at least"`); replaced hardcoded `"CONCLUSIONS OF LAW"` card eyebrow with `friendlySectionLabel(...)`.
8. `9068406` — **H7/H8/H9/M5/M6/M7**: Expanded judge SQL filter via `judgeSqlMatchValues` (canonical + unaccented + middle-initial-less + honorific variants within D1 bind budget); aligned `hasAnyExactIndexCodeCoverage` with `buildSearchScope` (`includeGenericDhsFamilyAlias: false`); raised single-DB `diversify`/`applyLowSignalStructuralGuard` cap to `searchSessionPolicy.maxResults` (200) and authority/fact fallback hydration cap to 60; hardened `decisionSeries` `d.title` fallback to require a digit in position 2; stopped `relaxedLegacyPestParsed` from stripping explicit `G44`/`G76` filters under exact coverage; added `chunk_type` to `activeStructuredFilterKinds`.
9. `e992191` — **C6/H11**: Fixed cardinal quantities (`"Show me 2 cases about mold"`, `"Give me 3 examples"`) being hijacked as ordinal follow-ups; distinguished standalone hypotheticals and in-sentence antecedents (`"When tenants report mold, how does the Board compensate them?"`, `"What happens if a landlord ignores a leak and refuses to fix it?"`) from genuine contextual follow-ups; fixed `alignAssistantExcerpt` ellipsis stripping so causal excerpt alignment stays exact.
10. `fe9b6ce` — **H12/H13/H14/M10/M12**: Hardened `parseAssistantClaims` (`Case No.`/`Unit No.` no longer false-trigger `negative()`, numeric equivalence `$50`==`$50.00` / `$1,000.00`==`$1000` / `37.9(a)(1)`->`37.9`, same-polarity outcome synonym groups, multi-span polarity check); stopped `positiveRentExampleMatcher` from collapsing valid grounded multi-claim favorable LLM answers; allowed `extensionConsiderations`/`timingIssue`/`mixedExpenses` to fall through to `callAssistantModel` on non-empty grounded evidence; fixed cross-document metadata spread in `assistant-passages.ts`; moved `reserveComputeBudget` inside `try/catch`; raised portal body limit to 128 KB; added paragraph `id` anchors and truncation notice in `assistant-decision-reader.ts`; fixed `case-assistant.ts` multi-index-code passing and spurious rules/ordinance reasons; updated Assistant UI cards, multi-paragraph claim rendering, and added a 55 s client AbortController timeout.
11. `8068aa1` — **C7/H15/H16/H17/M11/H5**: Scoped `UPLOADS_ENABLED !== 'true'` pause to new uploads (`/ingest/decision-upload` and `/ingest/upload-key`) while preserving existing draft review/approval/export; fixed `"Back to Beedle AI"` navigation + `/dashboard` redirect; unlocked metadata fields on 400/413/415/422 validation rejections (`row.slot = null`, state `'queued'`) with `readJsonSafe`, `required` inputs, and accurate batch-end error status; checked partition storage capacity inside `/ingest/upload-key`; classified Cloudflare Access opaque redirects (`opaqueredirect`/status `0`) as `403 Operator access required`; anchored `parser.ts` `expandEmbeddedHeadings` to whole-word + standalone heading boundaries (forward-only).
12. `dff9426` — **Review Remediation (Assistant)**: Restored strict full-evidence polarity (`negative(claim.text) !== negative(quotes)`) and removed blanket outcome-verb equivalence in `assistant-evidence.ts`; removed the `positiveExample` bypass in `assistant-chat.ts` and updated `completeAssistantComparison` to keep multiple distinct qualifying verified examples; restored standalone numeric follow-ups (`2`, `What about 2?`) and short contextual `it` follow-ups (`Is it valid?`, `Did the landlord ever fix it?`, `Did the tenant pay it?`).
13. `d2b4660` — **Review Remediation (Search, Uploads & Parser)**: Bound multi-alias judge filters as a single JSON array parameter (`IN (SELECT lower(value) FROM json_each(?))`) with consistent honorific aliases across all selection sizes (staying well under D1's 100-bind ceiling); replaced blanket 3-letter token admission with curated `SHORT_DOMAIN_TOKENS`; separated `uninhabitable` and `habitable` in `search-concepts.ts`; emitted partition-independent `baseDocScore` for fair 32-partition merge; capped `applyLowSignalStructuralGuard` at 8 caption rows on page 1; tightened `COMPETING_LEGAL_TOPIC_PATTERN` so single-issue curated expansions stay active; anchored `search-fts.ts:1030`; passed `indexCodeOperator: "or"` in `case-assistant.ts`; replaced blocking native `input.required` with `aria-required="true"` and preserved `row.slot` on unreadable 4xx bodies; removed hardcoded `workers.dev` origin fallback; recovered colon-delimited (`ORDER: ...`) and DOCX run-merged headings in `parser.ts`.
14. **Hot-Loop `scoreRow` Optimization**: Memoized `queryLexicalTokens` & `queryLexicalSubsetOfRetrieval` once per search and short-circuited zero-hit expanded rows in `search-ranking.ts` to eliminate redundant per-row tokenization and double-scoring.

See `docs/audit-fixes-2026-12-05.md` for full change notes and the explicitly deferred schema/re-indexing items.

### Your Review Task
Inspect the full branch diff (`git diff main..HEAD`) and audit it ruthlessly for:

1. **Search Ranking & Recall Regressions**:
   - In `search-partitions.ts` & `search-browse.ts`, could the BM25 FTS5 discovery query fail on special characters, all-stopword queries, quoted phrases, or exceed the D1 statement / work budget across 32 partitions?
   - In `search-filter-policy.ts`, check D1 bound-parameter count worst cases when multiple judges (`judgeSqlMatchValues`), index codes, date filters, and lexical terms combine.
   - In `search-pipeline.ts` & `search-candidates.ts`, verify `documentScore` propagation, `preScoredByChunkId` cache key correctness (can a chunk ever be scored with a different vector score?), and `diversify` / `applyLowSignalStructuralGuard` at limit 200.
   - Check `apps/api/tests/fixtures/search-boundary-parity.json` diff (`git diff main..HEAD -- apps/api/tests/fixtures/search-boundary-parity.json`) to confirm every changed score/snippet is genuinely an improvement and not an unintended drift.

2. **Assistant Grounding & Safety Invariants**:
   - In `assistant-evidence.ts`, try to break `negative()`, numeric normalization (`expandNumericToken` / `hasMatchingNumber`), strict full-evidence polarity, and disposition matching with adversarial/contradictory LLM outputs! Can a hallucinated number, negated holding, neutral companion quote, or procedural-vs-merits substitution slip through?
   - In `assistant-retrieval-plan.ts`, test tricky follow-up vs standalone phrasings (e.g., `"2"`, `"What about 2?"`, `"Is it valid?"`, `"What did it order when the landlord refused to repair the roof?"`, `"Show me 2 cases about mold"`, `"Compare the 1st and 2nd cases"`, `"What about #2?"`). Are there any false positives or false negatives?
   - In `assistant-chat.ts` & `assistant-comparison.ts`, verify that `positiveRentExampleMatcher` always enforces on-topic cause + own-ruling disposition checks (even when retaining multiple qualifying positive examples) and that deterministic fallthrough (`extensionConsiderations`, `timingIssue`, `mixedExpenses`) cannot leak ungrounded claims or spend LLM budget when no evidence exists.

3. **Security, Access Control & Upload Resilience**:
   - In `corpus-upload-gateway.ts` & `corpus-upload-intake.ts`, verify Cloudflare Access checks, `Origin`/`Sec-Fetch-Site`/`X-Beedle-Review` headers, and that pausing `UPLOADS_ENABLED` cannot allow writes to new drafts while keeping existing draft review/approval safe.
   - In `corpus-upload-page.ts` & `corpus-upload-batch-client.ts`, check XSS/CSP safety (`escapeAttr`, nonce script), idempotency key handling when clearing `row.slot = null` on 4xx rejection (can a 400/422 leave behind a persisted server-side receipt that conflicts?), and error handling on non-JSON responses.
   - In `apps/web/src/lib/api.ts`, verify opaque-redirect detection cannot misclassify genuine CORS/network failures as `403 Operator access required` on non-protected public routes.

4. **Parser, Display Text Cleanup & UI Polish**:
   - In `parser.ts`, test `expandEmbeddedHeadings` against real SF Rent Board decision structures (all-caps headers, numbered headings, `ORDER:`, `FINDINGS OF FACT:`, `IT IS HEREBY ORDERED`, `WORK ORDER`, `RENT STABILIZATION ORDINANCE`).
   - In `apps/web/src/app/search/text-cleanup.ts` & `highlighting.tsx`, test edge cases in `repairDisplayText` and `renderHighlightedSearchText` (performance/ReDoS on long snippets, legitimate OCR repairs vs normal prose).
   - Check CSS/accessibility in `apps/web/src/app/globals.css`, `/uploads`, `/add-decision`, `/search`, `/case-assistant`, and `/search/decision/[documentId]`.

### Verification Commands to Run
Run these and report any failures or warnings:
```bash
pnpm typecheck
pnpm --filter @beedle/api types:check
pnpm --filter @beedle/api lint
pnpm --filter @beedle/api test:contracts
pnpm --filter @beedle/api test:source
pnpm --filter @beedle/api test:utils
pnpm --filter @beedle/api test:behavior
pnpm --filter @beedle/web test:web
NEXT_PUBLIC_APP_ENV=local pnpm --filter @beedle/web build
```

### Output Format
Organize your review into:
1. **Blocking / High-Severity Issues** (file, line, exact reproducer, concrete fix).
2. **Medium / Edge-Case Risks** (file, line, rationale, suggested improvement).
3. **Verified Strengths** (what is solid and well-tested).
4. **Ship / No-Ship Verdict** for merging `new-style` into `main` under the zero-downtime constraint.
```
