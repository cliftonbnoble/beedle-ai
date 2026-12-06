# Adversarial Code Review Prompt for Codex & Claude (`main..new-style`)

Copy and paste the prompt below directly into **Codex** (or **Claude**) in `/Users/cliftonnoble/Code/beedle-ai` on branch `new-style`.

---

## Prompt

```text
You are conducting a ruthless, adversarial senior staff-engineer re-review of branch `new-style` against local `main` (`17ed070`) in `/Users/cliftonnoble/Code/beedle-ai`.

An earlier review at `c6570a2` returned **No-Ship** with 4 P1 blockers, 6 P2 edge-case findings (Codex), plus additional search/recall/performance/grounding findings (Claude). Every one of those findings has since been remediated in commits `dff9426`, `d2b4660`, and `33f6b96` (plus this prompt update). Your job is to independently re-verify every single prior finding, run the full verification suite, test adversarial edge cases yourself, and hunt for any remaining or newly introduced bugs before we decide whether to merge `new-style` into `main`.

### Hard Operational Constraints
Beedle AI searches and analyzes 14,000+ San Francisco Rent Board court decisions stored across 32 D1 partitions (`apps/api`, Cloudflare Workers) with a Next.js 15 frontend (`apps/web`) and shared packages (`packages/shared`, `packages/prompts`).

Every change on `new-style` must preserve:
1. **Zero downtime & zero schema migrations**: No D1 DDL migrations, no FTS5 table rebuilds, and no offline re-ingestion/re-embedding of the 14,000+ corpus.
2. **Strict security, grounding & platform invariants**: Cloudflare Access operator gates, strict Assistant citation/polarity/disposition grounding, D1's 100-bind parameter ceiling, Worker CPU/work-budget caps, and no external webfont downloads (`system-ui` only).
3. **Untouched local user files**: `.gitignore` and `docs/engineering-handoff/` are pre-existing local items and must remain uncommitted/untouched.

### Full Commit History on `new-style` (`git log main..HEAD --oneline`)
1. `5ce223b` — Visual polish across Uploads, Search, Assistant, and Decision Reader (warm-parchment + navy/indigo + gold palette; `.section-card` padding fix; cleaner cards/layout without altering API contracts).
2. `a7e38d4` — **C1**: Partitioned discovery & browse stopword stripping + BM25 co-occurrence ranking (`search-partitions.ts`, `search-browse.ts`).
3. `1943df9` — **C2**: Whole-word judge alias boundaries in `judges.ts` to prevent substring hijacking (`"name"` -> `"Harrison Nam"`, `"limits"` -> `"Deborah K. Lim"`).
4. `a7d27df` — **H4**: Anchored 50+ ungrouped/malformed alternation word-boundary regexes across search services.
5. `32fa13b` — **C4/C3/H1/M1/M3/M8**: Stopped single-topic query expansion hijacking on multi-concept queries, fixed FTS-row count vector-skip bug (`phraseFtsRowCount`), cleaned lexical normalization and recall paths.
6. `14d8359` — **C5/L1/M9**: Propagated `documentScore` to emitted `score`, removed client-side page re-sorting in `apps/web/src/app/search/page.tsx`, cached pre-scored chunk diagnostics in `buildDecisionScopedCandidates`, and tie-broke equal scores by `decisionDate DESC`.
7. `67e4262` — **H2/H3/H10/L2/L3**: Added 3-letter domain token support, trigram guard for 2-char queries (`UD`, `AC`), zero-downtime legal morphology (`packages/shared/src/search-concepts.ts`), word-boundary snippets without `retrievalQuery` bleed, `repairDisplayText` prose-corruption fixes, and `friendlySectionLabel(...)` card eyebrows.
8. `9068406` — **H7/H8/H9/M5/M6/M7**: Judge alias SQL matching, aligned `hasAnyExactIndexCodeCoverage` with `buildSearchScope`, raised single-DB `diversify`/`applyLowSignalStructuralGuard` cap to 200 and fallback hydration cap to 60, tightened `decisionSeries` `d.title` fallback, stopped `relaxedLegacyPestParsed` from stripping explicit `G44`/`G76` filters under exact coverage, and added `chunk_type` to `activeStructuredFilterKinds`.
9. `e992191` — **C6/H11**: Fixed cardinal-quantity ordinal hijacking (`"Show me 2 cases about mold"`) and standalone hypothetical pronoun misrouting; fixed `alignAssistantExcerpt` ellipsis stripping.
10. `fe9b6ce` — **H12/H13/H14/M10/M12**: Hardened `parseAssistantClaims` (`Case No.`/`Unit No.` guard, numeric equivalence `$50`==`$50.00` / `$1,000.00`==`$1000` / `37.9(a)(1)`->`37.9`), allowed `extensionConsiderations`/`timingIssue`/`mixedExpenses` to fall through to `callAssistantModel` on non-empty grounded evidence, fixed cross-document metadata spread in `assistant-passages.ts`, moved `reserveComputeBudget` inside `try/catch`, raised portal body limit to 128 KB, added paragraph `id` anchors + truncation notice in `assistant-decision-reader.ts`, fixed `case-assistant.ts` multi-index-code passing, and added 55 s `AbortController` timeout on Assistant web requests.
11. `8068aa1` — **C7/H15/H16/H17/M11/H5**: Scoped `UPLOADS_ENABLED !== 'true'` pause to new uploads (`/ingest/decision-upload`, `/ingest/upload-key`) while preserving existing draft review/approval; fixed `"Back to Beedle AI"` + `/dashboard` redirect; unlocked metadata fields on confirmed 4xx validation rejections with `readJsonSafe`; checked shard capacity in `/ingest/upload-key`; classified Cloudflare Access opaque redirects as `403 Operator access required`; anchored `parser.ts` `expandEmbeddedHeadings` forward-only.
12. `c6570a2` — Initial review prompt.
13. `dff9426` — **Remediation (Assistant)**: Restored strict full-evidence polarity (`negative(claim.text) !== negative(quotes)`), removed blanket outcome-verb equivalence, removed the `positiveExample` bypass while keeping multi-example support via `completeAssistantComparison`, and restored standalone numeric (`2`, `What about 2?`) + short contextual `it` follow-ups (`Is it valid?`, `Did the landlord ever fix it?`, `Did the tenant pay it?`).
14. `d2b4660` — **Remediation (Search, Uploads & Parser)**: Single JSON-array bind for multi-alias judge filters (`IN (SELECT lower(value) FROM json_each(?))`) with consistent honorific aliases across all selection sizes; curated `SHORT_DOMAIN_TOKENS` allowlist; separated `uninhabitable` and `habitable` in `search-concepts.ts`; partition-independent `baseDocScore` emission; page-1 low-signal caption cap of 8; tightened `COMPETING_LEGAL_TOPIC_PATTERN`; anchored `search-fts.ts:1030`; `indexCodeOperator: "or"` in `case-assistant.ts`; non-blocking `aria-required="true"` + preserving `row.slot` on unreadable 4xx bodies; removed hardcoded `workers.dev` origin fallback; recovered colon-delimited (`ORDER: ...`) and DOCX run-merged headings in `parser.ts`; documented `search-boundary-parity.json` deltas.
15. `33f6b96` — **Hot-Loop `scoreRow` Optimization**: Memoized `queryLexicalTokens` and strict subset check (`queryLexicalTokens` & `phraseTokens` ⊆ `retrievalLexicalTokens`) once per search in `search-query-analysis.ts` and short-circuited zero-hit expanded rows in `search-ranking.ts` with 100% score parity.

See `docs/audit-fixes-2026-12-05.md` for detailed notes and explicitly deferred schema/re-indexing items.

### Priority 1: Independently Re-Test Every Prior Finding (`c6570a2` -> `HEAD`)
Do NOT trust our test assertions blindly—run your own independent checks/reproducers for all of these:

1. **Codex P1 #1 (Neutral quote flipping negated obligation)** — `apps/api/src/services/assistant-evidence.ts`:
   - Supply two quotes from the same decision: `"The landlord was not required to refund the tenant"` + `"The tenant appeared at the hearing."` Verify claim `"The landlord was required to refund the tenant."` is **rejected**.
   - Also try adversarial multi-sentence polarity mixes (e.g. a quote containing both `"Case No. T123"` and `"not required"`, or a negated claim supported by a positive quote + unrelated negated quote).
2. **Codex P1 #2 (Procedural dismissal / authorization -> merits denial / award)** — `apps/api/src/services/assistant-evidence.ts`:
   - With only `"The Board dismissed the tenant petition without prejudice"`, verify `"The Board denied the tenant petition on the merits."` is **rejected**.
   - With only `"The landlord was authorized to request a rent adjustment"`, verify a claim asserting an **awarded** rent adjustment is **rejected**.
3. **Codex P1 #3 (Wrong-cause rent reduction slipping through `positiveExample`)** — `apps/api/src/services/assistant-chat.ts`, `assistant-comparison.ts`:
   - Ask `"Are there cases where rent was reduced for mold?"` with only `"The Board granted a rent reduction for loss of elevator service."` and a model response quoting it verbatim. Verify it is **not** returned as a mold example.
   - Verify a genuinely grounded multi-case response with 2 distinct qualifying mold rent-reduction decisions still preserves both cases.
4. **Codex P1 #4 & P2 #7 (D1 100-bind ceiling & monotonic 4->5 judge expansion)** — `apps/api/src/services/search-filter-policy.ts`:
   - Run the exact failing query: `"rent increase"` with index `J5`, rule `6.10`, ordinance `37.9`, `decision_docx`, start date `1990-01-01`, and judges `René Juárez`, `Deborah K. Lim`, `Erin E. Katayama`, and `Michael J. Berg` (and also with 5+ judges, plus multi-index-code + multi-rule + multi-ordinance + date range).
   - Measure the **actual bind count of the final double-bound SQL statement** (both `document_chunks` and `retrieval_chunks` arms) and verify it stays safely below D1's 100-bind limit without falling back or dropping the active retrieval-chunk arm.
   - Verify adding a 5th judge preserves `"Judge Deborah K. Lim"` and every alias matched at 4 judges (monotonic OR filter).
5. **Codex P2 #5 (Incomplete upload blocking ready files)** — `apps/api/src/corpus-upload-batch-client.ts`:
   - Select 2 Markdown files, complete row 1's citation & jurisdiction, leave row 2 incomplete, and click `Upload ready files`. Verify row 1 uploads while row 2 stays flagged with missing fields (no native form validation block).
6. **Codex P2 #6 (Unreadable 4xx discarding upload receipt slot)** — `apps/api/src/corpus-upload-batch-client.ts`:
   - Return HTTP `400`/`413`/`415`/`422` with a non-JSON / proxy HTML / empty body. Verify `row.slot` (idempotency receipt identity) is **retained** rather than cleared, while a confirmed JSON pre-admission rejection still unlocks the row for editing.
7. **Codex P2 #8 & Claude H11 (Short follow-ups vs standalone queries)** — `apps/api/src/services/assistant-retrieval-plan.ts`:
   - After a 2-case response, verify `"2"` and `"What about 2?"` resolve to case 2, and `"Is it valid?"` / `"Did the landlord ever fix it?"` / `"Did the tenant pay it?"` keep the active case.
   - Verify `"Show me 2 cases about mold"`, `"When tenants report mold, how does the Board compensate them?"`, and `"What happens if a landlord ignores a leak and refuses to fix it?"` still run as standalone searches.
8. **Codex P2 #9 & Claude H5 (`ORDER:` colon & DOCX run-merged headings)** — `apps/api/src/services/parser.ts`:
   - Parse `"It was decided. ORDER: The landlord shall refund the tenant."`, `"...2019 CONCLUSIONS OF LAW ..."`, and `"...per month ORDER ..."` — verify each creates its proper section.
   - Verify `"WORK ORDER"`, `"ORDERED"`, `"RENT STABILIZATION ORDINANCE"`, and `"RULES AND REGULATIONS"` are **not** falsely split.
9. **Codex P2 #10 & Claude B3 (Opposite habitability highlighting & 3-letter token crowding)** — `packages/shared/src/search-concepts.ts`, `apps/api/src/services/search-text.ts`, `apps/web/src/app/search/highlighting.tsx`:
   - Search `"uninhabitable"` against `"The unit was habitable."` — verify `"habitable"` is NOT highlighted or treated as a direct match, while `"habitability"` stays available for broad discovery.
   - Verify generic 3-letter filler (`"you"`, `"get"`, `"new"`, `"any"`, `"all"`, `"due"`) does not enter `meaningfulLexicalTokens` or highlighting, while domain terms (`"rat"`, `"dog"`, `"bed"`, `"bug"`, `"hot"`, `"dbi"`, `"nov"`, `"omi"`, `"awe"`, `"hud"`, `"adu"`, `"sro"`) do.
10. **Claude B4/B5/B6/H9/M12 & `scoreRow` Perf** — `search-candidates.ts`, `search-query-plan.ts`, `search-query-analysis.ts`, `search-ranking.ts`, `search-fts.ts`, `case-assistant.ts`, `corpus-upload-gateway.ts`:
    - Verify `documentScore` (`baseDocScore`) is identical for the same decision regardless of what other decisions live on its partition.
    - Verify page 1 admits at most 8 low-signal caption rows even when `limit=200`.
    - Verify single-issue curated queries (`"unable to work from home due to construction noise"`, `"barking dog noise"`, `"leaking windows"`, `"porch leak hazard"`) keep their curated expansions while multi-concept queries (`"mold in the window for an eviction"`) still block single-topic hijacking.
    - Verify `scoreRow`'s zero-hit `userLexical` short-circuit (`queryLexicalSubsetOfRetrieval` checking both `queryLexicalTokens` and `phraseTokens`) is mathematically identical to unoptimized `lexicalScore` on all inputs, including queries with non-allowlist 3-letter words.
    - Verify `corpus-upload-gateway.ts` has no hardcoded `workers.dev` origin fallback and check the `C7` policy trade-off (`UPLOADS_ENABLED=false` pausing new uploads while allowing review/approval of existing drafts).

### Priority 2: Hunt for Any Remaining or New Issues Across the Full Diff
Inspect `git diff main..HEAD` broadly for:
- Any live/local corpus search regressions if a read-only local copy of the 32-shard corpus is available (latency, BM25 discovery work budget, pagination stability, snippet quality, ranking regressions).
- Any SQL/FTS5 injection, quoting, or special-character crash paths in `search-partitions.ts`, `search-browse.ts`, `search-filter-policy.ts`, or `search-fts.ts`.
- Any Assistant prompt/grounding/budget/timeout loopholes or XSS/CSP/auth-recovery regressions across `apps/api` and `apps/web`.
- Any unintended CSS/accessibility/layout regressions on `/dashboard`, `/search`, `/search/decision/[documentId]`, `/case-assistant`, `/uploads`, and `/add-decision`.

### Verification Commands to Run
Run all of these and report exact pass/fail counts and any warnings:
```bash
pnpm typecheck
pnpm --filter @beedle/api types:check
pnpm --filter @beedle/api lint
pnpm --filter @beedle/api test:contracts
pnpm --filter @beedle/api test:source
pnpm --filter @beedle/api test:utils
pnpm --filter @beedle/api test:behavior
pnpm --filter @beedle/api test:integration:types
(cd apps/api && node --test ./tests/search-browse.test.mjs ./tests/search-phrase-relevance.test.mjs ./tests/assistant-extension-findings.test.mjs ./tests/assistant-quote-anchors.test.mjs ./tests/retrieval-rerank.test.mjs ./tests/retrieval-search-queryability-gate.test.mjs)
pnpm --filter @beedle/web test:web
pnpm --filter @beedle/web check:framework-security
NEXT_PUBLIC_APP_ENV=local pnpm --filter @beedle/web build
```

### Output Format
1. **Verdict**: Clear **Ship** or **No-Ship** for merging `new-style` into `main` under the zero-downtime constraint.
2. **Status of Prior 10 Codex Findings + Claude Findings**: Concise pass/fail table confirming each reproducer against `HEAD`.
3. **Blocking / High-Severity Issues** (if any): file, line, exact reproducer, concrete fix.
4. **Medium / Edge-Case Risks** (if any): file, line, rationale, suggested improvement.
5. **Verified Strengths & Local Corpus / Test Observations**.
```
