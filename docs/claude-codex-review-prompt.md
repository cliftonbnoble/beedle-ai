# Final Verification Prompt for Codex (`main..new-style`)

Copy and paste the prompt below directly into **Codex** in `/Users/cliftonnoble/Code/beedle-ai` on branch `new-style`.

---

## Prompt

```text
You are conducting the final adversarial re-review of branch `new-style` against local `main` (`17ed070`) in `/Users/cliftonnoble/Code/beedle-ai`.

Your previous review at `6798782` passed all 12 verification commands and verified fixes for most earlier issues, but returned **No-Ship** due to **3 P1 blockers** and **4 P2 edge-case risks**. Every single one of those 7 findings has now been fixed and covered with direct regression tests on `new-style`.

Your job is to independently re-run your exact reproducers for all 3 P1s and 4 P2s, run the full 12-command verification suite, confirm zero regressions on previously passing checks, and issue a final **Ship / No-Ship** verdict for merging `new-style` into `main`.

### Hard Operational Constraints
1. **Zero downtime & zero schema migrations**: No D1 DDL migrations, no FTS5 table rebuilds, and no offline re-ingestion/re-embedding of the 14,000+ corpus.
2. **Untouched local user files**: `.gitignore` and `docs/engineering-handoff/` remain uncommitted/untouched.

### What Changed Since `6798782` (Fix 13)
1. **P1 #1 (Legal provision becoming currency)** — `apps/api/src/services/assistant-evidence.ts`:
   - Separated `sourceCurrencies` (`$amount` / `amount dollars` from `quotes` only), `sourceNumbers`, and `sourceProvisionBases` (`6.10` from `Rule 6.10(a)(1)`).
   - Every currency claim (`$6.10`, `6.10 dollars`) is now strictly validated against `sourceCurrencies` (never against `sourceProvisionBases` or plain `sourceNumbers`), while `$50` <-> `$50.00` and `$1,000.00` <-> `$1000` equivalence still passes.
2. **P1 #2 (Negation from unrelated sentence flipping obligation)** — `apps/api/src/services/assistant-evidence.ts`:
   - Replaced whole-quote polarity comparison with clause/sentence-level polarity alignment (`splitPolarityClauses` + `polarityTopicWords`), requiring each claim clause to match the polarity of the highest-overlapping quote clause(s) (rejecting opposing polarities and ambiguous ties).
3. **P1 #3 (`fetchChunksByIds` crossing D1 100-bind ceiling & dropping active retrieval arm)** — `apps/api/src/services/search-fts.ts`:
   - Replaced N-placeholder `IN (?, ?, ...)` binds with `FROM json_each(?) AS ids` (1 bind per arm, matching `fetchChunksByDocumentIds`), deduplicating `chunkIds` and keeping the exact J5 + 4-judge + rule + ordinance + fileType + date query at **72 binds** regardless of batch size (1–80 IDs).
   - Added a split-arm guard when `params.length * 2 + 2 > 98` so even extreme scopes execute both `document_chunks` and `retrieval_search_chunks` (`active = 1`) arms safely under 100 binds without dropping active retrieval chunks.
4. **P2 #1 (Ambiguous JSON 4xx clearing upload receipt slot)** — `apps/api/src/routes/ingest.ts`, `apps/api/src/corpus-upload-batch-client.ts`:
   - Stamped `code: "pre_admission_rejected"` on confirmed pre-admission 400/413/415 rejections in `handleMultipartUpload`.
   - Updated `corpus-upload-batch-client.ts` to clear `row.slot = null` ONLY when `result.code === 'pre_admission_rejected'`; generic/ambiguous JSON 4xx responses (e.g. `422 { error: "Unable to determine the outcome" }`) now retain `row.slot` for receipt reconciliation.
5. **P2 #2 (8-caption cap on short substantive pages & after global shard merge)** — `apps/api/src/services/search-candidates.ts`, `apps/api/src/services/search-partitions.ts`:
   - `applyLowSignalStructuralGuard` now caps low-signal caption rows at `boundedLowSignalLimit` (<= 8) without backfilling excess overflow captions onto a short substantive page (3 substantive + 30 captions -> 11 rows total, 8 captions max).
   - `mergePartitionSearchResults` now enforces the same 8-caption diversity cap globally across merged shard results (preserving structural/citation queries via `preserveLowSignalOrder`).
6. **P2 #3 (Filler-only queries bypassing 3-letter allowlist)** — `packages/shared/src/search-concepts.ts`, `packages/shared/src/index.ts`, `apps/api/src/services/search-text.ts`, `apps/web/src/app/search/highlighting.tsx`:
   - Shared `SHORT_SEARCH_DOMAIN_TOKENS` and `SHORT_SEARCH_FILLER_TOKENS` from `@beedle/shared` across both API lexical scoring and web highlighting, excluding generic 3-letter filler (`you`, `get`, `new`, `any`, `all`, `due`, etc.) even when searched alone while retaining all 35 domain terms (`rat`, `dog`, `bed`, `bug`, `hot`, `dbi`, `nov`, `omi`, `awe`, `hud`, `adu`, `sro`, etc.).
7. **P2 #4 (Omitted `APP_SITE_ORIGIN` rendering 404 Back link)** — `apps/api/src/corpus-upload-gateway.ts`, `apps/api/src/corpus-upload-page.ts`:
   - `dashboardHrefForGateway` now returns `null` when `APP_SITE_ORIGIN` is omitted, and `corpusUploadPage` omits the `Back to Beedle AI` anchor completely when `backHref` is `null` instead of linking to a 404 `/dashboard`.

### Exact Reproducers to Independently Verify
1. **P1 #1**: Through `validateAssistantQuoteClaims` (quote-selection path) AND `parseAssistantClaims`, give `"The Board awarded the tenant a refund under Rule 6.10(a)(1)."` -> verify `"The Board awarded the tenant a refund of $6.10."` AND `"6.10 dollars"` are **rejected**. Also try `$37.9` from `Ordinance Section 37.9(a)(1)`.
2. **P1 #2**: Through `validateAssistantQuoteClaims` AND `parseAssistantClaims`, supply `"The landlord was required to refund the tenant."` + `"The tenant did not attend the hearing."` (both as two separate quotes AND as one compound sentence) -> verify `"The landlord was not required to refund the tenant."` is **rejected**. Verify the original neutral-quote inverse (`"not required"` + `"appeared at the hearing"` -> `"required"`) is still **rejected**.
3. **P1 #3**: Use the exact J5 + 4-judge + rule 6.10 + ordinance 37.9 + `decision_docx` + `fromDate: 1990-01-01` scope with **15, 16, and 30 chunk IDs** in `fetchChunksByIds` under a strict 100-bind D1 guard -> verify bind count stays `<= 100` (72 binds) AND an active-retrieval-only chunk (`retrieval_search_chunks.active = 1`) survives. Also test a >49-param scope to confirm the split-arm branch preserves the active retrieval chunk without exceeding 100 binds.
4. **P2 #1**: Send a mocked `422 { "error": "Unable to determine the outcome" }` to the upload batch client -> verify `row.slot` is **retained**. Verify a real `handleMultipartUpload` pre-admission 400/413/415 returns `code: "pre_admission_rejected"` and unlocks the row.
5. **P2 #2**: Test `applyLowSignalStructuralGuard` with 3 substantive rows + 30 captions (verify <= 8 captions in first 20), and test `mergePartitionSearchResults` merging two shards that each have 10 higher-scoring captions + 10 substantive rows (verify <= 8 captions on page 1).
6. **P2 #3**: Search each of `you`, `get`, `new`, `any`, `all`, `due` **alone** in both API `meaningfulLexicalTokens` and Web `renderHighlightedSearchText` -> verify 0 lexical tokens and 0 highlights, while all 12 domain terms (`rat`, `dog`, `bed`, `bug`, `hot`, `dbi`, `nov`, `omi`, `awe`, `hud`, `adu`, `sro`) still pass.
7. **P2 #4**: Request `GET /ingest/upload` on `corpus-upload-gateway.ts` with `APP_SITE_ORIGIN` omitted -> verify no `Back to Beedle AI` or `/dashboard` link is rendered.

### Full Verification Suite to Run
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
1. **Verdict**: Clear **Ship** or **No-Ship** for merging `new-style` into `main`.
2. **Status of the 3 P1s + 4 P2s**: Pass/fail table with exact observed values (bind counts, caption counts, rejection errors).
3. **Any Remaining / New Issues** (if any): file, line, reproducer, concrete fix.
4. **Verification Command Results**.
```
