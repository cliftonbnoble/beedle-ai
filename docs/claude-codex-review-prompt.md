# Final Ship Verification Prompt for Codex (`main..new-style`)

Copy and paste the prompt below directly into **Codex** in `/Users/cliftonnoble/Code/beedle-ai` on branch `new-style`.

---

## Prompt

```text
You are conducting the final Ship/No-Ship verification of branch `new-style` against local `main` (`17ed070`) in `/Users/cliftonnoble/Code/beedle-ai`.

Your review at `7ec7b17` passed all 12 verification commands and verified all 6 Fix-14 checks (comma-less/elliptical polarity, currency parsing, remedy/beneficiary binding, verbatim multi-amount instruction, D1 read failures, and upload receipt preservation for the 2,301-paragraph file), leaving **3 P1s, 1 P2, and 1 P3**. Every single one of those 5 findings has now been fixed with direct regression tests in Fix 15.

### Hard Operational Constraints
1. **Zero downtime & zero schema migrations**: No D1 DDL migrations, no FTS5 table rebuilds, and no offline re-ingestion/re-embedding of the 14,000+ corpus.
2. **Untouched local user files**: `.gitignore` and `docs/engineering-handoff/` remain uncommitted/untouched.

### What Changed Since `7ec7b17` (Fix 15)
1. **P1 #1 (Shared negation across coordinated `and`)** — `apps/api/src/services/assistant-evidence.ts`:
   - Restricted `and` clause splitting in `splitPolarityClauses` so a sentence only splits at `and` when the right side starts with an explicit independent subject (`clauseSubjectStart`) AND contains a finite clause verb (`finiteClauseVerb`). Shared governing negations (`"The landlord was not required to repair the premises and refund the tenant's filing fee."`) stay attached to both actions.
2. **P1 #2 (Requested vs awarded amounts & payer/payee reversals)** — `apps/api/src/services/assistant-evidence.ts`:
   - Kept governing action/actor words (`board`, `sought`, `awarded`, `ordered`, etc.) in `amountContextTokens` while inheriting the sentence's leading governing phrase ONLY for verb-less coordinated tails (`"The Board ordered a $100 tenant refund and a $500 owner credit"`).
   - Extracted ordered payer→payee role signatures (`extractPartyDirection`) and required strictly positive, non-tied amount-to-action/party association (`cm.tokens.size === 0 || sameBest === 0 || otherBest >= sameBest`), rejecting both `"The tenant sought $500, but the Board awarded $100"` → `"The Board awarded $500"` and payer/payee reversals (`landlord shall pay tenant $100, and tenant shall pay landlord $500` → `landlord shall pay tenant $500`).
3. **P1 #3 (Currency magnitude words)** — `apps/api/src/services/assistant-evidence.ts`:
   - Extended `currencyPattern` and `parseCurrencyToCents` to parse full scale words and compact suffixes (`hundred`, `thousand`, `million`, `billion`, `trillion`, `k`, `m`/`mn`, `b`/`bn`, `t`) into exact integer cents, rejecting both inflation (`$1` → `$1 million`) and deflation (`$1 million` → `$1`).
4. **P2 (Pre-reservation source validation vs post-reservation receipt recovery)** — `apps/api/src/lib/http.ts`, `apps/api/src/services/ingest.ts`, `apps/api/src/routes/ingest.ts`, `apps/api/src/corpus-upload-intake.ts`:
   - Added `markPreAdmissionError` / `isPreAdmissionError` around all validation strictly preceding `beginIngestion(...)` (including `detectSourceFormat` on whitespace-only Markdown files), while leaving post-reservation errors (such as the 2,301-paragraph indexing-budget failure) unmarked so `row.slot` and `Check receipt` remain intact.
5. **P3 (Exact SQLite table identifier for legacy fallback)** — `apps/api/src/services/search-fts.ts`:
   - Anchored `isMissingRetrievalChunksTableError` so prefix-matching table names like `retrieval_search_chunks_archive` propagate instead of triggering legacy fallback.

### Exact Reproducers to Independently Verify
1. **P1 #1**: Given `"The landlord was not required to repair the premises and refund the tenant's filing fee."`, verify `"The landlord was required to refund the tenant's filing fee."` returns `possible_contradiction` on both validators and falls back on the model path — while keeping `"The landlord was required to refund the tenant and the tenant did not attend the hearing."` → `"not required"` rejected.
2. **P1 #2**: Given `"The tenant sought $500, but the Board awarded $100."`, verify `"The Board awarded $500."` is rejected while `"The Board awarded $100."` passes; given `"The landlord shall pay the tenant $100, and the tenant shall pay the landlord $500."`, verify `"The landlord shall pay the tenant $500."` and `"The tenant shall pay the landlord $100."` are rejected while `"The landlord shall pay the tenant $100."` passes.
3. **P1 #3**: Given `"The Board awarded the tenant a $1 refund."`, verify `"$1 million"`, `"$1 thousand"`, `"$1k"`, `"$1M"`, and `"1 million dollars"` are rejected; given `"$1 million"`, verify `"$1"` is rejected; verify `"$2.5"` ↔ `"$2.50"` and `"$.50"` ↔ `"50 cents"` still pass.
4. **P2**: Submit a whitespace-only Markdown file through intake -> verify `400` WITH `code: "pre_admission_rejected"`, 0 receipt rows in `ingestion_requests`, and Chrome clears the slot; verify a 2,301-paragraph Markdown file still returns `400` WITHOUT `code: "pre_admission_rejected"` and preserves `Check receipt` (`200 retryable`).
5. **P3**: Inject `"no such table: retrieval_search_chunks_archive"` in both the 35-parameter combined query and 50-parameter split query -> verify `fetchChunksByIds` propagates the error, while `"no such table: retrieval_search_chunks"` still falls back to `document_chunks`.

### Full 12-Command Verification Suite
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
2. **Status of All 5 Fixes (3 P1s + 1 P2 + 1 P3)**: Pass/fail table with exact observed behavior.
3. **Any Remaining / New Issues** (if any).
4. **Verification Command Results**.
```
