# Final Ship Verification Prompt for Codex (`main..new-style`)

Copy and paste the prompt below directly into **Codex** in `/Users/cliftonnoble/Code/beedle-ai` on branch `new-style`.

---

## Prompt

```text
You are conducting the final adversarial Ship/No-Ship verification of branch `new-style` against local `main` (`17ed070`) in `/Users/cliftonnoble/Code/beedle-ai`.

Your review at `b35b6ca` passed all 12 verification commands and verified our chunk-hydration bind limit (72 binds / 51-bind split), caption diversity cap, filler-only search policy, and upload gateway Back link, leaving **3 P1 blockers** and **3 P2 edge-case risks**. Every single one of those 6 findings has now been fixed with direct regression coverage in Fix 14.

### Hard Operational Constraints
1. **Zero downtime & zero schema migrations**: No D1 DDL migrations, no FTS5 table rebuilds, and no offline re-ingestion/re-embedding of the 14,000+ corpus.
2. **Untouched local user files**: `.gitignore` and `docs/engineering-handoff/` remain uncommitted/untouched.

### What Changed Since `b35b6ca` (Fix 14)
1. **P1 #1 & P2 #1 (Clause polarity without commas, elliptical contrasts, and verbatim multi-amount preservation)** — `apps/api/src/services/assistant-evidence.ts`:
   - Extended `splitPolarityClauses` to split independent verb/negation clauses across comma-less `and` (`"...refund the tenant and the tenant did not attend..."`) and elliptical contrastive tails (`"...refund the tenant, but did not."`).
   - Added exact normalized clause matching and included normalized currency/number tokens in `polarityTopicTokens` so `"The owner was not required to refund $200."` citing both `"The owner was required to refund $100."` and `"The owner was not required to refund $200."` passes, while `"The owner was not required to refund $100."` remains rejected (`possible_contradiction`).
2. **P1 #2 (Full currency parsing & integer-cents normalization)** — `apps/api/src/services/assistant-evidence.ts`:
   - Parsed `USD`, `US$`, `$`, leading-decimal `$.50`, `dollars`, and `cents` BEFORE plain numbers and normalized all monetary amounts to integer cents (`$2.5` ↔ `$2.50`, `$.50` ↔ `50 cents`).
   - Added a hard guard rejecting any unmatched/malformed currency expression before plain-number fallback so `Rule 6.10` cannot authorize `USD 6.10` and `after 50 days` cannot authorize `$.50`.
3. **P1 #3 (Swapped remedy/beneficiary amounts)** — `apps/api/src/services/assistant-evidence.ts`:
   - Added `currencyMentionContexts` binding each claimed amount to its local remedy/beneficiary context tokens and directional prepositions (`from`/`to`) whenever evidence contains 2+ distinct monetary amounts, rejecting swapped figures (`$500 tenant refund and $100 owner credit` from `$100 tenant refund and $500 owner credit`) while keeping valid partial/full claims passing.
4. **P2 #2 (Silent partial reads on failed `retrieval_search_chunks` read)** — `apps/api/src/services/search-fts.ts`:
   - Restricted `fetchChunksByIds` `document_chunks`-only fallback strictly to `no such table: retrieval_search_chunks`; all other read errors now propagate in both the combined `UNION ALL` path and the `>98`-bind split-arm path instead of silently dropping active retrieval chunks.
5. **P2 #3 (Post-admission 400 stamped `pre_admission_rejected`)** — `apps/api/src/routes/ingest.ts`:
   - Tracked `enteredUpload` in `handleMultipartUpload` so `code: "pre_admission_rejected"` is only attached to failures before `upload()` is invoked. Post-reservation failures (such as a 2,301-paragraph Markdown upload exceeding the private intake indexing budget after receipt creation) no longer emit `pre_admission_rejected`, so the browser preserves `row.slot` and `Check receipt`.

### Exact Reproducers to Independently Verify
1. **P1 #1**: Through both `validateAssistantQuoteClaims` and `parseAssistantClaims`, test `"The landlord was required to refund the tenant and the tenant did not attend the hearing."` AND `"The landlord was required to refund the tenant, but did not."` -> verify `"The landlord was not required to refund the tenant."` returns `possible_contradiction` and triggers fallback on the model path.
2. **P1 #2**: Test `"Rule 6.10"` -> verify `"USD 6.10"`, `"US$ 6.10"`, and `"6.10 USD"` reject; test `"after 50 days"` -> verify `"$.50"` and `"50 cents"` reject; verify positive controls `"$2.5"` -> `"$2.50"` and `"$2.50"` -> `"$2.5"` both pass.
3. **P1 #3**: Test `"The Board ordered a $100 tenant refund and a $500 owner credit."` -> verify `"The Board ordered a $500 tenant refund and a $100 owner credit."` AND `"The Board ordered a $500 tenant refund."` reject, while `"The Board ordered a $100 tenant refund and a $500 owner credit."` and `"The Board ordered a $500 owner credit."` pass.
4. **P2 #1**: Test `"The owner was required to refund $100. The owner was not required to refund $200."` citing both sentences -> verify verbatim `"The owner was not required to refund $200."` passes, while `"The owner was not required to refund $100."` still returns `possible_contradiction`.
5. **P2 #2**: Inject a transient D1 failure on `retrieval_search_chunks` in both the 35-parameter combined query and the 50-parameter split query -> verify `fetchChunksByIds` propagates the error instead of returning a silent partial result, while `no such table: retrieval_search_chunks` still falls back cleanly.
6. **P2 #3**: Submit a 2,301-paragraph Markdown upload exceeding the private intake budget after receipt creation -> verify the 400 response does NOT include `code: "pre_admission_rejected"` and Chrome retains `row.slot` and `Check receipt`, while pre-admission 400/413/415 rejections still include `code: "pre_admission_rejected"` and clear `row.slot`.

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
2. **Status of All 6 Fixes (3 P1s + 3 P2s)**: Pass/fail table with exact observed behavior.
3. **Any Remaining / New Issues** (if any).
4. **Verification Command Results**.
```
