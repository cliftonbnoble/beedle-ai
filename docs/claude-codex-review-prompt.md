# Final Ship Verification Prompt for Codex (`main..new-style`)

Copy and paste the prompt below directly into **Codex** in `/Users/cliftonnoble/Code/beedle-ai` on branch `new-style`.

---

## Prompt

```text
You are conducting the final Ship/No-Ship verification of branch `new-style` against local `main` (`17ed070`) in `/Users/cliftonnoble/Code/beedle-ai`.

Your review at `223c86f` passed all 12 verification commands and verified all 5 Fix-15 checks (shared negation, requested-vs-awarded amounts, currency magnitude words, upload pre-admission vs receipt recovery, and exact D1 legacy table fallback), leaving **3 P1s and 1 P2** confined strictly to `apps/api/src/services/assistant-evidence.ts`. Every single one of those 4 items has now been fixed with principled grammatical/currency rules and direct regression coverage in Fix 16.

### Hard Operational Constraints
1. **Zero downtime & zero schema migrations**: No D1 DDL migrations, no FTS5 table rebuilds, and no offline re-ingestion/re-embedding of the 14,000+ corpus.
2. **Untouched local user files**: `.gitignore` and `docs/engineering-handoff/` remain uncommitted/untouched.

### What Changed Since `223c86f` (Fix 16 — `apps/api/src/services/assistant-evidence.ts`)
1. **P1 #1 (General subject-before-finite-verb `and` clause splitting)**:
   - Replaced the hardcoded `clauseSubjectStart` noun whitelist with a general grammatical check (`firstFinite.index > 0 && /[a-z]/i.test(subjectPrefix) && !nonSubjectClauseStart.test(subjectPrefix)`).
   - `"counsel"`, proper witness names (`"Smith"`, `"Mr. Smith"`), and `"the witness"` now split cleanly as independent clauses, while coordinated VPs (`"The landlord was not required to repair the premises and refund the tenant's filing fee."`) stay attached to the governing negation.
2. **P1 #2 (Unconditional payer/payee transfer direction check)**:
   - Added `extractExplicitTransferDirection` (normalizing active, passive, and prepositional transfers into canonical `payer->payee`) and enforced it on EVERY claim clause regardless of whether evidence has 0, 1, or 2+ monetary amounts.
   - Single-amount reversals (`"The landlord shall pay the tenant $100."` → `"The tenant shall pay the landlord $100."`) are now rejected.
3. **P1 #3 (Compact scales before trailing currency units & word-spelled monetary expressions)**:
   - Extended `currencyPattern` to parse compact scales before trailing currency units (`1M USD`, `1k dollars`).
   - Added `spelledCurrencyPattern` + `parseSpelledCurrencyToCents` (`"one million dollar refund"`, `"a million-dollar refund"`, `"five hundred dollars"`, `"fifty cents"`), failing closed (`unmatched_number_or_provision`) on any unparsed monetary expression not appearing verbatim in `quotes` while keeping `$1.5 million` ↔ `$1,500,000` passing.
4. **P2 (Verb inheritance without overwriting coordinated payment parties)**:
   - Restricted leading governing-verb inheritance in `currencyMentionContexts` to the governing subject+verb (`"The Board ordered"`), never copying the first payment's payer/payee onto the second payment in `"The Board ordered the owner to pay the tenant $100 and the tenant to pay the owner $500."`.

### Exact Reproducers to Independently Verify
1. **P1 #1**: Given `"The landlord was required to refund the tenant and counsel did not attend the hearing."` AND `"The landlord was required to refund the tenant and Smith did not attend the hearing."`, verify `"The landlord was not required to refund the tenant."` returns `possible_contradiction` on both validators and falls back on the model path — while keeping `"The landlord was not required to repair the premises and refund the tenant's filing fee."` → `"The landlord was required to refund the tenant's filing fee."` rejected.
2. **P1 #2**: Given `"The landlord shall pay the tenant $100."`, verify `"The tenant shall pay the landlord $100."` is rejected while `"The landlord shall pay the tenant $100."` passes.
3. **P1 #3**: Given `"The Board awarded the tenant a $1 refund."`, verify `"1M USD"`, `"one million dollar refund"`, and `"a million-dollar refund"` are rejected; verify `"$1.5 million"` ↔ `"$1,500,000"` passes both ways.
4. **P2**: Given `"The Board ordered the owner to pay the tenant $100 and the tenant to pay the owner $500."`, verify `"The tenant must pay the owner $500."` passes while `"The owner must pay the tenant $500."` is rejected.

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
2. **Status of All 4 Fixes (3 P1s + 1 P2)**: Pass/fail table with exact observed behavior.
3. **Any Remaining / New Issues** (if any).
4. **Verification Command Results**.
```
