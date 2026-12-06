# Codebase Audit Fixes Log (2026-12-05)

Tracks each zero-downtime audit fix implemented, verified, and committed on branch `new-style`. All fixes below are pure code improvements requiring **no D1 schema migrations and no offline corpus rebuilds**.

| Audit ID | Status | Summary | Key Files |
|---|---|---|---|
| **C1** | Fixed | Strip `STOPWORD_TOKENS` from partitioned search discovery and browse FTS queries; use BM25 co-occurrence discovery (`preferred`) for multi-term and quoted public searches; return empty on stopword-only queries. | `apps/api/src/services/search-partitions.ts`, `apps/api/src/services/search-browse.ts` |

## Verification Details

### C1 — Partitioned Search Discovery & Browse Stopword Leakage
- **Root cause**: `runPartitionedSearch` and `browseSearch` built OR-joined FTS queries from every 3+ character token without filtering `STOPWORD_TOKENS`, causing words like `"the"` and `"for"` to match ~100% of decisions and collapse discovery to the 200 newest documents.
- **Fix**: Filter `STOPWORD_TOKENS` in both `search-partitions.ts` and `search-browse.ts`, return empty results on pure-stopword queries, and route multi-term/quoted public searches through the BM25 co-occurrence `preferred` lane before date tie-breaking.
- **Tests**: Added regression assertions in `apps/api/tests/search-partitions-behavior.test.mjs` and `apps/api/tests/search-browse.test.mjs`.
