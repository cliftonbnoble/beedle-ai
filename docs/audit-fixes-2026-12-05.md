# Codebase Audit Fixes Log (2026-12-05)

Tracks each zero-downtime audit fix implemented, verified, and committed on branch `new-style`. All fixes below are pure code improvements requiring **no D1 schema migrations and no offline corpus rebuilds**.

| Audit ID | Status | Summary | Key Files |
|---|---|---|---|
| **C1** | Fixed | Strip `STOPWORD_TOKENS` from partitioned search discovery and browse FTS queries; use BM25 co-occurrence discovery (`preferred`) for multi-term and quoted public searches; return empty on stopword-only queries. | `apps/api/src/services/search-partitions.ts`, `apps/api/src/services/search-browse.ts` |
| **C2** | Fixed | Enforce whole-word alias boundaries in `judges.ts` (`canonicalizeJudgeName` & `extractCanonicalJudgeNamesFromText`) so words like `"limit"`, `"limitations"`, `"preliminary"`, and `"name"` no longer match Judge Lim or Judge Nam. | `apps/api/src/services/judges.ts` |
| **H4** | Fixed | Fixed 50+ regexes with misplaced trailing `\b` inside `(?:...)` groups and ungrouped alternations across search services (stopping `rat` from matching `"rate"`/`"rather"`/`"rationale"`, `mold` from matching `"molding"`, and `condition` from matching `"conditional"`). | `apps/api/src/services/search-query-analysis.ts`, `search-query-classification.ts`, `search-evidence-policy.ts`, `search-query-plan.ts`, `search-fts.ts`, `search-pipeline.ts` |
| **C4 / C3 / H1 / M1 / M3 / M8** | Fixed | Prevented single-topic expansion/penalties from hijacking multi-concept queries (e.g. `"mold in the window for an eviction"`), blended user-query lexical scoring ahead of synonym bags, computed `phraseFtsHasEnoughEvidence` before OR-row append, enabled vector search on multi-concept queries, filtered `df === 0` tokens out of `k=2` FTS relaxation, removed dead structured fallback fetch on keyword searches, and expanded whole-word SQL delimiters. | `apps/api/src/services/search-query-plan.ts`, `search-ranking.ts`, `search-pipeline.ts`, `search-lexical-sql.ts` |
| **C5 / L1 / M9** | Fixed | Emitted backend document-level `documentScore` as result `score`, stopped frontend `groupedByDecision` from re-sorting results by single-chunk score, aligned equal-score tie-breaking to `decisionDate DESC`, and cached pre-scored chunk diagnostics in `buildDecisionScopedCandidates` to eliminate duplicate scoring work. | `apps/api/src/services/search-candidates.ts`, `search-pipeline.ts`, `search-partitions.ts`, `apps/web/src/app/search/page.tsx` |

## Verification Details

### C1 — Partitioned Search Discovery & Browse Stopword Leakage
- **Root cause**: `runPartitionedSearch` and `browseSearch` built OR-joined FTS queries from every 3+ character token without filtering `STOPWORD_TOKENS`, causing words like `"the"` and `"for"` to match ~100% of decisions and collapse discovery to the 200 newest documents.
- **Fix**: Filter `STOPWORD_TOKENS` in both `search-partitions.ts` and `search-browse.ts`, return empty results on pure-stopword queries, and route multi-term/quoted public searches through the BM25 co-occurrence `preferred` lane before date tie-breaking.
- **Tests**: Added regression assertions in `apps/api/tests/search-partitions-behavior.test.mjs` and `apps/api/tests/search-browse.test.mjs`.

### C2 — Substring Judge-Name Detection Hijacking Queries
- **Root cause**: `extractCanonicalJudgeNamesFromText` and `canonicalizeJudgeName` used bare `.includes(alias)` on short surnames (`"lim"`, `"nam"`), matching `"limit"`, `"limitations"`, `"preliminary"`, `"name"`, `"named"`, `"unanimous"`, etc.
- **Fix**: Replaced substring matching with space-delimited whole-word boundary matching (`containsWholeJudgeAlias`) on normalized lookup keys.
- **Tests**: Added `apps/api/tests/judges-behavior.test.mjs`.

### H4 — Misplaced Trailing `\b` Word Boundaries in Search Regexes
- **Root cause**: Over 50 alternation regexes used `/\b(?:a|b|c\b)/` instead of `/\b(?:a|b|c)\b/`, leaving every branch except the last unanchored on the right (`rat` matched `"rate"`/`"rather"`/`"rationale"`, `mold` matched `"molding"`, `condition` matched `"conditional"`).
- **Fix**: Moved `\b` outside all non-capturing alternation groups and grouped ungrouped `\b...\|...\b` regexes across all `search-*.ts` modules.
- **Tests**: Added `apps/api/tests/search-regex-boundaries-behavior.test.mjs` enforcing both behavioral checks and a static invariant across all `search-*.ts` files.

### C4 / C3 / H1 / M1 / M3 / M8 — Multi-Concept Ranking, Vector Skip & Recall Cleanups
- **Root causes**: Narrow single-topic expansions (`windows`, `dog`, `stairs`, `porch`, etc.) drowned multi-concept queries and applied `-0.18` missing-context penalties; `indexedLexicalSearch` OR-rows inflated `lexicalRows.length` before `phraseFtsHasEnoughEvidence`; `shouldSkipVectorSearch` skipped multi-concept `<= 12`-token queries; `k=2` FTS relaxation treated `df = 0` tokens as rarest; keyword searches ran a dead `fetchScopedDocumentIds` fallback; whole-word SQL omitted quotes/punctuation delimiters.
- **Fix**: Guarded narrow single-topic expansions, vector rewrites, and missing-context penalties when competing legal concepts are present; prioritized user-query lexical scoring in `scoreRow`; captured `phraseFtsRowCount` before `indexedLexicalSearch`; allowed vector search on multi-concept queries; filtered `df > 0` in `k=2` relaxation; skipped dead fallback DB fetch; added missing delimiters in `normalizedWholeWordExpr`.
- **Tests**: Added `apps/api/tests/search-multi-concept-behavior.test.mjs`.

### C5 / L1 / M9 — Document-Level Score Preservation, Tie-Break Consistency & Eliminating Double Scoring
- **Root causes**: `orderDecisionFirst` discarded `docScore` after sorting and emitted single-chunk `rerankScore`, which the frontend (`search/page.tsx`) re-sorted (breaking backend ranking and pagination stability); tie-breaking used `documentId` instead of `decisionDate DESC`; `buildDecisionScopedCandidates` re-scored every surviving chunk a second time.
- **Fix**: Propagated `documentScore` from `orderDecisionFirst` through `diversify`/`applyLowSignalStructuralGuard` to the API response `score`; removed frontend `.sort((a, b) => b.top.score - a.top.score)` so server ranking order is preserved; tie-broke equal scores by `decisionDate DESC` in both `orderDecisionFirst` and `mergePartitionSearchResults`; passed `preScoredByChunkId` and moved scope filtering before `scoreRow` in `buildDecisionScopedCandidates`.
- **Tests**: Added `apps/api/tests/search-docscore-and-scoring-cache-behavior.test.mjs`.

## Fix 6 — 3-Letter Domain Tokens, Zero-Downtime Legal Morphology, Snippet Quality & Display Cleanup (`H2`, `H3`, `H10`, `L2`, `L3`)
- **What changed**:
  - `apps/api/src/services/search-text.ts`: Lowered `meaningfulLexicalTokens` minimum token length from 4 to 3 (matching `meaningfulPhraseTokens`) so 3-letter domain terms (`rat`, `dog`, `bed`, `bug`, `hot`, `dbi`, `nov`, `omi`, `awe`, `hud`, `adu`, `sro`) are retained alongside longer words (`H2`).
  - `apps/api/src/services/search-pipeline.ts`: Guarded trigram `indexedLexicalSearch` behind `hasIndexedTrigramTerm` so valid 2-character queries like `UD` or `AC` use FTS + vector retrieval cleanly instead of throwing HTTP 400 (`H2`).
  - `packages/shared/src/search-concepts.ts` & `apps/api/src/services/search-concepts.ts`: Added zero-downtime legal/domain morphological families (`evict`/`evicted`/`eviction`, `mold`/`moldy`/`mildew`, `repair`/`repaired`, `harass`/`harassed`/`harassment`, `retaliate`/`retaliatory`/`retaliation`, `occupy`/`occupied`/`occupancy`, `habitable`/`habitability`/`uninhabitable`, `reduce`/`reduced`/`reduction`, `infest`/`infestation`, `sublet`/`sublease`/`subtenant`, `rat`/`rodent`, `cockroach`/`roach`, `bedbug`) and prevented naive `+s` nonsense plurals like `evicteds` or `moldys` (`H3`).
  - `apps/api/src/services/search-snippets.ts`: Dropped `context.retrievalQuery` from snippet target scans (`L3`), weighted whole-word matches above substring hits in `chooseSnippetForTargets`, and snapped snippet windows and layered truncations to word boundaries with ellipses (`H10`).
  - `apps/web/src/app/search/text-cleanup.ts`: Hardened `repairQuerySpacing` and `repairSuspiciousIntraWordSpacing` so normal prose (`a new roof`, `a leak in the`, `I did not go`, `Exhibit B was not seen`, `he at least`) is never merged while genuine OCR letter-spacing still repairs cleanly (`H10`).
  - `apps/web/src/app/search/highlighting.tsx` & `apps/web/src/app/search/page.tsx`: Expanded `HIGHLIGHT_STOPWORDS` to exclude question scaffolding, retained 3-letter domain tokens, wired `searchIrregularTokenVariants` + plural singularization into highlighting, and replaced the hardcoded `CONCLUSIONS OF LAW` card eyebrow with the actual `friendlySectionLabel(...)` (`H2`, `H10`, `L2`).
- **Tests**: Added `apps/api/tests/search-tokens-morphology-snippets-behavior.test.mjs` and `apps/web/tests/text-cleanup-and-highlight-behavior.test.mjs`.

## Fix 7 — Structured Filter Accuracy & Pagination Consistency (`H7`, `H8`, `H9`, `M5`, `M6`, `M7`)
- **What changed**:
  - `apps/api/src/services/judges.ts` & `apps/api/src/services/search-filter-policy.ts`: Added `judgeSqlMatchValues` so judge SQL filtering matches canonical names alongside accent-stripped (`Rene Juarez`), middle-initial-less (`Deborah Lim`, `Erin Katayama`, `Michael Berg`), and honorific (`Judge ...`) stored forms (`H7`).
  - `apps/api/src/services/search-scope-repository.ts`: Passed `{ includeGenericDhsFamilyAlias: false }` to `directIndexCodeMatchValuesForRequestedCode` so `hasAnyExactIndexCodeCoverage` uses the exact same alias semantics as `buildSearchScope` (`H8`), while preserving the strict unknown-code filter contract.
  - `apps/api/src/services/search-pipeline.ts`: Raised single-DB `diversify` and `applyLowSignalStructuralGuard` caps from `pageWindow` (40) to `searchSessionPolicy.maxResults` (200) and expanded authority/supporting-fact fallback chunk hydration from `limit + offset + 10` (30) to 60 documents to remove the rank-31 snippet cliff (`H9`); restricted `relaxedLegacyPestParsed` so explicit `G44`/`G76` index-code filters are never silently stripped when exact corpus coverage exists (`M6`).
  - `apps/api/src/services/search-filter-policy.ts`: Tightened `decisionSeries` (`T`/`L`) SQL fallback on `d.title` to require a digit in position 2 (e.g., `T200123 ...`) so prose titles like `Tenant v. Landlord` or `Landlord Petition` are not misclassified (`M5`); included `chunk_type` in `activeStructuredFilterKinds` (`M7`).
  - `apps/api/src/services/search-candidates.ts`: Kept `applyLowSignalStructuralGuard` signature compatible with `retrieval-search-queryability-gate.test.mjs` while preserving `documentScore`.
  - Updated `apps/api/tests/fixtures/search-boundary-parity.json` to reflect the verified `C4/H1/H10/M5` ranking, word-boundary snippet, and series-SQL fixes.
- **Tests**: Added `apps/api/tests/search-filters-audit-behavior.test.mjs`.

## Fix 8 — Assistant Follow-Up Ordinal & Pronoun Resolution (`C6`, `H11`)
- **What changed**:
  - `apps/api/src/services/assistant-retrieval-plan.ts`:
    - Required explicit ordinal suffixes (`1st`–`8th`) or ordinal words (`first`–`eighth`, `last`) before `case`/`decision`/`example`/`one`, keeping bare digits only for `case 2`/`decision #3`/`#2`, so cardinal quantity queries like `Show me 2 cases about mold` or `Give me 3 examples` run as standalone searches (`C6`).
    - Distinguished standalone hypothetical/general questions and in-sentence antecedents (`When tenants report mold, how does the Board compensate them?`, `What happens if a landlord ignores a leak and refuses to fix it?`, `Can a landlord pass through a bond if it wasn't on the lease?`) from genuine contextual follow-ups (`What did it hold?`, `Compare them`, `this decision`), preventing unrelated turns from being blocked or pinned to prior decisions (`H11`).
- **Tests**: Added `apps/api/tests/assistant-followup-scope-audit-behavior.test.mjs` and verified across all 20 `assistant-*.test.mjs` suites.

## Fix 9 — Assistant Grounding, Deterministic Fallthrough & UI/API Reliability (`H12`, `H13`, `H14`, `M10`, `M12`)
- **What changed**:
  - `apps/api/src/services/assistant-evidence.ts`: Fixed `negative()` so `Case No.` / `Unit No.` / `No. 3` do not trigger false `possible_contradiction` rejections; normalized numeric matching across currency decimals (`$50` ↔ `$50.00`), thousands commas (`$1,000.00` ↔ `$1000`), and parent section references (`37.9(a)(1)` → `37.9`); harmonized same-polarity outcome verb synonyms (`den`/`dis`/`rej` and `gra`/`awa`/`app`/`aut`) (`H12`).
  - `apps/api/src/services/assistant-chat.ts`: Preserved valid grounded multi-claim favorable LLM answers on `positiveRentExampleMatcher` queries instead of collapsing to 1 claim or wiping two-sentence rulings (`H13`); allowed `extensionConsiderations`, `timingIssue`, and `mixedExpenses` to fall through to `callAssistantModel` when narrow regex extraction returns 0 claims on non-empty grounded evidence (`H14`); moved `reserveComputeBudget(env, "llm")` inside `try/catch` so quota/budget errors degrade gracefully to `grounded(...)` (`M10`).
  - `apps/api/src/services/assistant-passages.ts`: Fixed cross-document metadata spread (`leadByDocument.get(row.documentId)`) in refund passage hydration (`H14`).
  - `apps/api/src/assistant-portal.ts`: Raised chat body size limit from 48 KB to 128 KB to match `routes/assistant-chat.ts` (`M10`).
  - `apps/api/src/services/assistant-decision-reader.ts`: Added `id` attributes from `p.anchor` on rendered paragraphs and an explicit truncation notice when decisions exceed 120 paragraphs (`M10`).
  - `apps/api/src/services/case-assistant.ts`: Passed the full `index_codes` array into search filters and emitted rules/ordinance overlap reasons only when the user actually supplied rules/ordinance filters (`M12`).
  - `apps/web/src/app/case-assistant/page.tsx`, `assistant-answer.tsx`, `apps/web/src/lib/api.ts`: Preserved `#paragraphAnchor` on protected decision links, rendered actual `sectionLabel` + `matchedPassage` fallback + unique keys on citation cards, handled multi-paragraph claims cleanly in `AssistantAnswer`, and added a 55 s `AbortController` timeout safeguard on `runAssistantChat` (`M10`). Note: `assistant-live-store.ts` intentionally keeps `status === 'unavailable'` after quota failures until explicit retry, per existing `assistant-live-store.test.mjs` contract.
- **Tests**: Added `apps/api/tests/assistant-grounding-audit-behavior.test.mjs` and verified across all `assistant-*.test.mjs`, `case-assistant.test.mjs`, `test:web`, `typecheck`, and `lint`.

## Fix 10 — Uploads, Intake, Auth Recovery & Forward-Only Parser Hardening (`C7`, `H15`, `H16`, `H17`, `M11`, `H5`)
- **What changed**:
  - `apps/api/src/corpus-upload-gateway.ts`: Scoped the `UPLOADS_ENABLED !== 'true'` pause check to new uploads (`POST /ingest/decision-upload` and `GET /ingest/upload-key`) so operators can still inspect, download, approve, and export existing private drafts while uploads are paused (`C7`); wired `dashboardHrefForGateway` and `GET /dashboard` redirect so `"Back to Beedle AI"` resolves cleanly without 404ing (`H15`).
  - `apps/api/src/corpus-upload-page.ts`: Accepted `backHref` and added `readJsonSafe` so non-JSON 502/503 proxy pages never surface raw `SyntaxError` messages (`H15`, `M11`).
  - `apps/api/src/corpus-upload-batch-client.ts`: Released `row.slot = null` and reset row state to `'queued'` on `400`/`413`/`415`/`422` validation rejections so operators can edit metadata inline and resubmit (`H16`); marked required fields with `required`, added `readJsonSafe`, and passed `hasIncomplete` to `announce(...)` at batch completion (`M11`).
  - `apps/api/src/corpus-upload-intake.ts`: Verified partition storage capacity via `intakeEnvironment` (memoized per shard) inside `GET /ingest/upload-key` so full shards are not allocated (`M11`).
  - `apps/web/src/lib/api.ts`: Detected opaque redirects (`response.type === "opaqueredirect"` or `status === 0` under `redirect: "manual"`) in `fetchJson` and classified them as `ApiError(403, "Operator access required")` so Cloudflare Access session expiry triggers the session recovery flow (`H17`).
  - `apps/api/src/services/parser.ts`: Anchored `expandEmbeddedHeadings` to whole-word + standalone heading boundaries with single-word continuation guards (forward-only for newly ingested/reprocessed documents; zero schema/corpus downtime) so words/phrases like `ORDERED`, `WORK ORDER`, `RENT STABILIZATION ORDINANCE`, and `RULES AND REGULATIONS` are never split (`H5`).
- **Tests**: Added `apps/api/tests/upload-and-parser-audit-behavior.test.mjs`.

## Deferred Offline/Schema Items (Explicitly Not Changed Here)
Per the zero-downtime constraint (no D1 schema migrations and no offline re-ingestion/re-embedding of the 14,000+ corpus):
- Full FTS5 Porter-stemmer table rebuild (`H3` full stemming — mitigated immediately with zero-downtime legal/domain morphological expansion in Fix 6).
- Retroactive re-chunking/re-embedding of existing 14,000+ decisions (`H5` retroactive cleanup / `H6` chunking & embedding quality — forward-only parser hardening landed in Fix 10).
- Schema/index DDL changes (`M4` / `M2` full corpus re-tokenization).

## Fix 11 — Adversarial Review Remediation (Codex & Claude Findings)
Addressed every blocking and edge-case finding reported by independent Codex and Claude reviews of `c6570a2`:
- **Assistant Grounding (Codex P1 #1/#2/#3, Claude B1/B2)**:
  - `apps/api/src/services/assistant-evidence.ts`: Restored strict full-evidence polarity checking (`negative(claim.text) !== negative(quotes)`) and removed blanket outcome-verb equivalence (`den`/`dis`/`rej` and `gra`/`awa`/`app`/`aut`) so neutral companion quotes cannot reverse a negated obligation and procedural dismissals/authorizations cannot be rewritten as merits denials/awards. Retained the verified `Case No.`/`Unit No.` guard and numeric/subsection equivalence (`$1,000.00` ↔ `$1000`, `37.9(a)(1)` → `37.9`).
  - `apps/api/src/services/assistant-chat.ts` & `apps/api/src/services/assistant-comparison.ts`: Removed the `llmHasGroundedPositiveExamples` bypass so `positiveRentExampleMatcher` always enforces on-topic cause and own-ruling disposition checks; updated `completeAssistantComparison` to retain all distinct verified claims that pass those per-claim checks rather than collapsing valid multi-case positive examples to one.
- **Assistant Follow-Up Routing (Codex P2 #8, Claude H11)**:
  - `apps/api/src/services/assistant-retrieval-plan.ts`: Restored standalone numeric selections (`2`, `What about 2?`, `What about 3?`) while keeping cardinal quantities (`Show me 2 cases about mold`) standalone; tightened `impersonalIt` so short contextual follow-ups (`Is it valid?`, `Did the landlord ever fix it?`, `Did the tenant pay it?`) keep the active decision.
- **D1 Bound Parameters & Monotonic Judge Filters (Codex P1 #4, P2 #7, Claude D1 params & `T-190001`)**:
  - `apps/api/src/services/search-filter-policy.ts`: Bound multi-alias judge sets via a single JSON array (`IN (SELECT lower(value) FROM json_each(?))`) with `includeHonorifics: true` at all selection sizes, keeping double-bound worst-case queries well below D1's 100-bind limit and ensuring adding a 5th judge never drops earlier honorific matches; allowed hyphenated `T-190001`/`L-200123` title prefixes in `decisionSeries`.
- **Search Recall, Partition Independence & Low-Signal Cap (Claude B3/B4/B5/H9/M12, Codex P2 #10)**:
  - `apps/api/src/services/search-text.ts` & `apps/web/src/app/search/highlighting.tsx`: Replaced blanket `length >= 3` admission with curated `SHORT_DOMAIN_TOKENS` so generic 3-letter filler (`you`, `get`, `new`, `any`, `all`, `due`) cannot displace real query terms.
  - `packages/shared/src/search-concepts.ts`: Separated `uninhabitable` and `habitable` (`uninhabitable: ["habitability"]`, `habitable: ["habitability"]`) so searching `uninhabitable` never highlights `The unit was habitable`.
  - `apps/api/src/services/search-candidates.ts`: Emitted partition-independent `baseDocScore` (before cohort-relative shard penalties) as `documentScore` for fair 32-partition merging; capped `applyLowSignalStructuralGuard` at `Math.min(8, maxLowSignalInTop)` so page 1 never admits more than 8 low-signal caption rows at limit 200.
  - `apps/api/src/services/search-query-plan.ts`: Tightened `COMPETING_LEGAL_TOPIC_PATTERN` to distinct legal/procedural categories so single-issue curated queries (`unable to work from home due to construction noise`, `barking dog noise`, `leaking windows`, `porch leak hazard`) retain their curated expansions.
  - `apps/api/src/services/search-fts.ts`: Anchored the remaining alternation regex on line 1030.
  - `apps/api/src/services/case-assistant.ts`: Passed `indexCodeOperator: "or"` when multiple index codes are supplied.
- **Upload Batch UX, Gateway Config & Parser Headings (Codex P2 #5/#6/#9, Claude H5)**:
  - `apps/api/src/corpus-upload-batch-client.ts`: Replaced blocking native `input.required` with `aria-required="true"` so one incomplete row never blocks ready files in the batch; retained `row.slot` when a 4xx response body cannot be parsed as a confirmed JSON rejection.
  - `apps/api/src/corpus-upload-gateway.ts`: Removed the hardcoded `workers.dev` origin fallback in favor of `env.APP_SITE_ORIGIN`.
  - `apps/api/src/services/parser.ts`: Recovered colon-delimited (`ORDER: ...`) and DOCX run-merged headings (`...2019 CONCLUSIONS OF LAW ...`, `...per month ORDER ...`) while keeping `ORDERED`, `WORK ORDER`, `RENT STABILIZATION ORDINANCE`, and `RULES AND REGULATIONS` intact.
- **Parity Fixture Justification (Claude B6)**:
  - Updated `apps/api/tests/search-boundary-behavior.test.mjs` header comment and `apps/api/tests/fixtures/search-boundary-parity.json`: all snippet diffs fix prior mid-word truncations (`d an unlawful detainer`, `ner. The owner`, `quiet enjoyme`), and score diffs reflect `C4/H1` lexical normalization (increasing separation on exact `repair notice`, `owner move in`, and `mold` matches).
- **Tests**: Added regression assertions for every Codex and Claude reproducer across `assistant-grounding-audit-behavior.test.mjs`, `assistant-followup-scope-audit-behavior.test.mjs`, `search-filters-audit-behavior.test.mjs`, `search-tokens-morphology-snippets-behavior.test.mjs`, `search-multi-concept-behavior.test.mjs`, `search-docscore-and-scoring-cache-behavior.test.mjs`, and `upload-and-parser-audit-behavior.test.mjs`.

## Fix 12 — Hot-Loop `scoreRow` CPU Optimization (Claude Perf Note)
- **What changed**:
  - `apps/api/src/services/search-types.ts`, `search-query-analysis.ts`, `search-ranking.ts`: Memoized `queryLexicalTokens` and `queryLexicalSubsetOfRetrieval` once per search in `buildQueryDerivedContext`, passed precomputed `terms: queryDerived.queryLexicalTokens` into `userLexical`, and short-circuited zero-hit expanded rows when `lexical === 0` and the exact query does not appear in the row — keeping ranking output 100% identical while eliminating redundant per-row tokenization and zero-hit double-scoring.

## Fix 13 — Second Codex Re-Review Remediation (3 P1s + 4 P2s)
Addressed every remaining blocker and edge-case finding reported in Codex's re-review of `6798782`:
- **P1 #1 (Legal provision becoming currency)** — `apps/api/src/services/assistant-evidence.ts`: Separated `sourceCurrencies` (`$amount` / `amount dollars` from quotes only) from `sourceNumbers` and `sourceProvisionBases` (base sections like `6.10` from `Rule 6.10(a)(1)`), so a legal provision can never authorize a monetary award (`$6.10` or `6.10 dollars`) while preserving currency equivalence (`$50.00` ↔ `$50`, `$1,000.00` ↔ `$1000`).
- **P1 #2 (Unrelated sentence negation flipping obligation)** — `apps/api/src/services/assistant-evidence.ts`: Replaced whole-quote polarity comparison with clause/sentence-level polarity alignment (`splitPolarityClauses` + `polarityTopicWords`), requiring each claim clause's polarity to match the highest-overlapping quote clause(s) (and rejecting ambiguous ties) so an unrelated negative sentence (`"The tenant did not attend the hearing."`) cannot flip `"The landlord was required to refund the tenant."` into `"not required"`.
- **P1 #3 (`fetchChunksByIds` D1 100-bind ceiling)** — `apps/api/src/services/search-fts.ts`: Switched `fetchChunksByIds` from N-placeholder `IN (?, ?, ...)` binds to `FROM json_each(?) AS ids` (1 bind per arm, matching `fetchChunksByDocumentIds`), keeping the exact J5 + 4-judge + rule + ordinance + fileType + date query at 72 binds regardless of batch size (1–80 IDs) and splitting arms cleanly when `params.length * 2 + 2 > 98` so active `retrieval_search_chunks` are never silently dropped.
- **P2 #1 (Ambiguous JSON 4xx clearing upload slot)** — `apps/api/src/routes/ingest.ts` & `apps/api/src/corpus-upload-batch-client.ts`: Stamped `code: "pre_admission_rejected"` on confirmed pre-admission 400/413/415 rejections in `handleMultipartUpload`, and required `result.code === 'pre_admission_rejected'` before releasing `row.slot` so ambiguous JSON 4xx responses (e.g. `422 { error: "Unable to determine the outcome" }`) retain the receipt key for reconciliation.
- **P2 #2 (Global 8-caption cap across merged shards & short pages)** — `apps/api/src/services/search-candidates.ts` & `apps/api/src/services/search-partitions.ts`: Capped low-signal caption rows at 8 without backfilling overflow captions onto short substantive pages in `applyLowSignalStructuralGuard`, and enforced the same 8-caption diversity cap globally in `mergePartitionSearchResults` after multi-shard sorting.
- **P2 #3 (Filler-only 3-letter queries)** — `packages/shared/src/search-concepts.ts`, `packages/shared/src/index.ts`, `apps/api/src/services/search-text.ts`, `apps/web/src/app/search/highlighting.tsx`: Shared `SHORT_SEARCH_DOMAIN_TOKENS` and `SHORT_SEARCH_FILLER_TOKENS` from `@beedle/shared` and excluded filler tokens (`you`, `get`, `new`, `any`, `all`, `due`, etc.) even on filler-only queries across both API lexical scoring and web highlighting.
- **P2 #4 (Omitted `APP_SITE_ORIGIN` Back link)** — `apps/api/src/corpus-upload-gateway.ts` & `apps/api/src/corpus-upload-page.ts`: Omitted the `Back to Beedle AI` link whenever `APP_SITE_ORIGIN` is unavailable instead of rendering a 404 `/dashboard` link.
- **Tests**: Added direct regression assertions for all 3 P1s and all 4 P2s across `assistant-grounding-audit-behavior.test.mjs`, `search-filters-audit-behavior.test.mjs`, `search-docscore-and-scoring-cache-behavior.test.mjs`, `search-tokens-morphology-snippets-behavior.test.mjs`, `upload-and-parser-audit-behavior.test.mjs`, and `apps/web/tests/text-cleanup-and-highlight-behavior.test.mjs`.

## Fix 14 — Final Codex Review Remediation (3 P1s + 3 P2s)
Closed all 6 findings reported against `b35b6ca`:
- **P1 #1 & P2 #1 (No-comma/elliptical clause polarity & verbatim multi-amount preservation)** — `apps/api/src/services/assistant-evidence.ts`: Extended `splitPolarityClauses` to split independent verb/negation clauses across comma-less `and` (`"...refund the tenant and the tenant did not attend..."`) and elliptical contrastive clauses (`"...refund the tenant, but did not."`), preferred exact normalized clause matches, and included normalized currency/number tokens in `polarityTopicTokens` so verbatim `"The owner was not required to refund $200."` citing both `$100`/`$200` sentences passes while reversed obligations reject.
- **P1 #2 (Full currency parsing & integer-cents normalization)** — `apps/api/src/services/assistant-evidence.ts`: Parsed `USD`/`US$`/leading-decimal `$.50`/`cents` before plain numbers, normalized all monetary values to exact integer cents (`$2.5` ↔ `$2.50`, `$.50` ↔ `50 cents`), and rejected malformed/unmatched currency mentions before plain-number fallback so `Rule 6.10` cannot authorize `USD 6.10` and `after 50 days` cannot authorize `$.50`.
- **P1 #3 (Swapped remedy/beneficiary amounts)** — `apps/api/src/services/assistant-evidence.ts`: Added `currencyMentionContexts` binding each claimed amount to its local remedy/beneficiary tokens and directional prepositions (`from`/`to`) whenever evidence contains 2+ distinct amounts, rejecting swapped figures (`$500 tenant refund and $100 owner credit` from `$100 tenant refund and $500 owner credit`).
- **P2 #2 (Silent partial reads on `retrieval_search_chunks` failure)** — `apps/api/src/services/search-fts.ts`: Restricted `fetchChunksByIds` `document_chunks`-only fallback strictly to `no such table: retrieval_search_chunks`, propagating all other read errors in both the combined `UNION ALL` and split-arm branches.
- **P2 #3 (Post-admission 400 stamped `pre_admission_rejected`)** — `apps/api/src/routes/ingest.ts`: Tracked `enteredUpload` in `handleMultipartUpload` so `code: "pre_admission_rejected"` is only attached to failures before `upload()` is invoked, preserving `row.slot` and `Check receipt` when an admitted upload fails after receipt creation (e.g., exceeding the private intake indexing budget).

## Fix 15 — Final Codex P1/P2/P3 Closure
Closed all 5 remaining items reported against `7ec7b17`:
- **P1 #1 (Shared negation across coordinated `and`)** — `apps/api/src/services/assistant-evidence.ts`: Restricted `and` clause splitting in `splitPolarityClauses` to clauses where the right side starts with an explicit independent subject (`clauseSubjectStart`) AND carries a finite verb (`finiteClauseVerb`), keeping shared governing negations (`"The landlord was not required to repair the premises and refund the tenant's filing fee."`) intact.
- **P1 #2 (Requested vs awarded amounts & payer/payee reversals)** — `apps/api/src/services/assistant-evidence.ts`: Retained governing action/actor words (`board`, `sought`, `awarded`, `ordered`, etc.) in `amountContextTokens` while inheriting the sentence's leading verb prefix ONLY for verb-less coordinated tails (`"The Board ordered a $100 tenant refund and a $500 owner credit"`), extracted ordered payer→payee role signatures (`extractPartyDirection`), and rejected empty or tied associations (`cm.tokens.size === 0 || sameBest === 0 || otherBest >= sameBest`) so `"The tenant sought $500, but the Board awarded $100"` rejects `"The Board awarded $500"` and payer/payee reversals reject.
- **P1 #3 (Currency magnitude scale words)** — `apps/api/src/services/assistant-evidence.ts`: Extended `currencyPattern` and `parseCurrencyToCents` to parse scale words/suffixes (`hundred`, `thousand`, `million`, `billion`, `trillion`, `k`, `m`/`mn`, `b`/`bn`, `t`) into exact integer cents, rejecting both inflation (`$1` → `$1 million`) and deflation (`$1 million` → `$1`).
- **P2 (Pre-reservation source validation vs post-reservation receipt recovery)** — `apps/api/src/lib/http.ts`, `apps/api/src/services/ingest.ts`, `apps/api/src/routes/ingest.ts`, `apps/api/src/corpus-upload-intake.ts`: Added `markPreAdmissionError` / `isPreAdmissionError` around all validation strictly preceding `beginIngestion(...)` (including `detectSourceFormat` on whitespace-only Markdown), while keeping post-reservation errors (such as the 2,301-paragraph indexing-budget rejection) free of `pre_admission_rejected` so `row.slot` and `Check receipt` stay intact.
- **P3 (Exact SQLite table identifier for legacy fallback)** — `apps/api/src/services/search-fts.ts`: Anchored `isMissingRetrievalChunksTableError` so prefix-matching table names like `retrieval_search_chunks_archive` propagate instead of triggering legacy fallback.

## Fix 16 — Final Assistant Grounding Polish (3 P1s + 1 P2 in `assistant-evidence.ts`)
Closed all 4 remaining Assistant grounding items reported against `223c86f`:
- **P1 #1 (Any subject phrase before finite verb in `and` splits)** — `apps/api/src/services/assistant-evidence.ts`: Replaced the hardcoded `clauseSubjectStart` noun whitelist with a general subject-before-finite-verb check (`firstFinite.index > 0 && !nonSubjectClauseStart.test(subjectPrefix)`), so `"counsel"`, proper names (`"Smith"`, `"Mr. Smith"`), and `"the witness"` all split cleanly while coordinated VPs (`"not required to repair ... and refund ..."`) remain unified.
- **P1 #2 (Single-amount payer/payee direction check)** — `apps/api/src/services/assistant-evidence.ts`: Added `extractExplicitTransferDirection` (covering active, passive, and prepositional transfers) and enforced it on every claim clause regardless of whether evidence has 0, 1, or 2+ monetary amounts, rejecting `"The tenant shall pay the landlord $100"` from `"The landlord shall pay the tenant $100"`.
- **P1 #3 (Compact trailing-unit scales & word-spelled currencies)** — `apps/api/src/services/assistant-evidence.ts`: Extended `currencyPattern` to accept compact scales before trailing currency units (`1M USD`, `1k dollars`), added `spelledCurrencyPattern` + `parseSpelledCurrencyToCents` (`"one million dollar refund"`, `"a million-dollar refund"`), and failed closed on unparsed monetary expressions not appearing verbatim in `quotes` while keeping `$1.5 million` ↔ `$1,500,000` passing.
- **P2 (Verb inheritance without overwriting coordinated payer/payee)** — `apps/api/src/services/assistant-evidence.ts`: Restricted leading governing-verb inheritance in `currencyMentionContexts` to the governing subject+verb (`"The Board ordered"`), never copying the first payment's parties onto the second payment in `"The Board ordered the owner to pay the tenant $100 and the tenant to pay the owner $500."`.

## Fix 17 — Assistant Grounding: Word-Level Claim Alignment, Qualifier & Attribution Checks, Regression Gate
Source: independent review of `fdbbb9e` (2026-12-10). It measured the verifier on real quotable sentences and found that the clause heuristics added in Fixes 13–16 compare bags of words, which (a) rejected sentences copied word for word from a source holding two or more amounts, (b) rejected every "is liable to … in the sum of" → "owes" restatement, and (c) still accepted whole families of wrong claims that are not amount or polarity problems (swapped parties, testimony or a condition stated as fact, antonyms, dropped exceptions). No D1 migration, reindex or corpus change is involved.

**What changed**
- **New `apps/api/src/services/assistant-claim-alignment.ts`** — lines each claim sentence up against the sentences of the quotations it cites (weighted longest common subsequence, up to four aligned stretches) and classifies it:
  - `anchored`: a restatement with only meaning-preserving edits (citation lead, dropped parenthetical or trailing detail, tense, listed synonyms such as "is liable to" → "owes"). The clause-polarity, transfer-direction, amount-binding, bare-number and outcome heuristics are skipped for that sentence, because every word, number and party has been matched to its place in the source.
  - `violation`: an edit that changes the meaning. Reported as `possible_contradiction` (negation added or dropped, antonym or negative prefix, swapped parties, order ↔ permission, "without" ↔ "with"), `unmatched_number_or_provision` (amounts exchanged, "by" ↔ "to" ↔ "from" before an amount, a changed count or date, "is reduced by $X" restated as "is $X"), the new `qualifier_not_preserved` (a dropped "testified/alleged/argued that", "if/unless/subject to", "except …", "less …", or the period a negative finding covers), or `claim_not_related_to_quotes` (a sentence that names one cited decision and restates another).
  - `free`: a real paraphrase. The existing checks decide, exactly as before.
- **`apps/api/src/services/assistant-evidence.ts`** — calls the aligner per sentence (and per half of "In A, …, while in B …"), runs the older heuristics only on non-anchored text, and throws an alignment violation after them so existing reasons keep precedence. Also: `not`/`failed to … that A and B` keeps both conjuncts under the negation; "because" and ", so" split clauses; a fresh auxiliary or past-tense verb after "and" starts its own clause; "Appeal No. AT…" and "no later than" are not negations; "in no case" is not a generalization about decisions; transfer direction masks the amount (its own comma and period no longer hide the payee), reads "liable to", "entitled to … from" and master tenant/subtenant, treats owner = landlord, and no longer compares petitioner/respondent with landlord/tenant; a case or appeal number in a claim must belong to a cited decision or one of its quotations.
- **`apps/api/src/lib/telemetry.ts`** — `qualifier_not_preserved` added to the reason allowlist.
- **`apps/api/src/services/assistant-chat.ts`** — the model is now told what the verifier enforces: say who said it when a quotation reports testimony, an allegation, an argument or a request, and keep any condition or exception.

**Regression gate (new tests)**
- `apps/api/tests/fixtures/assistant-grounding-cases.json` — 109 labeled claims (54 faithful, 55 wrong) over synthetic sentences in the register of the decisions (no party names or addresses; case numbers, dates and amounts invented). Each case records `ideal` and the verifier's current `expect`.
- `apps/api/tests/assistant-grounding-eval-behavior.test.mjs` — asserts every recorded verdict and reason, the two gate numbers, the exact list of known gaps, that every source sentence restated verbatim (with and without its "In <citation>," lead) is accepted, and that every mechanical rewrite of the fixture sentences is judged correctly.
- `apps/api/tests/assistant-claim-alignment-behavior.test.mjs` — unit tests of the aligner (anchored / violation / free, lead handling, two-decision sentences, degenerate input).
- `apps/api/tests/assistant-grounding-corpus-behavior.test.mjs` + `tests/helpers/assistant-grounding-generators.mjs` — the corpus-scale run, skipped unless a snapshot is named: `ASSISTANT_GROUNDING_CORPUS=/abs/partition-02.sqlite node --test tests/assistant-grounding-corpus-behavior.test.mjs` (`ASSISTANT_GROUNDING_CORPUS_LIMIT=0` for every sentence). It rewrites each quotable sentence nine faithful and eleven wrong ways and enforces a floor or ceiling per family.
- Rule for future verifier changes: neither gate number may fall. A change that fixes a known gap updates `expect` in the fixture and raises the floor in the same commit.

**Measured** (verifier only; `main` = `17ed070`, before = `fdbbb9e`)

| Labeled fixture (109 claims) | `main` | before | after |
|---|---|---|---|
| Faithful claims accepted | 45/54 | 33/54 | **51/54** |
| Wrong claims rejected | 19/55 | 21/55 | **54/55** |

| Verbatim self-check, partition 02 (8,996 quotable sentences from ORDER / CONCLUSIONS / DECISION) | `main` | before | after |
|---|---|---|---|
| All sentences accepted | 98.8% | 95.4% | **99.6%** |
| Sentences with a dollar amount (1,465) | 94.6% | 73.3% | **99.5%** |
| Sentences with two or more amounts (577) | 99.7% | 45.6% | **99.8%** |

Corpus run, share of rewrites **accepted**, before → after. Tuning set = partition 02 (22,993 sentences); held-out = partitions 24 + 30 (46,261 sentences), never used while writing the rules. Partition 03 (4,000 sampled sentences, also never used) passes every bound.

| Faithful rewrite (should be accepted) | Tuning | Held-out |
|---|---|---|
| Verbatim | 94.8% → 99.1% | 94.7% → 99.0% |
| Verbatim with "In <citation>," lead | 94.8% → 99.2% | 94.7% → 99.1% |
| Parentheticals dropped | 84.7% → 98.0% | 84.2% → 98.4% |
| Trailing detail dropped | 96.2% → 99.4% | 96.5% → 99.5% |
| "is liable to … in the sum of" → "owes" | 0.0% → 97.9% | 5.2% → 100.0% |
| Leading connective dropped | 86.7% → 100.0% | 84.8% → 99.8% |
| Two ", and" clauses reordered | 89.3% → 86.5% | 90.3% → 85.7% |
| One amount phrase dropped | 65.7% → 97.9% | 58.8% → 98.8% |
| "is" → "was" | 94.6% → 99.7% | 94.0% → 99.6% |

| Wrong rewrite (should be rejected) | Tuning | Held-out |
|---|---|---|
| Two amounts exchanged | 0.0% → 0.0% | 0.0% → 0.1% |
| Tenant ↔ landlord | 82.7% → 0.0% | 83.8% → 0.2% |
| Negation added or removed | 6.6% → 0.0% | 6.3% → 0.0% |
| Testimony stated as fact | 98.6% → 0.8% | 98.1% → 0.8% |
| "If X, …" stated as "X." | 75.9% → 0.0% | 77.2% → 0.6% |
| Unproven allegation stated as fact | 0.0% → 0.0% | 4.3% → 0.0% |
| Antonym ("timely" ↔ "untimely", "granted" ↔ "denied") | 78.7% → 0.0% | 76.2% → 0.0% |
| Invented amount | 0.0% → 0.0% | 0.0% → 0.0% |
| Amount spliced onto another amount's words | 0.0% → 0.2% | 0.0% → 0.1% |
| "by" ↔ "to" ↔ "from" before an amount | 21.9% → 0.0% | 23.8% → 0.0% |
| Trailing exception or proviso dropped | 96.6% → 2.8% | 95.9% → 3.1% |

**Known limits (recorded, not fixed here)**
- The four known gaps in the fixture: `F07` (a monthly value and a total read out of "($56.00 x 15.25 mos. = $854.00)"), `F47` ("may not … without approval" restated as "may … only with approval"), `F54` (only the resulting rent stated from "increased from $X to $Y") are faithful and still rejected; `A30` (words cut from the middle so a relative clause's verb gets a new subject, with no party at the cut) is wrong and still accepted. The first three fail closed.
- A free paraphrase of a clause with several amounts still falls to the older tie rule (`otherBest >= sameBest`) and fails closed. Near-verbatim and phrase-dropping restatements no longer reach it.
- Reordered clauses are accepted slightly less often than before (about 86% vs 90%), mostly because an attribution's reach across ", and" is ambiguous after the reorder and the claim is rejected.
- A period or place dropped under a negation is only caught for before/after/until/since/during/prior/through/beyond.
- A sentence credited to the wrong cited decision is caught when it follows the other decision's sentence closely (80% of its content words) and shares under half with the named one; looser cross-decision paraphrases are not.
- The wrong rewrites still accepted are mostly of two kinds: the rewrite kept a second reporting word ("the landlord believed that …"), so the claim is still attributed and arguably not wrong; or it dropped the last proviso of a long boilerplate provision.
- Not measured: real model output. The local environment has no model binding, so the effect of the new prompt sentence and the live acceptance rate must be read from the `qualifier_not_preserved` and other rejection reasons in preview telemetry.

**Verification**: `pnpm test:behavior` 1,016 passed / 1 skipped (the corpus run) / 0 failed; `pnpm test:source` 87/87; `test:utils` 38/38; `test:contracts` 4/4; `typecheck`, `test:integration:types`, `types:check` and `lint` clean.

## Fix 18 — Display Text Cleanup No Longer Glues Words Together (Possessives, Abbreviations, Designators)
Reported in the 2026-12-10 review as "landlord’sposition", "tenant’srepair", "building’sentryway" in every snippet and in the decision reader (also on `main`). Measuring `repairDisplayText` against real chunk text showed the problem was wider than possessives, and that the repair had nothing genuine to repair.

**Measured before** (seven local partition snapshots, 101,903 chunks, no search term)
- 29,605 chunks (29%) were altered, 44,734 merges in all. 42,490 (95%) were possessives ("the tenant’s base" → "tenant’sbase", "the landlord’s petition" → "landlord’spetition"). The rest: "PG&E bill" → "PG&Ebill", "O&M increase" → "O&Mincrease", "Proposition H until" → "Proposition Huntil", "Exhibit E depicts" → "Exhibit Edepicts", "garage C shall" → "garage Cshall", "($50.00 x approximately" → "xapproximately", "“[n]o apparent" → "[n]oapparent".
- Correct repairs found in the complete lists for six partitions: none. The corpus holds almost no letter-split words: 23 runs of two or more single letters in 58,662 chunks, all initials ("C R Reichel", "J C Penny") or dropped letters ("I f the", "t o the").
- With a search term the repair made a second kind of wrong merge: two real words that concatenate into the term. 89 typical terms over 6,000 chunks gave 83 merges, all wrong ("the landlord may pass through 100%" → "may passthrough 100%", "stated in Form II" → "inForm", "where in his unit" → "wherein"). For 50 frequent words across 58,662 chunks there are 3 genuine splits ("substantia l" twice, "tenant s" once) against 777 "pass through".

**What changed** — `apps/web/src/app/search/text-cleanup.ts`
- `repairSuspiciousIntraWordSpacing` now rejoins only a run of single letters ("m o l d", "t h e", "D E C I S I O N"): at least four letters (three for the/and/not/was/are/for), ordinary or all-capital case, not directly after or before a letter, digit, apostrophe, `&`, `/`, `#` or `-`. Capitals in a short run or in alphabetical order ("A B C D E") are treated as a list of exhibit or unit letters. A lone letter beside a word is never merged.
- `repairQuerySpacing` rejoins a search term only when at most one of its pieces is longer than a letter ("P etitioner", "m o ld", "substantia l"), never after an apostrophe, and never for "a"/"I" beside a word ("a gain", "a rise").
- The hand-kept `COMMON_SHORT_WORDS` list (170 words) is gone; neither rule needs it.

**Measured after**: all nine local snapshots (132,035 chunks), no search term: 5 chunks altered, all binary extraction residue. With the 89 terms over two 6,000-chunk samples: 0 merges.

**Tests**: `apps/web/tests/text-cleanup-and-highlight-behavior.test.mjs` gains a case covering possessives (curly and straight), contractions, `PG&E`/`O&M`, `Proposition H`, exhibit/unit/schedule letters, the multiplication sign, bracketed letters, initials, dropped letters, two-word phrases under a matching search term, and the genuine splits that are still repaired. `pnpm test:web` 65/65; web `tsc --noEmit` clean.

## Fix 19 — Search Results Return After "Back to search", a Reload or a Shared Link
Reported in the 2026-12-10 review: "Back to search" from a decision landed on "Ready to search." with the query filled in and no results. `/search?query=…` read the form state from the address but never ran the search, so a reload and a shared link lost the list as well (also on `main`). Result cards open a decision in a new tab, so the Back link there always starts a fresh page.

**What changed** — `apps/web/src/app/search/page.tsx`, `apps/web/src/app/globals.css`
- An address whose `query` is at least two characters runs the search once on load, with the filters the address carries. The page starts in the loading state for such an address, so "Ready to search." is never shown first.
- The form and the restore share one runner (`submitSearch`), so both go through the existing abort and stale-response guard. A failed restore shows the normal error and leaves the form usable.
- When the address names the decision the reader came from (`selectedDocumentId`) and it is in the restored list, the page scrolls back to that card. Only a restore scrolls; a search from the form does not.
- Result cards now have a scroll margin equal to the sticky summary bar's measured height (`--search-summary-height`, kept current by a `ResizeObserver`), so the returned card and the existing "Jump back to this result" link land below the bar instead of under it.

**Known limit**: the restore loads the first page. Decisions that were added with "Load more" are not loaded again; the original results tab still has them.

**Tests**
- `apps/web/tests/e2e/search-restore.spec.ts` (new, 2 browser tests): search → open the last result → "Back to search" shows the same number of results, marks and scrolls to the opened decision clear of the sticky bar; a reload of either tab keeps the list; a new search drops the old selection; a one-character query runs nothing; a failed restore shows the error and can be retried.
- `apps/web/tests/e2e/browse-matches.spec.ts`: no longer clicks Search after opening an address that already carries the query.
- `apps/web/tests/search-stale-response-source.test.mjs`: pins the wiring.
- Checked by hand against the local corpus at 1440 px and 375 px (returned card top 155 px vs bar bottom 121 px; 190 px vs 157 px).

**Verification**: `pnpm test:web` 66/66; web `tsc --noEmit` clean; Playwright (dev server) 20/21 on the search, browse, reader and critical-flow specs. The one failure, "system typography needs no external font requests", also fails before this change under `next dev`: the count of registered font faces includes the four `__nextjs-Geist` faces of Next's own development overlay. CI runs that suite against the Pages build, which has no overlay.

## Fix 20 — Assistant "Cited decisions" Lists Each Passage Once
Reported in the 2026-12-10 review: cited decisions showed the same passage twice. A saved response for "What rent reductions were awarded for mold?" on the local corpus repeated a passage in 4 of 6 retrieved decisions.

**Cause** — `assistantPassageMatches` (`apps/api/src/services/assistant-passages.ts`): for a question about an outcome it promotes the passage with the strongest disposition to `primaryAuthorityPassage`, and that passage may be the decision's supporting passage or one of its additional passages, which stays in its own slot as well. Evidence assembly is unaffected (it already keeps one entry per chunk); only the response's source lists carried the repeat, and the web page rendered every slot.

**What changed**
- `apps/api/src/services/assistant-chat.ts`: `shownAssistantPassages` builds the passages of each entry in `citations` and `retrievedSources`. The lead passage is kept as is; a supporting or additional passage whose excerpt is the lead's, or is contained in one already listed, is left out. Passage selection, quotes and the verifier are untouched.
- `apps/web/src/lib/citation-passages.ts` (new) and `apps/web/src/app/case-assistant/page.tsx`: the card renders `distinctCitedPassages(citation)`, so chats saved in the browser with the old response also show each excerpt once. Display order and labels are unchanged.

**Tests**
- `apps/api/tests/assistant-citation-passages-behavior.test.mjs` (new): an end-to-end chat over two synthetic decisions reproduces both repeats (lead = additional, lead = supporting) and fails on the previous code; a unit test covers distinct passages kept, spacing differences, containment, and the retrieved match standing in for a missing lead.
- `apps/web/tests/citation-passages.test.mjs` (new): order and labels, repeats in either role, containment in either order, empty passages, unique keys.
- By hand on the local corpus: the same question now returns 0 repeated passages (was 5 across the two lists), with the one distinct additional passage kept; a chat saved before the fix (2 stored, 1 distinct for four decisions) renders one passage per card.

**Verification**: API `test:behavior` 1,019 tests (1,018 pass, 1 optional corpus test skipped), `test:source` 87/87, `lint` and `typecheck` clean; web `test:web` 69/69, `tsc --noEmit` clean; Playwright (dev server) 30/31, the one failure being the development-overlay font count described under Fix 19.

## Fix 21 — Search Repeats Less Work per Request (Judge Names, Normalization, Per-Text Checks)
Track 1 item 3 of the 2026-12-10 review: "add the judge-inference cache and single-pass normalization". Results, scores, diagnostics and work-budget counters are unchanged; search does about 38% less computing outside the database on the local corpus.

**Measured first** (local harness, the 9 partition snapshots, CPU profile of four heavy queries)
- The whole-word check is already as fast as a plain substring search (0.67 against 0.65 ns per character), so the cost was the number of calls, not the matcher. One search ran the whole-phrase check 120,000 to 785,000 times for 23,000 to 84,000 distinct (term, text) pairs, and `phraseConceptCoverage` 23,000 to 59,000 times for 4,700 to 10,400 distinct inputs. `orderDecisionFirst` runs three times per search and `rowMatchesQueryGuard` twice per row, each time asking the same questions of the same passages.
- `normalize` was called mostly on text that an earlier call had already normalized: 99.0% of the normalized passage texts in the local corpus pass the one-scan check below.
- Judge-name inference read every passage in decision scope, 36 substring tests each, although a name is only shown on a result row.

**What changed**
- `apps/api/src/services/search-text.ts`: `normalize` returns its input when one scan shows the full normalization would return it unchanged (printable ASCII without capitals, Latin-1 punctuation, general punctuation, single inner spaces, no outer spaces). New `shareTextMemo` and `memoizedForText`: a memo owned by one request's derived query context and released with it, keyed by owner, kind, variant and text. Texts over 4,096 characters, and texts beyond 2,000,000 characters in total, are computed as before.
- `apps/api/src/services/search-query-analysis.ts`: `buildQueryDerivedContext` gives the context and its term arrays one shared memo.
- `apps/api/src/services/search-concepts.ts`, `search-evidence-policy.ts`, `search-candidates.ts`: `phraseConceptCoverage`, `exactMultiWordPhraseScore`, `issueSignalHitCount`, `sentenceFactualTokenMetrics`, `rowMatchesQueryGuard` and the housing-services boilerplate check answer a repeat from the memo. Each is memoized only on the call path where the precomputed arguments alone decide the result; every other call computes as before. Term variants for lexical scoring are normalized once per term (`normalizedPhraseConceptVariantsForToken`) instead of once per row.
- `apps/api/src/services/judges.ts`: `extractCanonicalJudgeNamesFromText` returns early when no judge surname stands as a word in the text, tested first on the text as written and then on the lookup key; the alias tests that remain run against one padded key. `canonicalizeJudgeName` keeps its last 1,024 answers for names up to 200 characters.
- `apps/api/src/services/search-evidence-policy.ts` and `search-pipeline.ts`: `inferDocumentJudgeNames` checks each distinct author once and is given only the passages of decisions that are in the results.
- `apps/api/src/services/search-indexed-lexical.ts`: each row field is case-folded once per call instead of once per term.

**Why the results are the same**
- Compared with the committed code on 22 queries over the 9 local partitions: the partitioned search (2,876 result rows) and the per-partition debug search (12,412 rows with full diagnostics and work-budget counters) are identical in every field.
- `normalize`: the test checks every one of the 65,536 UTF-16 code units in four contexts and 20,000 generated strings against the normalization written out in full.
- Judge names: the committed and the new functions agree on 482,505 texts (every local passage in three forms, plus 86,400 crafted around the signature and honorific prefixes), on all 146 author names, and on per-decision inference for every local decision.
- The work-budget byte count of results is not touched, so the budget counts exactly what it counted before.

**Measured after** (median of 5 runs, 14 queries, limit 100): time outside the database 13,876 ms to 8,553 ms in total (38% less), wall time 20,773 ms to 14,212 ms; "the tenant testified that the heater did not work" 2,182 ms to 1,177 ms; "Judge Lim rent reduction mold" 2,228 ms to 1,405 ms. Judge-name extraction 25.0 to 3.1 microseconds per passage. One partition search answers 9,000 to 130,000 repeats from the memo and holds at most 770,000 characters of text in it.

**Tests** — `apps/api/tests/search-repeated-work-behavior.test.mjs` (new, synthetic text only): `normalize` against the full normalization; judge names against the full lookup key, including a leading "s", "/s/", honorifics, diacritics and look-alike letters; `canonicalizeJudgeName` on repeat calls; inference per decision; the memo's keys, falsy results, nested use and both limits; the memoized helpers against the same context in arrays no request shared; callers receive their own copy of a coverage result.

**Not done** — `orderDecisionFirst` still runs three times per search; its repeats are now answered from the memo. The second half of the review item, profiling on preview with all 32 partitions, needs a preview deployment and was not run from this session; the numbers above are for 9 local partitions with an in-memory database.

**Verification**: API `test:behavior` 1,027 tests (1,026 pass, 1 optional corpus test skipped), `test:source` 87/87, `test:utils` 38/38, `test:contracts` 4/4, `lint` and `typecheck` clean.

## Fix 22 — Known Gaps and Fragile Constants from the 2026-12-10 Review
The review's fragility list (section 4) named two known gaps, four follow-up questions that were treated as new searches, and constants repeated across files. This fix closes what can be closed without changing ranking; the rest is listed at the end with the reason.

**What changed**
- **Case assistant searches every selected rules and ordinance section** (`apps/api/src/services/case-assistant.ts`). Every search was filtered to `rules_sections[0]` and `ordinance_sections[0]`, so decisions that cite only a second selected section were never retrieved. `caseAssistantSearchPlan` now makes one search per selected combination (a decision must cite one selected rules section and one selected ordinance section, as before). The request keeps its budget of 8 searches per file type: the query built from the facts runs under every combination first, then the other queries under the first combination, then under the rest. With at most one section of each kind the searches are the same as before, in the same order. More than 8 combinations are not all searched.
- **A request for examples lists every qualifying decision when the model supplies none** (`apps/api/src/services/assistant-comparison.ts`, `completeAssistantComparison`). For "Are there cases where rent was reduced for mice?" the fallback returned the first matching ruling only. It now returns one source excerpt per decision, each passing the same section, topic, own-ruling and citation checks as the first. A two-sided comparison still shows one ruling per side.
- **Two follow-up forms resolve to the earlier answer** (`apps/api/src/services/assistant-retrieval-plan.ts`).
  - "If the landlord appealed it, what happened?", "When the tenant filed it, was it timely?": the question opens with what a named party ("the landlord", not "a landlord") did, in the past tense, to "it" or "them". Nothing in the question can be what the pronoun stands for, so it is resolved like "Did the landlord ever fix it?". The twelve-word limit for such follow-ups is unchanged.
  - "And the 2 cases you mentioned?", "the decisions you cited": resolved to the decisions already listed. A stated number has to equal the number of decisions it would select; otherwise the Assistant asks which ones are meant, as it does for "both".
- **One definition each for two repeated constants**: `MAX_LOW_SIGNAL_STRUCTURAL_RESULTS` (`search-evidence-policy.ts`) replaces the literal 8 in `applyLowSignalStructuralGuard` and `mergePartitionSearchResults`; `PRE_ADMISSION_REJECTED_CODE` (`lib/http.ts`) replaces five string literals in `routes/ingest.ts`. Search output is identical on the 22-query comparison described under Fix 21.

**Tests**
- `apps/api/tests/case-assistant-search-plan-behavior.test.mjs` (new): unchanged plan for one section of each kind, every section and every pair searched, the 8-search budget, no section filter on law searches.
- `apps/api/tests/assistant-comparison-behavior.test.mjs`: three qualifying decisions among six give three excerpts, one per decision, each anchored in its own text; a comparison still gives one per side. Fails on the previous code.
- `apps/api/tests/assistant-followup-scope-audit-behavior.test.mjs`: both follow-up forms, with the questions that must stay new searches (the noun is inside the question, a generic party, the present tense, more than twelve words, "show me 2 cases about…"). Fails on the previous code.
- `apps/api/tests/search-short-token-lists-behavior.test.mjs` (new): the three-letter keep and drop lists are three lowercase letters, sorted, without repeats, and share no term; one partition's list and the merged list hold the same maximum of caption passages.

**Left as is, with the reason**
- "How did the Board treat the tenants in them?" is still a new search. A pattern cannot tell "the tenants in them" (the cases) from "windows with cracks in them", and guessing wrong would confine a new question to the earlier decisions.
- `documentScore` is still floored at 0. Measured on the 22 queries: decisions with a negative score appear in 2 of them (8 of 200 merged results for "mold in window", 11 of 200 for "water leak through window frame"). They sort last either way; the floor only makes them newest-first among themselves. Removing it reorders that tail and should be checked with the live ranking suites.
- Broad queries still tie at the top: the first 12 results for "rent increase" share one score, 9 for "decrease in housing services", 7 for "capital improvement passthrough", and ties are shown newest first. This is a ranking change and needs the live ranking suites. The percentage the result card printed for these scores is handled with the interface work.
- The three-letter lists and `COMPETING_LEGAL_TOPIC_PATTERN` are still kept by hand.
- The marker for errors raised before an upload is admitted still spans `lib/http.ts`, two intake services and the route; only the code string was unified. `upload-and-parser-audit-behavior.test.mjs` checks both ends of it.
- Review section 2, items 4 to 6 (estimating result bytes instead of encoding them, dropping search terms contained in another term, bounding the BM25 lane) change what the work budget counts or which rows are recalled. Not done without the live suites.

**Verification**: API `test:behavior` 1,036 tests (1,035 pass, 1 optional corpus test skipped), `test:source` 87/87, `test:utils` 38/38, `test:contracts` 4/4, `lint`, `typecheck` and `test:integration:types` clean.

## Fix 23 — Flat Surfaces, a Filter Rail and Compact Result Rows on Search
The review's interface notes (Part B) found the look heavy for all-day reading ("gradients on the sidebar, page and cards, and nearly everything is a rounded card inside a card") and the Search page slow to scan: twelve results took about six screens on a desktop and the first result started 1,479 px down on a phone. This fix covers the shared surfaces and the Search page. The reader, the Assistant and the upload page follow in the next fixes.

**What changed**
- **Flat surfaces** (`apps/web/src/app/globals.css`). A card is now a hairline border on one page colour. The gradients on the page background, sidebar, cards, pills, icons and primary button are gone, and only dialogs cast a shadow. Unused tokens (`--panel-soft`, `--sidebar-mid`, `--sidebar-end`, `--shadow-sm`) were removed and `--border-control` added: text fields and the series control keep a border of at least 3:1 against the panel. Page titles are smaller (`clamp(1.65rem, 2.6vw, 2.1rem)`).
- **Filters are a rail beside the results** (`apps/web/src/app/search/page.tsx`). The query row stays on top. Index codes, judges, decision series, the result count and the provisional toggle sit in a 16.5rem column that stays in view while the list scrolls. Below 1081 px the rail becomes one "Filters" button showing how many filters are active, over a panel that opens on request and folds away when a search runs. Filters still apply only when the search runs: the rail's "Apply filters" button submits the same form as "Search", turns solid when the form differs from the results on screen, and a note under it says so. "Reset" restores the defaults.
- **Results are compact rows.** A row is the rank, the decision title (an `h3`), one line of citation, judge, date and passage count, the "Open Decision" link, and a short preview. The relevance meter, the "Lead decision" styling and the internal `doc_…` id are gone from the list; the id is shown in the expanded row. The row for the decision open in the reader keeps its gold mark and "Currently open in the reader".
- **Short previews that keep the match** (`apps/web/src/app/search/preview-excerpt.ts`, `locateFirstHighlight` in `highlighting.tsx`). A preview can run to 1,200 characters; the list shows a window of about 270. The window starts at the top of the passage when the first highlighted match is near the top, otherwise at the sentence that holds the match (a period after a list number, an abbreviation or an initial does not count as a sentence end), and never cuts the matched phrase or a word. "Show full preview" expands one row in place; "Short previews / Full previews" switches the whole list and is remembered in this browser (`localStorage` key `beedle.search.previews`). On 511 real previews from 22 queries the first highlighted match is inside the short preview every time.
- **A passage caption is never a sentence** (`passageSectionLabel` in `search/ui-helpers.ts`). Some passages carry a whole sentence of the decision as their section label; the caption falls back to the next usable label.
- **Feedback when a search runs from down the list.** The rail stays in view, so a search can start from the middle of the list. The rail button then reads "Searching…", the old rows dim and are marked `aria-busy`, and the new results show from their top. A search from the top of the page does not move it, and returning from the reader still lands on the opened decision.
- **Phone layout.** The navigation is two short rows (141 px, was 209 px), the fixed "Search ready" pill is hidden, the results header scrolls with the page instead of covering rows, and each row stacks its "Open Decision" link under the title.
- **Accessibility.** Result counts and "Searching decisions…" are announced through a status region; the error card is an alert; "Open Decision" announces that it opens a new tab; the two focus rings that were half-transparent (about 2:1) are solid; the loader animation stops under reduced motion.

**Kept, with the reason**
- No date range or sort control was added. `SHOW_ADVANCED_SEARCH_FILTERS = false` records that judges prefer the simpler surface; the hidden controls and their wiring are untouched.
- "Decisions shown" stays, as one row of the rail.
- Ties and scores are unchanged: this fix does not touch ranking or the API.

**Measured** (local data, "mold in window", 12 results)

| | Before | After |
| --- | --- | --- |
| Desktop 1440×900: first result starts at | 667 px | 391 px |
| Desktop: height of 12 results | 5,755 px (380–520 px each) | 2,276 px (190 px each) |
| Phone 375×812: first result starts at | 1,479 px | 738 px |
| Phone: height of 12 results | 15,539 px (883–1,557 px each) | 4,285 px (340–386 px each) |

**Tests**
- `apps/web/tests/search-preview-excerpt.test.mjs` (new, 11 tests, synthetic text): the short preview's start, end and "nothing to expand" cases; sentence starts after abbreviations; the match is never cut; offsets counted in the cleaned text; captions. Each rule was removed in turn to confirm a test fails without it.
- `apps/web/tests/support/load-ts.mjs` (new): loads a TypeScript module of the web app together with its imports, so behaviour tests can run the real highlighter.
- `apps/web/tests/responsive-status-and-search-filters-source.test.mjs`, `search-highlight-source.test.mjs`, `search-stale-response-source.test.mjs`: the pins for the old filter row were rewritten for the rail, the rows and the scroll rule.
- `apps/web/tests/e2e/search-layout.spec.ts` (new, 3 browser tests): rail beside the results on a desktop, preview expand and remembered choice, the folded filters on a phone (no sideways scroll, button does not move when the note appears, the request carries the filter), and a search from down the list. Two of them run an axe WCAG 2.2 A/AA audit of the page.

**Verification**: web `test:web` 81/81, `tsc --noEmit` clean; Playwright 33 of 34 pass (the one failure, `critical-flows.spec.ts` "system typography…", is the known dev-server font count and fails the same way before this change). Checked by hand at 1440, 768 and 375 px wide: no sideways scroll, text contrast at or above 4.5:1 on all 50 text styles of the page.

## Fix 24 — A Reader Built for Long Decisions: Caption, Tables, Outline and Match Stepping
The review found the reader hard to use for a whole decision: lines of about 100 characters, the caption shown as raw Markdown ("--- | ---", "and |"), party names and numbered paragraphs shown as section headings ("SECTION 3 — STAN TSU,"), rent tables as rows of pipes, and no way to move from one matched passage to the next. A survey of 60 real local decisions (605 stored sections, 5,892 paragraphs) gave the shapes to handle: every one has its caption spread over 2–6 stored sections, 99 stored headings are sentences, numbered paragraphs, page numbers or the judge's name, 109 runs of table rows, and 12 decisions lost their "ORDER" heading so the order starts at "1. Petition … is granted."

**What changed**
- **A layout model for the reader** (`apps/web/src/lib/decision-reader-model.ts`, new). It regroups the stored sections at display time; nothing stored changes and no request is added.
  - *Caption*: the sections between "Law Construed" and the first heading of the body become one "Caption" block, when they are short and carry caption wording (board name, "In re", case number, petitioner or respondent). Table pipes and rules are dropped, two-column rows become two lines, and the ")" of a drawn box edge is removed. Every stored section keeps an anchor, so an old link to one still lands.
  - *Running text stored as a heading*: a numbered paragraph, a sentence, a line ending in a comma, a quotation, a page number or the judge's name is shown as text of the section above it, not as a new section. Page numbers show as a small "PAGE 4" marker.
  - *Lost Order heading*: when a decision has no "Order" section, its first "1. Petition … granted/denied/dismissed" after the Conclusions of Law opens one. This restored the Order in all 12 such decisions of the sample and added none where the heading exists.
  - *Tables*: runs of pipe-separated paragraphs become a table. Column headings are the row the decision drew a rule under, or rows of column names; short rows keep their figures under the right column (heading pieces sit over the right-hand columns, a total's label spans the row with the amount in the last column); a rule inside the table draws a line above the total; amounts are right-aligned in tabular figures; a lone row stays text.
  - Sections show the decision's own heading in title case ("Conclusions of Law"), no longer the "Section N" counter.
  - On the 60 decisions every word of the stored text is still on the page; the only characters left out are table pipes and rules and 80 box-edge ")".
- **Markdown residue removed everywhere text is shown** (`stripMarkdownResidue` in `search/text-cleanup.ts`, run by `repairDisplayText`). The conversion escapes every character the decision printed, so an unescaped asterisk is markup: emphasis ("*shall not*", "[*sic*]", "Base** **Rent") is unwrapped, a list asterisk becomes "•", escaped characters ("\*", "\_") show as themselves, and table rules inside a passage are dropped. This also cleans search previews.
- **Reader layout** (`search/decision/[documentId]/decision-reader.tsx`, new; `globals.css`).
  - One reading column of about 70 characters a line (`max-width: 64ch`, 17 px, line-height 1.65; was 78ch, about 100 characters, line-height 1.78), with sections divided by a rule instead of nested cards.
  - An outline rail beside the text lists the sections, marks the one being read (`aria-current="location"`) and shows how many matched passages each holds. Under it, "Matched passages" lists each passage (the "Matched passages" navigation the reader already had, now one link per passage instead of one per stored chunk).
  - Previous and next buttons step from passage to passage, starting from where the reader is. Each stop moves focus to the passage, updates the address so the place survives a reload, and says "Passage 2 of 5" in a status region (or that there is no later or earlier one).
  - "The order, as written" quotes the opening of the order word for word above the text, with a link to the full order.
  - Search terms are marked strongly inside matched passages and underlined elsewhere, so the passages lead the eye. Without a search context every term is marked as before.
  - Below 1081 px the rail becomes a bar that stays at the top of the screen with a "Contents" button and the passage stepper; passages land below it. Tables scroll sideways inside their own focusable frame instead of widening the page.
  - The gradient on the search-context card and on matched sections is gone (Fix 23's flat surfaces).

**Kept, with the reason**
- Every selector, status text and anchor the reader's tests and links use: paragraph ids, section ids, `.decision-reader__paragraph-frame.is-matched`, the "Search context" region and its messages, "Matched passages".
- The number of search-term marks: the highlighter is shared with search and unchanged. Marks outside matched passages are quieter rather than fewer.

**Measured** (local data)

| | Before | After |
| --- | --- | --- |
| Characters per line, 1440 px wide | about 100 | 72 |
| Characters per line, 375 px wide | — | 35 |
| Caption | 4–6 sections with pipes and rules | one block, no markup |
| Decisions with an Order section (of 60) | 48 | 60 |
| Sections in the outline, 60 decisions | 605 stored sections | 439 |

**Tests**
- `apps/web/tests/decision-reader-model.test.mjs` (new, 11 tests, invented decisions): caption grouping and the index-code case that is not a caption; running text kept in its section; the lost Order heading; every word kept; tables (headings, heading pieces, totals, rules, lone rows, empty edge cells); title rules; one stop per passage; Markdown cleanup; and the rendered reader (anchors, outline, order quote, strong and quiet marks, no pipes). Each of 14 rules was broken in turn to confirm a test fails.
- `apps/web/tests/search-highlight-source.test.mjs`: the reading-measure pin now reads the `.decision-reader__paragraph` rule alone and expects 64ch and 1.65; the shared-highlighter pin points at the new component.
- `apps/web/tests/e2e/decision-reader-layout.spec.ts` (new, 2 browser tests): caption, outline, table headings, order quote, characters per line and the stepper on a desktop; the folded bar, landing below it and the contents panel on a phone; both run an axe WCAG 2.2 A/AA audit.
- `apps/web/tests/responsive-status-and-search-filters-source.test.mjs`: the phone-layout pin now reads the 860 px block up to the next media query, since the reader adds its own 640 px block earlier in the stylesheet.

**Verification**: web `test:web` 92/92, `tsc --noEmit` clean. Playwright: the full suite passed 33 of 34 with the reader in place (the one failure is the known dev-server font count in `critical-flows.spec.ts`), and the two new reader layout tests pass. Checked by hand on real local decisions at 1440 and 375 px wide: no sideways scroll on the page, tables scroll inside their frame, the stepper lands each passage below the phone bar, and the outline follows the section being read.

## Fix 25 — Assistant Quotes Beside Their Claims, Reasons for Left-Out Claims, Whole-Sentence Quotations, and a Compact Upload Queue
The review found that the Assistant hid each quotation behind a collapsed toggle, that "Some generated claims were omitted" explained nothing, and that a passage starting mid-sentence (546 chunks, 3.6%, and every search excerpt that opens with "…") could still offer its first fragment to the model as a complete sentence. On the private upload page each queued file was a ~190 px card with four fields, only the title was filled in, and the native picker read "No file chosen" while files were queued.

**What changed**
- **Quotations sit with their claims** (`apps/web/src/app/case-assistant/assistant-answer.tsx`). Each claim's quoted passages are shown open under a small "Quoted passage · Case 1" label, with "Read passage in decision" and "Open source document". When the answer is at least 44rem wide the claim and its quotation sit side by side; narrower, the quotation follows the claim.
- **Left-out claims say why** (`assistant-evidence.ts`, `assistant-chat.ts`, `packages/shared`). `validateAssistantQuoteClaims` now counts the claims it leaves out by the check that failed, and the chat response carries them as `omittedClaims: [{ reason, count }]` (default empty, at most 16 entries). The text of a left-out claim is never returned. The answer still ends with the same sentence for older clients; the web app replaces it with "2 generated claims were left out after evidence checks", which opens to one plain line per reason (for example "The quotation may say the opposite of the claim, for example denied rather than granted.", `case-assistant/omitted-claims.ts`). Saved chats keep the counts; older saved answers show their note as before.
- **Quotations offered to the model are whole sentences** (`startsMidSentence` and `assistantQuoteChoices` in `assistant-evidence.ts`). When an excerpt starts after an ellipsis, at a comma or closing bracket, or at a lowercase word that is not a list marker ("i)", "a."), its first fragment is no longer offered as a quotation. The rest of the excerpt is unchanged, and the existing recovery of a clipped first sentence from the full chunk still runs first. The checks that read whole excerpts (outcomes, contradictions) are untouched.
- **Flat Assistant surfaces** (`case-assistant/page.tsx`). The five gradients (empty stage, scroller, user bubble, welcome emblem, send button) and the bubble and composer shadows are gone; the composer has a 3:1 control border; only its focus ring remains.
- **Upload queue rows** (`apps/api/src/corpus-upload-batch-client.ts`, `corpus-upload-page.ts`). A queued file is one row: its name, status and actions on the first line, then title, citation, jurisdiction and date in one line of fields (two columns below 60rem, three short rows on a phone). The citation is filled from a case number in the file name ("T000123 Decision.docx" → T000123; a longer run of digits does not count), the jurisdiction defaults to "San Francisco Rent Board" (the jurisdiction of every decision in the corpus), and the status says whether the details came from the file name or a citation is still needed. The browser's picker is replaced by a "Choose original documents" button with "2 files in the queue" beside it (the input stays a real, labelled file input). The page's gradients and card shadows are gone and its inputs have 3:1 borders.

**Kept, with the reason**
- Every grounding check, quotation limit and polarity or amount rule is unchanged; claims are still rejected by the same checks. Only what is offered and what is reported changed.
- `UPLOADS_ENABLED` behaviour (C7) is unchanged and still awaits a decision.

**Tests**
- `apps/api/tests/assistant-omitted-claims-behavior.test.mjs` (new, 3 tests): mid-sentence starts and list markers; whole-sentence quotation choices; counts by reason without the rejected text; the response schema's default and bounds.
- `apps/api/tests/upload-queue-behavior.test.mjs` (new, 3 tests): drives the queue script against a stand-in page: one row per file, prefilled citation and jurisdiction, row status, the queue-size line, case numbers inside longer numbers, and the page's picker markup without gradients.
- `apps/web/tests/assistant-answer.test.mjs` (new, 3 tests): quotations open beside the claim with both links; left-out claims counted with reasons in place of the note; older saved answers keep the note.
- `apps/web/tests/e2e/assistant-history.spec.ts`: no longer opens a toggle before reading the quotation.

**Verification**: API `test:behavior` 1,041 pass and 1 skipped (1,042), `test:source` 87/87, `lint` and `typecheck` clean; web `test:web` 95/95, `tsc --noEmit` clean; Playwright 35 of 36 pass (the one failure is the known dev-server font count in `critical-flows.spec.ts`). Ten rules were broken in turn to confirm a test fails without each. The upload page was checked by hand at 1440 and 375 px wide with two synthetic files (rows of 130 px on a desktop, no sideways scroll on a phone). Model answers were not run locally (the local stack has no model), so the omitted-claim lines were checked with recorded claim validations, not live answers.

## Fix 26 — Polish Pass on the Remaining Pages: One Title per Page, Readable Dashboard Panel, Named Admin Controls
After Fixes 23 to 25, an axe WCAG 2.2 A/AA audit and screenshots of every page at 1440 and 375 px wide covered the pages those fixes did not reach: Dashboard, Drafting, Add Decision, Uploads and the four admin pages. It found four failures and three visible flaws.

**What changed**
- **One title per page** (`components/app-shell.tsx` and each page). The sidebar brand "Beedle AI" was the page's `h1` on every screen, so page titles were `h2` (Dashboard, Drafting, Assistant, Uploads, Add Decision) or a second `h1` (Search, admin pages). The brand is now a paragraph inside its home link, and every page title is the page's only `h1`. Drafting and the Assistant had their titles shrunk to 1.45rem by `.drafting-layout h2` and `.case-assistant-layout h2`; they now use the same title size as the other pages.
- **Readable dark panel on the Dashboard** (`globals.css`). The "Operational Views" label and the "Review surfaces" description used the shared muted grey on the dark panel: 2.73:1. They now use white at 78% (well above 4.5:1).
- **An unknown count is not set as a number.** When the dashboard summary fails, the first metric showed "unavailable" in 3rem type. It now shows a dash, labelled "Decision count unavailable".
- **Tool cards line up.** The Search, Assistant and Drafting cards spread their content over the card height, so each title sat at a different height. Content now stacks from the top (titles 93 px from each card's top at 1440, 1100 and 375 px) and each "Open …" link sits at the foot.
- **No card shadows.** The last shadow token (`--shadow-md`, used by three card styles) is removed; only dialogs cast a shadow, as Fix 23 intended.
- **Admin pages** (`admin/config`, `admin/retrieval`, `admin/ingestion`). The case-type resolver field and the six retrieval controls have names (`aria-label`). The wide ingestion table's scroll area is a named region that takes keyboard focus, so it can be scrolled without a mouse. Text fields and selects use the 3:1 control border instead of the 1.4:1 hairline.

**Result**: axe reports no violations on any of the ten pages at either width (it reported four before), each page has one `h1`, and no page scrolls sideways.

**Kept, with the reason**
- The Search title stays "Open Search", and the dashboard's copy (including "Manual intake shell … backend wiring remains deferred") is unchanged: wording is a product decision.
- The solid blue Assistant card and the dark Review panel stay as they are; they are the dashboard's only emphasis and pass contrast.

**Tests**
- `apps/web/tests/page-headings-and-contrast-source.test.mjs` (new, 4 tests): no heading in the shared shell and one `h1` with the page's title on each of nine pages; admin controls named and bordered at 3:1, the table region focusable; the dark-panel text colour, the dash for an unknown count, no shadow token; the card alignment rules.
- `apps/web/tests/dashboard-product-signals-source.test.mjs`: the title and brand pins follow the new heading levels; the failed-summary pin now checks the dash and its label.

**Verification**: web `test:web` 99/99, `tsc --noEmit` clean, `next build` succeeds; Playwright 35 of 36 pass (the one failure is the known dev-server font count in `critical-flows.spec.ts`; the production build loads no web fonts). axe WCAG 2.2 A/AA on the production build: 0 violations on ten pages at 1440 and 375 px.

## Fix 27 — Match Percentage Back on Search Results, No Sparkle Icons, Centred Uploads Icons
Owner feedback after testing `new-style` on the preview (2026-12-11).

**What changed**
- **Match percentage on each result** (`app/search/match-percent.ts`, `app/search/page.tsx`, `globals.css`). Fix 23 removed the score from result rows. The owner found the ranking cue useful, so each row again shows how closely it matches, now as a small grey "92% match" in its bottom-right corner, on the same line as the preview toggle. It is the decision's best passage score as a share of the best decision loaded for this search, rounded (the same measure `main` showed as "Best overall match"). The best decision and anything tied with it read 100%; nothing reads above 100%, a tiny positive score reads 1%, and a row with no positive score shows no number. On the preview's 68 decisions the percentages fall in step with the ranked order for every query checked.
- **No sparkle icons.** The "Ready to search" panel and the Assistant's example questions had sparkle icons, and the Assistant's first screen had a blue chat-bubble tile above its question. All three are gone; the examples are plain bordered buttons without the hover lift.
- **Uploads icons centred** (`globals.css`). The rule for the description text under "Supported formats", "Side-by-side review" and "Controlled release" (`.upload-portal-spec span`) also matched the icon box, which is a `span`, and overrode its centring grid, so each icon sat in its box's top-left corner. The rule now targets only the description (`.upload-portal-spec > div > span`); the icons are centred to the pixel.

**Known limit**: broad queries tie at the top (Fix 22's note: the first 12 results for "rent increase" share one score), so all of them read 100%. Separating them is a ranking change for the live ranking suites, not a display change.

**Tests**
- `apps/web/tests/search-match-percent.test.mjs` (new, 4 tests): ties and rounding, the 1% floor and 100% ceiling, no number for zero, negative or invalid scores, and the best score among loaded decisions.
- `apps/web/tests/quiet-icons-source.test.mjs` (new, 3 tests): no sparkle icon anywhere in `src`; no icon tile on the search empty state or the Assistant's first screen; the Uploads description rule stays off the icon box.
- `apps/web/tests/responsive-status-and-search-filters-source.test.mjs`: the row still has no "best score" meter, and the percentage is a muted note in the footer after the preview.
- `apps/web/tests/e2e/search-layout.spec.ts`: three synthetic decisions with falling scores read 100%, 90% and 80%; the note sits within 24 px of the row's right and bottom edges, level with the preview toggle.
- Each of the three new pins fails when its fix is undone.

**Verification**: web `test:web` 106/106, `typecheck` clean; Playwright through the Pages adapter build 36/36. Checked by eye on the preview data: rows read 100%, 92%, 91%… for "habitability repairs" at 1440 px and at 375 px (no sideways scroll); the Uploads icons have zero offset from their boxes' centres in the preview build.

## Verification — Track 1 Items 3 and 4 Run Locally Against `main` (no deploy)
The review's Track 1 asked for profiling on preview with all 32 partitions (item 3) and the live ranking suites against preview (item 4). Neither can run here: nothing may be deployed while the corpus restoration is paused. This records the closest local equivalent: `main` (`17ed070`) and `new-style` (`3e7493e`) running the same 22 queries in process over the same real data, with the production search code and the production partitioned work budget. Nothing in the repository changed for this; the scripts are kept outside it.

**Item 3: 32 partitions under the production work budget**
- Setup: the 9 local partition snapshots (3,958 decisions, about 440 per partition, the same density as the full corpus) fill all 32 partitions, the 23 without a snapshot reusing the 9 in turn. Two checks that reject repeated decisions were turned off in scratch copies only, so the copies can stand in for the full corpus. The limit is the 12 results the Search page asks for (the counts are the same at 25 and 100).
- No query exceeds the budget on either tree (24,000 rows, 32 MiB returned, 60,000 scoring operations, 768 statements). Highest share of a cap on `new-style`: "section 8 unlawful detainer", 73% of returned bytes and 61% of rows (`main`: 83% and 68%). Broader recall raises some queries ("rat infestation repair": 9% → 36% of bytes, "ant infestation": 3% → 56%) and lowers others ("the tenant testified that the heater did not work": 63% → 45%).
- Time over the 22 queries, in-memory SQLite: Worker-side JavaScript 22.5 s on `main`, 17.3 s on `new-style` (−23%; the slowest query 4.1 s → 1.9 s); database time 14.5 s → 24.9 s (+72%, the extra rows from broader recall); median wall time per query 1.39 s → 1.78 s; slowest 5.5 s → 4.9 s. `wrangler.json` sets no CPU limit.
- A straight-line projection from 9 partitions (×32/9) had predicted that 6 queries on `main` and 11 on `new-style` would exceed the budget. The 32-partition run shows that projection overstates the load: per-partition discovery limits stop the work growing with the number of partitions.

**Item 4: ranking**
- The repository's suites cannot run on local data. `eval:retrieval` targets fixture documents and trusted-only search (0 results on both trees, the same 1 of 7 checks passing on each); `report:retrieval-live-search-qa` needs the trusted-activation manifests of a real deployment and stops before running.
- Direct comparison instead: for many multi-word queries `new-style` returns more decisions than `main` ("rat infestation repair" 13 → 130, "owner move in" 9 → 54) and a different top 10 (no decision in common for 8 of the 22 queries; "eviction", "T142342" and "buyout harassment pressure" are essentially unchanged).
- A rough relevance measure, the share of the query's words shown in each top-10 result's passages, averages 0.75 on `main` and 0.83 on `new-style`. It is higher or equal on 20 of 22 queries and lower on "ant infestation" (more results, the extra ones weaker) and "service animal reasonable accommodation". This is word overlap, not judged relevance.

**Still needed before merging** (unchanged): the same run on preview, with real D1 latency and the 23 partitions that have no local snapshot, and the live ranking suites with their trusted manifests. Decision C7 is settled below.

## Decision C7 — Pausing Uploads Keeps Draft Review Reachable (owner decision, 2026-12-10)
The owner chose the `new-style` behaviour. With `UPLOADS_ENABLED` set to anything but `true`, the gateway refuses new uploads (`POST /ingest/decision-upload`) and new upload keys (`GET /ingest/upload-key`) with 503 "Upload intake is paused". Existing private drafts stay readable, downloadable, approvable and exportable, so a pause during a corpus restoration does not strand drafts already in review. `main` treated the flag as a total intake kill switch; that is not carried forward.

No code changed: `apps/api/src/corpus-upload-gateway.ts` already behaves this way (Fix 10), and `tests/upload-and-parser-audit-behavior.test.mjs` ("C7: pausing UPLOADS_ENABLED blocks new uploads and upload keys while keeping draft review/approval reachable") pins it. To stop review and approval as well, `CORPUS_DRAFT_APPROVALS` controls approvals; there is no switch that hides existing drafts.

