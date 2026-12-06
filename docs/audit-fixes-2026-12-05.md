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
