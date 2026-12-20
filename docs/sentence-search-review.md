# Sentence search review

The most important loss happened before scoring. On the nine local partitions, the old search returned only 18 of the 117 decisions that put all the content words of “landlord entered the unit without notice” in one passage. The new search returns 114. Raising the score of a decision cannot help if it was already discarded.

This branch changes query processing, ranking and presentation. It uses the existing keyword indexes. The corpus, database schemas, release contract, work limits, authentication and deployment configuration are unchanged.

## Results with the original words held fixed

I reproduced the supplied baseline from main at `df34adc` before changing search. The 26 synthetic sentences ran against 3,958 decisions on nine populated local snapshots, with the other 23 partitions empty. A cap of 57 approximates competition for a pool of 200 on 32 populated partitions. It does not simulate production latency.

**Passage** counts top-ten results with all content words in one source passage anywhere in the decision. **Sentence** requires one sentence. **Visible** checks the returned 260-character API preview for those words. **Full results retrieved** counts matching query–decision pairs returned anywhere in the capped results. The last column isolates “mold in the kitchen windows”.

| Run | Passage | Sentence | Visible | Full results retrieved | Kitchen windows |
| --- | ---: | ---: | ---: | ---: | ---: |
| Main · 200 | 115 / 165 | 69 / 115 | 46 / 260 | 319 / 455 | 5 / 10 |
| Branch · 200 | 152 / 165 | 91 / 115 | 148 / 260 | 430 / 455 | 10 / 10 |
| Main · 57 | 117 / 165 | 68 / 115 | 49 / 260 | 288 / 455 | 5 / 10 |
| Branch · 57 | 151 / 165 | 92 / 115 | 147 / 260 | 372 / 455 | 10 / 10 |

At the normal limit, 14 sentences gained full top-ten slots, 12 stayed level and none lost a slot. With 57 candidates the only decline was daytime construction noise, from ten to nine. All five numerical targets and the per-query loss limit were met even with the original words fixed.

This comparison reuses the original content words and the source matches computed from them. The supplied evaluator uses stem prefixes, so it can accept “molding” for “mold” and miss “bug” for “bugs”. These are measures of text coverage. They do not establish that the decisions resolved the issue a judge meant to find.

## What the two investigations got right

| Finding | Check against the implementation | Decision |
| --- | --- | --- |
| Claude’s stop list gaps and Gemini’s count thresholds | Plain “the” and “in” were already filtered as standalone terms. Other paths counted them toward the cutoff for query expansion or reasoning. The browser could also highlight a whole unquoted sentence including filler. “Out” was already excluded in one short-token filter. | Share the ordinary stop list across search and highlighting. Add “were”, “during”, “out”, “also”, “than” and “some”. Count content words at the affected cutoffs and preserve explicit legal cues. Keep domain terms such as “tenant”, “landlord”, “unit” and “rat”. |
| Both reviews on finding candidates | The first four concepts and pairwise substring matches could crowd out better passages before the 40-per-partition and 200-overall limits. The original experiment improved recall at 57 from 288 to 336 by changing priority. Simply picking rarer words had little effect. | Use word FTS on passage bodies first, with alternatives for inflections of each selected word. Keep the broader pairwise, substring and metadata paths for ordinary searches. Compare priority before comparing ranks across partitions. |
| Claude’s rarity and synonym weights | The service already used frequencies in relaxed retrieval. Final decision scoring lacked a common rarity measure. Some entries in the irregular-word table are semantic neighbors, such as “mold” and “mildew”. | Share weights across partitions. Count the word and its inflections fully and related concepts at half weight. Retain the existing lists. “Molding” alone gives no credit for “mold”. |
| Gemini’s issue expansion and cross-paragraph proposal | “Mold in the kitchen windows” produced 13 related issue terms, none for “kitchen”. Existing document evidence can combine retrieved passages. Neither finding establishes a need to change every legal boost or require every term. | Give the best individual passage more influence alongside existing document evidence. Partial matches remain available. Avoid an extra per-decision read or a hard all-word filter for ordinary searches. |
| Both reviews on previews | A legal conclusion could replace the factual passage. Even when the long snippet contained the terms, the web page took another excerpt around its first highlight. Public percentages were relative scores. The private UI already used relative labels. | Use the same passage for the short and full windows, heading, citation and reader anchor. Keep the authority and supporting fact fields separate. Display missing terms for that passage and label sentence scores relative to the best result. |
| Quotes and examples | Quotes mixed with ordinary words previously did not constrain the search. Whole-query quotes have a separate fallback described below. | For both fully quoted and mixed searches require every quoted phrase in the same body passage and use the other words for ranking. Apply the phrase filter in Browse too. Teach the working mixed form alongside a plain sentence. |

Neither proposal for model-based rewriting or reranking fits the restored keyword-only release. The measured gains required no model. Whether a judge considers the results more useful still needs independent evidence.

## How the change works

- `search-text.ts`, `search-query-analysis.ts` and the shared search term and concept helpers handle intent, filler and bounded word variants. A single ordinary word, a case number and a dotted section reference do not need the new sentence scoring path. Ordinary search starts it at two distinct content terms. Mixed quotes allow one ordinary term.
- `search-fts.ts` samples the first three nonempty partitions in scope, in parallel, with one bound vocabulary query each. Hash routing and a single shared plan avoid local weighting differences for identical evidence. Frequencies are summed over observed forms and capped at the number of indexed passages. A passage containing several forms can be counted twice. Rare inflections outside the sample may be missed. The typed form always stays. An unavailable optional lookup uses equal weights and generated forms. Existing schema and publication checks still fail closed.
- `search-sentence.ts` takes up to 32 distinct candidate terms, scores the eight most selective, passes six to phrase retrieval and four to partition discovery. It finds the shortest span covering the present terms, preferring direct matches. `search-candidates.ts` adds twice the best weighted fit, including a proximity component, and 0.25 for complete direct evidence. For “move out” or “move in” and similar lock phrases, that last bonus depends on the direction. “During” can qualify a time expression without independently contributing a match. The bare preposition cannot earn a hit. The original scoring weights and compression remain intact.
- `search-partitions.ts`, `search-pipeline.ts`, `search-evidence-policy.ts` and `search-browse.ts` apply the ordered retrieval and quoted constraints. Mixed quote order is canonical. Missing required text cannot trigger speculative correction. `search-snippets.ts` and the search page use the best passage, with separate windows for distant terms. Optional `queryMatch` fields distinguish direct, related and missing terms. The “Missing from this passage” label describes the passage only.
- `search-sessions.ts` stores word positions in the existing session payload and reconstructs the terms after validating the next request. No search-text telemetry was added. Appending `-sentence-v1` to the application ranking version makes stale cursors expire on a change or rollback. The hash-checked corpus policy and `apps/api/release/contract.json` remain unchanged.

### Checks before implementation

The release evidence for the 32-partition production restore records 14,031 published decisions and a successful preflight. Its contract requires the vocabulary table and its columns. All nine local copies have it. This is release-record evidence, with no live production probe. The recovery-checked contract SHA-256 remains `d3d59878ded256b17c9c5de4ec16a175486aa2ba09ebde37ae3a00c967eee38b`.

SQLite’s plan and bytecode showed keyed vocabulary lookups for the bound list and the `Count` opcode for the compact FTS document-size tree. A warm 33-term lookup took about 0.8–1.1 ms locally. The sample adds at most three statements per eligible request even with 32 populated partitions. Both candidate priorities share a statement per partition.

Before implementing the rank change, I compared the prototype on retrieved passages with the same prototype reading every passage of each returned decision. Across 4,584 query–decision pairs, 101 had a better fit elsewhere. No top-ten membership changed and both approaches gave 142 full top-ten slots. That comparison supports using only retrieved evidence for this change.

## Reading the results

I inspected the before and after top-ten lists and snippets for the four queries without any full passage and every query that did not gain a full top-ten slot. The judgments below refer to the order and visible evidence. They are a developer review, and the words alone cannot establish a legal or factual conclusion.

| Search topic | Assessment | What changed or still goes wrong |
| --- | --- | --- |
| Refused roof repair | Mixed, weaker first result for refusal | More snippets connect repairs to roof leaks. The first discusses a reason to repair, and several describe completed repairs. They do not establish refusal. |
| Sewage backup | Better | The first describes an actual bathtub overflow. Another direct account of sewage backing up moved from fifth to third. A denial still ranks highly. |
| Cigarette smoke | Better | The first describes cigarette smoke entering through vents from an upstairs unit. Two low-ranked TV noise complaints dropped out. |
| Window admitting cold air | Better | The first two connect closing problems and drafts. A window admitting light still appears. |
| Three weeks without hot water | Similar | The same four decisions lead. Some uses of “three” refer to a different event. A visible count need not describe the outage. |
| Cockroaches in cabinets | Better | The two full decisions are now first and second. Previously one was fourth, behind cabinet work. |
| Garage parking | Similar | Both lists start with direct loss-of-use evidence and already had ten full results. The new previews expose more of it. |
| Roommate moving out | Better after adjustment | Simply dropping “out” initially promoted a move-in. The revised bonus promotes a move-out and rent increase. Proximity alone cannot establish causation. |
| Bed bugs and mattress | Similar | The same three full decisions lead. The evaluator misses singular “bug” in one visible passage because its four-letter plural rule is limited. |
| Laundry room removed | Similar, still weak | Both lead with removal of a lock. Removing a bicycle or a lock from a room and removing the room itself share words. |
| Dogs barking at night | Better | All four available full matches are now at the front. Previously two daytime or unspecified claims intervened. |
| Daytime construction noise | Better for timing | Preserving “during the day” as a phrase preference moves explicit daytime references ahead of durations such as three days. One full result is lost in the smaller pool on the fixed-word measure. |
| Broken refrigerator and spoiled food | Better | The sole full result moved from fifth to first and the next two previews discuss actual spoilage. A broken shelf and a cooling problem can still be different issues. |

### Quoted text

The original whole-query path restricted documents only when its partition had found a literal passage. A partition without one could return loosely related results. Counting responses as verified matches concealed this. Ranked search and Browse now require the quoted words in order, with punctuation acting as a word separator, and all spans in the same active body passage. A lone quoted word also requires a whole word. Ordinary single words keep the keyword path.

I verified the returned IDs against the source passages independently and checked the displayed snippets. Each count below is local and subject to the normal result caps.

| Query | Before returned / verified / visible | After returned / verified / visible |
| --- | ---: | ---: |
| `"mold" "kitchen window"` | 104 / 6 / 6 | 6 / 6 / 6 |
| `"mold in the kitchen windows"` | 125 / 0 / 0 | 0 / 0 / 0 |
| `mold "kitchen window"` | 200 / 38 / 10 | 49 / 49 / 49 |
| `"kitchen window" mold` | 200 / 38 / 10 | 49 / 49 / 49 |
| `"the windows" were leaking` | 179 / 123 / 45 | 200 / 200 / 200 |
| `mold "nonexistentquark"` | 170 / 0 / 0 | 0 / 0 / 0 |
| `"kitchen window"` | 49 / 49 / 48 | 49 / 49 / 49 |

### What to check before release

Get a small set of voluntary, de-identified judge examples, including negative wording, duration, event direction and multiple facts distributed across a decision. Grade whether the first few results support the intended facts. In preview, compare tail latency and D1 rows read across all 32 populated partitions, especially for frequent phrases. No production search queries were collected. Additional tuning should be based on these checks.

## Reproduction and per-query results

The unmodified local `sentence-eval.mjs` generated the following results, including `--show` for the default run. It takes the stop list from the checkout under evaluation. Removing “out” and “during” changes two searches and increases available query–decision pairs from 455 to 487. Use the fixed comparison above to isolate ranking and display improvements from the change in measurement. Both baseline pools reproduced exactly. No queries errored.

| Run | Passage | Sentence | Visible | Full results retrieved | Kitchen windows |
| --- | ---: | ---: | ---: | ---: | ---: |
| Main · 200 | 115 / 165 | 69 / 115 | 46 / 260 | 319 / 455 | 5 / 10 |
| Branch · 200 | 154 / 165 | 94 / 118 | 152 / 260 | 462 / 487 | 10 / 10 |
| Main · 57 | 117 / 165 | 68 / 115 | 49 / 260 | 288 / 455 | 5 / 10 |
| Branch · 57 | 154 / 165 | 95 / 118 | 152 / 260 | 404 / 487 | 10 / 10 |

Tables show main → branch using the evaluator’s own words. **Available** counts decisions with all content words in a passage before any result limit. The original evaluation inputs, decision excerpts and detailed JSON remain local.

### Candidate cap of 200

| Query | Available | Retrieved | Passage | Sentence | Visible |
| --- | ---: | ---: | ---: | ---: | ---: |
| mold in the kitchen windows | 29 → 29 | 29 → 29 | 5 → 10 | 3 → 8 | 2 → 10 |
| mold on the bathroom ceiling | 44 → 44 | 44 → 42 | 9 → 10 | 7 → 9 | 6 → 10 |
| broken elevator in the building | 9 → 9 | 9 → 9 | 4 → 9 | 2 → 3 | 1 → 9 |
| rats in the garage | 4 → 4 | 4 → 4 | 3 → 4 | 2 → 3 | 1 → 4 |
| tenant complained about noise from upstairs neighbor | 9 → 9 | 9 → 9 | 5 → 6 | 1 → 2 | 1 → 5 |
| landlord refused to fix the leaking roof | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| no hot water for three weeks | 4 → 4 | 4 → 4 | 4 → 4 | 2 → 2 | 1 → 4 |
| heater not working in winter | 5 → 5 | 5 → 5 | 2 → 4 | 0 → 1 | 0 → 4 |
| cockroaches in the kitchen cabinets | 2 → 2 | 2 → 2 | 2 → 2 | 2 → 2 | 2 → 2 |
| water leaking from the ceiling in the bedroom | 26 → 26 | 26 → 26 | 5 → 10 | 4 → 7 | 4 → 10 |
| landlord entered the unit without notice | 117 → 117 | 18 → 114 | 9 → 10 | 4 → 5 | 0 → 10 |
| loss of parking space in the garage | 23 → 23 | 23 → 23 | 10 → 10 | 5 → 4 | 3 → 10 |
| broken front door lock | 12 → 12 | 12 → 12 | 5 → 9 | 4 → 4 | 4 → 9 |
| sewage backup in the bathtub | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| roommate moved out and the rent was increased | 22 → 43 | 19 → 43 | 7 → 10 | 2 → 5 | 1 → 10 |
| bed bugs in the mattress | 3 → 3 | 3 → 3 | 3 → 3 | 2 → 2 | 3 → 2 |
| smoke from neighbor's cigarette coming into the unit | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| peeling paint in the bedroom | 21 → 21 | 21 → 21 | 8 → 10 | 7 → 8 | 5 → 10 |
| laundry room was removed | 69 → 69 | 35 → 49 | 10 → 10 | 8 → 10 | 3 → 10 |
| garbage not picked up in the common area | 10 → 10 | 10 → 10 | 3 → 5 | 0 → 0 | 0 → 5 |
| landlord did not return the security deposit | 21 → 21 | 21 → 21 | 5 → 10 | 3 → 6 | 4 → 10 |
| window does not close and lets in cold air | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| dog barking at night | 4 → 4 | 4 → 4 | 4 → 4 | 4 → 4 | 3 → 4 |
| construction noise during the day | 16 → 27 | 16 → 27 | 9 → 10 | 7 → 9 | 2 → 10 |
| stove not working for two months | 4 → 4 | 4 → 4 | 2 → 3 | 0 → 0 | 0 → 3 |
| refrigerator broken and food spoiled | 1 → 1 | 1 → 1 | 1 → 1 | 0 → 0 | 0 → 1 |

### Candidate cap of 57

| Query | Available | Retrieved | Passage | Sentence | Visible |
| --- | ---: | ---: | ---: | ---: | ---: |
| mold in the kitchen windows | 29 → 29 | 27 → 29 | 5 → 10 | 3 → 8 | 2 → 10 |
| mold on the bathroom ceiling | 44 → 44 | 42 → 42 | 10 → 10 | 8 → 9 | 7 → 10 |
| broken elevator in the building | 9 → 9 | 9 → 9 | 6 → 9 | 2 → 3 | 1 → 9 |
| rats in the garage | 4 → 4 | 4 → 4 | 4 → 4 | 3 → 3 | 1 → 4 |
| tenant complained about noise from upstairs neighbor | 9 → 9 | 9 → 9 | 4 → 6 | 1 → 2 | 1 → 5 |
| landlord refused to fix the leaking roof | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| no hot water for three weeks | 4 → 4 | 4 → 4 | 4 → 4 | 2 → 2 | 1 → 4 |
| heater not working in winter | 5 → 5 | 4 → 5 | 2 → 4 | 0 → 1 | 0 → 4 |
| cockroaches in the kitchen cabinets | 2 → 2 | 2 → 2 | 2 → 2 | 2 → 2 | 2 → 2 |
| water leaking from the ceiling in the bedroom | 26 → 26 | 25 → 26 | 5 → 10 | 4 → 7 | 4 → 10 |
| landlord entered the unit without notice | 117 → 117 | 15 → 57 | 9 → 10 | 2 → 6 | 0 → 10 |
| loss of parking space in the garage | 23 → 23 | 20 → 23 | 9 → 10 | 5 → 4 | 3 → 10 |
| broken front door lock | 12 → 12 | 11 → 12 | 6 → 9 | 4 → 4 | 4 → 9 |
| sewage backup in the bathtub | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| roommate moved out and the rent was increased | 22 → 43 | 10 → 43 | 4 → 10 | 0 → 5 | 2 → 10 |
| bed bugs in the mattress | 3 → 3 | 3 → 3 | 3 → 3 | 2 → 2 | 3 → 2 |
| smoke from neighbor's cigarette coming into the unit | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| peeling paint in the bedroom | 21 → 21 | 20 → 21 | 8 → 10 | 7 → 8 | 5 → 10 |
| laundry room was removed | 69 → 69 | 32 → 48 | 10 → 10 | 8 → 10 | 3 → 10 |
| garbage not picked up in the common area | 10 → 10 | 5 → 10 | 3 → 5 | 0 → 0 | 0 → 5 |
| landlord did not return the security deposit | 21 → 21 | 21 → 21 | 6 → 10 | 4 → 6 | 5 → 10 |
| window does not close and lets in cold air | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 | 0 → 0 |
| dog barking at night | 4 → 4 | 4 → 4 | 4 → 4 | 4 → 4 | 3 → 4 |
| construction noise during the day | 16 → 27 | 16 → 27 | 10 → 10 | 7 → 9 | 2 → 10 |
| stove not working for two months | 4 → 4 | 4 → 4 | 2 → 3 | 0 → 0 | 0 → 3 |
| refrigerator broken and food spoiled | 1 → 1 | 1 → 1 | 1 → 1 | 0 → 0 | 0 → 1 |

## Cost and timing

Totals cover all 26 searches. Parentheses show the highest single request. The supplied evaluator counts the partition ranking runs but leaves the outer database calls unwrapped and raises its diagnostic limits.

| Run | Statements | Returned rows | Scoring operations |
| --- | ---: | ---: | ---: |
| Main · 200 | 1,509 (86) | 128,836 (9,774) | 152,071 (12,725) |
| Branch · 200 | 1,405 (81) | 125,334 (9,771) | 196,549 (17,183) |
| Main · 57 | 1,431 (83) | 40,703 (2,523) | 54,397 (4,612) |
| Branch · 57 | 1,346 (80) | 40,352 (2,793) | 76,087 (7,197) |

I repeated the runs with the actual partitioned work policy and database accounting around `runPartitionedSearch`, including readiness, vocabulary and candidate selection. Each run used a fresh process, with sequential searches timed around retrieval only. This excludes the independent corpus scan, HTTP, session writes and rendering.

| Run | Statements | Returned rows | Scoring operations | Median ms | Max ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Main · 200 | 3,173 (150) | 138,849 (10,166) | 152,071 (12,725) | 731.0 | 1,726 |
| Branch · 200 | 3,147 (148) | 135,426 (10,166) | 196,549 (17,183) | 700.5 | 1,675 |
| Main · 57 | 3,095 (147) | 50,716 (2,915) | 54,397 (4,612) | 424.5 | 970 |
| Branch · 57 | 3,088 (147) | 50,444 (3,188) | 76,087 (7,197) | 412.5 | 1,147 |

At the normal limit, local median time was 731 ms on main and 700.5 ms on this branch in the last paired run. This small change is within the variation seen across runs. Counted scoring operations rose about 29%. Each passage is charged on first evaluation and cached within the request. All four runs completed inside the unchanged budgets. Local SQLite does not report D1 rows read. The outer counters and timings do not predict remote CPU or tail latency.

## Regression checks

- Node 22 passed workspace type checking, API lint, integration types, 4 contract checks, 89 source checks, 39 utility tests, 26 targeted retrieval tests, 1,104 behavior tests, 121 web tests, the framework check and the local production web build. Worker type generation matched the checked-in configuration. The supplied corpus evaluator used Node 24.1.
- Sixteen browser checks covered desktop and mobile search, result restoration, reader navigation and layout. A manual check with synthetic results also verified missing words and the paragraph link.
- One optional Assistant grounding test skipped without its external corpus. The golden ranking and graded relevance suites skipped because their expected local server on port 8787 was unavailable. Their fixtures and the pinned boundary data are unchanged.
- Updated the partition behavior test for the application cursor version. Updated the debug and phrase source checks for explicit Assistant routing, shared term groups and the required phrase path. Web source checks cover the shared stop list, API excerpts and legacy excerpt fallback. The layout test now expects “Top match” and relative labels. The schema and behavior tests cover both older responses and new term evidence. No existing ranking fixture was regenerated.
