# Why some sentence searches slowed down

## Combined result against the preview revision

Most of the extra time after #41 went into choosing which decisions to rank. The largest measured saving came from removing redundant work in a separate substring lookup. The optimizations below are confined to the local branch `codex/sentence-search-performance`. They are separate from the API release.

I ran the original 26 synthetic searches twice per version over 32 read-only local snapshots covering 14,031 published decisions and 466,210 passages. I compared the combined optimizations with the file tree at `edd3f62`, which includes [#41](https://github.com/cliftonbnoble/beedle-ai/pull/41) and the exact citation fix in [#42](https://github.com/cliftonbnoble/beedle-ai/pull/42). Across 52 paired searches the experiment was faster in 43. It saved an average of 465 ms per search. All 4,565 ranked results in each pass and all first pages were identical, including order, scores, snippets and missing words. These measurements exclude the hosted service.

| Local measurement | Preview revision | Experiment | Change |
| --- | ---: | ---: | ---: |
| Mean per search | 4.71 s | 4.24 s | -9.9% |
| Median | 4.70 s | 4.07 s | -13.5% |
| 95th percentile | 8.30 s | 6.67 s | -19.6% |
| Slowest | 8.85 s | 6.89 s | -22.1% |
| Candidate selection across 52 searches | 110.28 s | 106.62 s | -3.3% |
| Substring lookups across 52 searches | 62.03 s | 40.77 s | -34.3% |
| Statements | 16,452 | 16,452 | 0.0% |
| Rows returned | 353,376 | 349,821 | -1.0% |
| Scoring operations | 539,094 | 539,094 | 0.0% |

| Examples, two runs each | Preview mean | Experiment mean | Change |
| --- | ---: | ---: | ---: |
| Entry without notice | 8.23 s | 6.72 s | -18.4% |
| Roommate moved out | 8.57 s | 6.32 s | -26.3% |
| Security deposit withheld | 6.59 s | 5.99 s | -9.2% |
| Leaking roof | 6.22 s | 5.51 s | -11.4% |
| Winter heater | 4.34 s | 3.53 s | -18.6% |
| Broken refrigerator | 2.65 s | 2.56 s | -3.6% |
| Kitchen window mold | 4.97 s | 4.37 s | -12.0% |

Mean search time fell 12.0% on the first pass and 7.5% on the reverse pass.
Each search has just two observations per version. The 95th percentile is the third slowest time out of 52. Some cases vary substantially between repetitions. These measures cannot establish a production latency target or independently judge relevance.

## Checks on slower queries

Twenty of 26 sentences were faster on average over the first two passes. I repeated each of the six slower cases four more times per version in alternating order. The extra runs are reported separately so they do not change the weight of these searches in the main comparison. The ranked results and first pages still matched in every pair.

| Search | Initial mean change | Repeat mean change | Faster repeats |
| --- | ---: | ---: | ---: |
| Rats in garage | +17.0% | -1.8% | 2/4 |
| Three weeks without hot water | +3.0% | -4.7% | 3/4 |
| Kitchen cockroaches | +22.8% | -23.1% | 3/4 |
| Bathtub sewage backup | +21.9% | +1.6% | 2/4 |
| Bed bugs in mattress | +18.9% | -6.0% | 3/4 |
| Two months without a stove | +0.3% | -6.4% | 3/4 |

The largest initial slowdowns did not persist. The bathtub backup example still averaged 1.6% slower in the repeats and split the four pairs evenly. The initial pairs remain in the overall figures. With six observations per version for each of these queries, a change in either direction can still be noise.

## Investigation history

The comparisons below were run separately using the same paired measurement procedure as the combined result above. Compare the two versions within each experiment. Absolute clock times vary across runs.

## Where the extra time went

I compared `df34adc` with the search merge at `4d388ae` on eight diagnostic sentences. They covered entry without notice, a roommate moving out, upstairs noise, return of a deposit, roof repairs, garbage pickup, kitchen mold and a barking dog. Each version ran once per sentence with database timing and CPU sampling turned on.

| Total time over the eight searches | Before #41 | With #41 | Difference |
| --- | ---: | ---: | ---: |
| Selecting candidate decisions | 21.86 s | 27.83 s | +5.97 s |
| Looking for substrings in scoped results | 17.34 s | 17.68 s | +0.34 s |
| All vocabulary queries | 0.03 s | 0.22 s | +0.18 s |
| Outside the timed partition SQL calls | 8.84 s | 8.77 s | −0.07 s |
| End to end, including other SQL | 53.18 s | 59.50 s | +6.32 s |

About 95% of the net increase in this sample was in candidate selection. It is a small diagnostic sample with local SQLite timings. The counter for scoring operations grew substantially in the original evaluation, but it counts operations with different costs. Using that counter alone would point away from the largest observed delay.

The selection statement prioritizes passages where all chosen terms occur, followed by passages with two matching concepts and then other substring or metadata matches. In the merged code, the broader ranked query can repeat a word and several of its endings in multiple combinations. For the entry example, 375 distinct decisions from the strongest group survived the partition limits. The caller can accept 200. For the roommate example only 121 did, so that search still needs the broader matches.

## First two changes tested locally

1. Count accepted candidates after each partition's visibility, routing and result limits. After 200 stronger results, omit the broad fallback on newly started partitions. After 200 all-term hits, also give the pairwise query a zero limit. This is valid because discovery orders the three groups before comparing rank or date. Every partition still runs the strongest lookup and readiness check. Quotes, selected-document lookups and Assistant discovery keep their existing paths. The amount of saved work can depend on which databases finish first.
2. For partitioned substring retrieval, apply the same bound document list to the index identity used by the join. This lets SQLite reject a hit before opening its document. Both search channels still join to the document and apply publication, generation and user filters.

No new statements, schema changes, index changes, extra bindings, ranking version changes, or increased work limits were required. The optimization uses only request-local counts.

## First experiment with two optimizations

Both versions ran all 26 original synthetic sentences twice. They opened 32 local database snapshots read-only, with 14,031 published decisions and 466,210 passages. The first pass alternated which version ran first. The second reversed query order and swapped the order of the versions for every pair. Both versions had a warm-up. Search used keyword retrieval, the provisional corpus, an API page of 12, 1,200-character snippets and the existing 200-decision limit. Sessions used an in-memory test store.

All 52 pairs matched exactly. For each pair I compared serialized ranked results at every returned position as well as the first API page. This covers the ordering, scores, passages, missing-word data and snippets of 4,565 query–decision pairs per pass. Session IDs and expiry times were excluded. Matching on this set cannot guarantee parity on other corpora.

| Local API measure | Merged #41 | Experiment |
| --- | ---: | ---: |
| Mean | 4.61 s | 4.50 s |
| Median | 4.26 s | 4.29 s |
| 95th percentile | 7.50 s | 6.74 s |
| Slowest | 7.97 s | 7.71 s |
| Database statements per 26 searches | 8,226 | 8,226 |
| Rows returned per 26 searches | 176,688 | 174,920 |
| Scoring operations per 26 searches | 269,547 | 269,547 |

The experiment was faster in 31 of 52 pairs. Total time dropped 2.3%, with gains of 1.4% and 3.3% in the two passes. The median rose 31 milliseconds and the 95th percentile fell 757 milliseconds. With only 52 observations per version, the latter is just the third slowest observation. The result suggests an improvement in some slow searches, with no reliable general speedup.

The refrigerator query slowed from 3.72 to 5.27 seconds on average in the two passes. In six additional alternating pairs, the medians were 2.31 and 2.25 seconds, respectively. Neither version skipped a discovery step for that query. The large initial slowdown did not reproduce.

I repeated the three largest original slowdowns four more times each. The entry search was faster in every pair, down 10.1% on average. The roommate search was 1.5% slower and the deposit search 6.3% slower on average. All returned results were identical. The latter two searches seldom find 200 matches with every term, so skipping weaker alternatives helps them less.

## What to avoid

Removing word forms that already contain a shorter variant made the ranked substring lookup faster in a small trial. It also displaced 40 of 200 candidate decisions on the roommate query and 52 of 200 on the deposit query. Even if the same substrings can match, changing the full-text expression changes how repeated terms contribute to rank. I discarded that change.

## Follow-up tests

### Sorting the filtered hits

All 32 snapshots use the default BM25 formula on both passage indexes. On ordinary sentence searches I asked SQLite to use that formula explicitly. Its query plan changes from ordering the virtual table's full hit stream to sorting after the joins and eligibility checks. The number of SQL statements and maximum returned candidates stay fixed.

In a trial with seven queries, eight partitions each and two orders of execution, the original selection SQL took 3.82 s and explicit BM25 took 2.82 s. The selected IDs and ranks matched. After combining this with the first experiment, I repeated the 26 paired full searches twice against the version with the citation fix. Average time improved 2.95% and all results matched. That is a much smaller effect than the isolated SQL comparison suggests.

The roof, winter heater and refrigerator timings had large outliers. Four more paired runs of each did not reproduce those slowdowns. In these repeats, the entry and deposit examples improved in all four runs, by 17.4% and 10.6% respectively on average. The roommate example still averaged 1.3% slower. Cache effects and differences between queries make single examples unreliable.

### Avoiding a redundant lookup

The next stage does an unranked substring search of bodies and metadata. The query includes the entire sentence as an OR alternative to several individual words. A row containing the full phrase already contains each shorter substring. This lookup orders IDs by row number. Omitting the redundant term here keeps the same IDs and leaves the full list of terms available for scoring. This reasoning is specific to the unranked SQL lookup.

Across eight slow and representative sentences, I tested the actual SQL from ten partitions each, twice in opposite orders. It returned identical rows in all 160 pairs and took 684 ms combined, down from 1,098 ms. This measures only the extra lookup after candidate selection.

## Verification

The API behavior, source, phrase and queryability suites passed 1,209 tests on this local branch. One optional Assistant test lacked its separate fixture. Type checking and lint passed. All six retained preview searches also returned the expected decisions in a read-only replay restricted to the preview document membership. The protected release runs on the API from main. It excludes this performance experiment.

## Limits

These are local SQLite measurements. They exclude Worker networking, D1 queuing and remote execution. The adapter counts rows returned to the application. It cannot measure how many rows D1 reads internally. Hosted preview has only 68 decisions. Use it to check correctness and measure API behavior at that size. A representative hosted performance test would require a larger, separately authorized preview corpus. No query logging is needed for this experiment.
