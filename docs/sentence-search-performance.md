# Sentence search timing on all 32 partitions

The slowest example was “landlord entered the unit without notice”. Even when strong matches could fill all 200 places, the search kept looking for weaker matches on other partitions. This local experiment stops doing work that cannot affect the result. All partitions still participate, including those that finish late.

The release at [#41](https://github.com/cliftonbnoble/beedle-ai/pull/41) is the comparison baseline. The performance changes below have not been deployed.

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

## Changes tested locally

1. Count accepted candidates after each partition's visibility, routing and result limits. After 200 stronger results, omit the broad fallback on newly started partitions. After 200 all-term hits, also give the pairwise query a zero limit. This is valid because discovery orders the three groups before comparing rank or date. Every partition still runs the strongest lookup and readiness check. Quotes, selected-document lookups and Assistant discovery keep their existing paths. The amount of saved work can depend on which databases finish first.
2. For partitioned substring retrieval, apply the same bound document list to the index identity used by the join. This lets SQLite reject a hit before opening its document. Both search channels still join to the document and apply publication, generation and user filters.

No new statements, schema changes, index changes, extra bindings, ranking version changes, or increased work limits were required. The optimization uses only request-local counts.

## What changed for users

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

## Limits

These are local SQLite measurements. They exclude Worker networking, D1 queuing and remote execution. Rows returned to the application are different from rows read inside a database. Hosted preview has only 68 decisions. Use it to check correctness and measure API behavior at that size. A representative hosted performance test would require a larger, separately authorized preview corpus. No query logging is needed for this experiment.
