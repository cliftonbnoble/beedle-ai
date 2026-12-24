# Finding a remembered decision and checking what the judge decided

## What changed

A reader looking for a successful claim can be remembering a case where the same request failed. Keep that decision reachable. When a search describes an outcome, look for the disposition among passages already retrieved from the same decision and revision. Prefer a relevant ruling over a table of amounts requested. Link the reader to its paragraph when the source boundaries are reliable.

The search card can flag a different party, an opposite result or action, a split order, a failure of proof, a reported account, a request or an unclear result. A flagged card omits the relative match percentage and “Top match” label. Neither a missing caution nor a high lexical match certifies a ruling. Read the source for qualifications and appeals.

This is a conservative text heuristic. Only open keyword searches with applicable cues use the new selection. A place named in the reasons can also prevent inheritance from a conflicting heading. The selector leaves quoted searches and assistant retrieval alone, respects the heating evidence path and uses no new database reads. Old search sessions expire on a version mismatch. The recovery contract and corpus schema stay unchanged.

## Independent sample

The [v1 fixture](../apps/api/tests/fixtures/search-independent-v1.json) was committed in `9356099` before the application edits. Its 30 decisions span 21 partitions with five L and five T citations from each period before 2010, 2010–2018 and 2019 onward. The source frame was restricted to dated, single-document families with a standard citation and at least five active passages. Prior review samples, the small preview set and the families among the earlier audit's first pages were excluded. Within each stratum a seeded hash of the document ID determined a shortlist of six. Five with usable details were selected after reading the sources.

Each decision has a short fragment, a paraphrase, a direct citation and one or more source anchors. Twelve also have paired prompts that change a factual relationship or outcome. These prompts are synthetic. The fixture contains no reader search history. Its checksum test guards against silently replacing hard questions.

These examples cover a limited range of wording. This set measures whether a *particular remembered decision* can be found. Other decisions may also be relevant. The sample excludes linked case families, so it cannot measure duplicate crowding. Review of intermediate results informed additional safeguards for specific amounts, dates and split requests. Treat v1 as a regression suite from now on. Draw fresh families for the next independent evaluation.

## Local findings

Compared with #62 (`0c13f8d`), the same 14,031 documents and 466,210 indexed passages were searched across all 32 local partitions. The reader used both trusted and provisional content, a page of 12, up to 200 returned decisions and 1,200-character expanded previews.

| Search form | Questions | Target first | Target on page one | Target anywhere returned |
| --- | ---: | ---: | ---: | ---: |
| Remembered words | 30 | 4 | 11 | 25 |
| Paraphrase | 30 | 0 | 1 | 7 |
| Source-supported prompt | 12 | 3 | 7 | 9 |
| Reversed fact or outcome | 12 | 2 | 8 | 10 |
| Citation | 30 | 30 | 30 | 30 |

These counts held on both versions. A reversed prompt can reasonably find the same decision. Judge the displayed evidence separately. In particular, 8/12 is a retrieval count and says nothing about whether eight reversed assertions are correct.

**The main weakness is finding decisions from unfamiliar wording.** In 23 of 30 paraphrases the target was absent from the entire returned list. Another six targets were below page one. For the next retrieval experiment, trace where targets disappear before changing scoring. Measure discovery, retention through the result cap, rank and supporting text separately. Use new cases and include subject-matched decisions with different dates, parties and remedies.

### Passage checks

Across all 258 searches, all 37,318 returned decision positions were unchanged, as were first-page scores and the number of SQL statements on every query. Of 2,508 first-page cards, 51 showed a different short excerpt and 26 linked to a different chunk. Twelve searches changed their leading excerpt. The original 26 searches kept their first-page links and leading excerpts.

A caution appeared on 40 leading results and 566 first-page cards overall. Of those cards, 409 used the general unclear-outcome notice. This sample intentionally includes many difficult or reversed prompts. Measure warning fatigue with reviewers before treating these rates as typical reader behavior.

For the eight reversed prompts with a page-one target, three target cards flagged a possible opposite outcome and three flagged uncertainty. Two received no caution, including the direction of utility liability in T061263 and whether a rent increase was lawful in T141591. Two out of seven source-supported targets on page one also carry an uncertainty notice. Those are important checks for over-warning.

The exact reference-passage count on page one went from 7 to 6 for source-supported prompts and from 8 to 7 for reversed prompts. Both changes were L230536. The original paragraph and the new order both describe a denial for missing permits. The new order names the electrical and plumbing permits, while the original names the extension request more explicitly. The frozen reference still points to the original. Nine of eleven fragment hits and the single paraphrase hit on page one retained reference passages.

The 258 distinct questions included these 114 prompts, the familiar 26, 48 earlier fact questions, 20 adversarial questions, 24 earlier citation controls and 26 prior incident checks. All 54 dedicated citation controls put the target first. The broader run used the local reader search service without sessions. Its 114 overlapping cases were checked against the standalone runner below. The temporary harness and raw decision text stay outside the repository.

### Six previously flagged first results

| Decision | Local review of the first result |
| --- | --- |
| T011017 | The preview moves from the history of additional fees to the conclusion that the increase was null and void. It flags a possible opposite outcome. |
| T240533 | The excerpt identifies the tenant as the party receiving relief and prompts the reader to check the party. |
| T161948 | The short excerpt centers on the failure of proof. It makes no inference about which party ultimately prevailed. |
| T220274, alternate housing | The request table gives way to the judge's finding about proof of alternate housing or heat. It does not establish the outcome of every expense. |
| T230328 | The order shows both the boiler-noise grant and the construction-music denial together, with a mixed-outcome caution. |
| T220274, rooftop | The valve result remains a partial match. The missing-word line identifies the absent rooftop and deck detail. The roof location remains unsubstantiated. |

This is a review of known examples. The notices and anchor changes are observable differences. There was no new blind judicial grading or hosted validation. A caution may still be overinclusive. The selector cannot find a missing ruling if no relevant passage was retrieved, and a finding in another part of a case can change the interpretation.

## Run locally

With workspace dependencies installed, use a Node version supporting `node:sqlite`. Supply a JSON array of the 32 absolute paths to closed local SQLite copies in partition order, 00 through 31. From the repository root run

```sh
node --test apps/api/tests/search-independent-benchmark-behavior.test.mjs
pnpm --silent --filter @beedle/api benchmark:search "$LOCAL_PARTITION_PATHS" > "$LOCAL_REPORT"
```

The [runner](../apps/api/scripts/search-independent-benchmark.mjs) opens SQLite read-only with query-only mode. It verifies partition assignments, corpus totals, unique target citations and all 34 active reference anchors. It rejects open WAL or journal files. It uses the partitioned keyword pipeline with local bindings and a synthetic manifest. It needs no Cloudflare account or running application. Keep the path list and per-case report private.

Compare the same fixture fingerprint and input snapshot across runs. Match rows by target and type. A null rank means absent within the returned cap. Compare `resultHash` for the entire ordered document list, `pageHash` for first-page documents and anchors, and `excerptHash` for the first short excerpt. Inspect `first` and `evidence` for the leader and `targetPassage` and `targetNotice` for the intended decision. A reference-anchor hit is an exact match to one preselected passage. Other passages can prove the same fact. Citations may link to metadata and should be judged on identity.

For a fresh review, label the evidence without showing reviewers which version produced it. Separate supported, partial, opposite and unclear findings. Verify the actor, affected service, time period, remedy and any limiting language in the source. Track unsupported warnings and losses of correct evidence as well as gains.

## Follow-up on the 29 paraphrase misses

This follow-up compares the evidence-only version in `b1bde6d` with broader keyword retrieval on the same read-only local corpus. The earlier tables above describe the baseline.

### Where the remembered decision went

I traced the target IDs through the partitioned search service before changing discovery. Of the 30 original paraphrases, 17 targets were absent from their partition's candidate list. Six more made that list but missed the combined 200-decision cut. Six survived at positions 20, 29, 35, 47, 51 and 138. One was already on page one.

The first pass favors the four rarest terms. A word that the sample has never seen gets a high rarity score. An uncommon paraphrase may also be real vocabulary and still never appear in the intended decision. For 19 of the 23 targets excluded before scoring, at most one of the four selected words matched directly anywhere in the decision, including word endings. For 11 of those 19, none matched. For example, the roof question used “split”, “unevenly”, “among” and “size”. It omitted “roof” from that first group. These counts diagnose vocabulary mismatch. They do not prove that those four terms alone caused every miss.

### What the new version does

For longer factual searches the existing query can also return up to 16 decisions per partition from the best 100 full-text passage hits using a broader set of informative words. The same active-source and publication restrictions apply. With fewer than 20 strict hits, rank up to 80 additional unique candidates alongside the original pool. Final results still stop at 200. Distinct direct matches in a passage and an adjacent pair of uncommon words receive extra weight. Repeats of one word earn no extra credit. This uses the existing indexes and work limits. Extra candidate processing can increase work even though the additional discovery runs within the same statement.

A prototype replacing the original candidates lost useful decisions. Another applied coverage scoring too broadly and moved a reversed-outcome target from first to 44th. The final version keeps the original pool and excludes recognized judicial, actor and other structured evidence questions from this broadened path. No case identifiers, example-specific vocabulary or per-query overrides enter the search logic.

### Local results

| Questions | First page before | First page after | Anywhere before | Anywhere after |
| --- | ---: | ---: | ---: | ---: |
| Original 30 paraphrases | 1 | 3 | 7 | 8 |
| Separate 24 paraphrases | 6 | 8 | 10 | 15 |
| Original 30 fragments | 11 | 11 | 25 | 25 |
| Earlier 48 fact questions | 14 | 14 | 26 | 27 |
| 12 supported questions | 7 | 7 | 9 | 9 |
| 12 reversed questions | 8 | 8 | 10 | 10 |

All previously successful first-page targets in these groups remained on page one. L991520 rose from absent to fifth and L162050 from 51st to 11th. On the separate set L141827 rose from absent to third and T191612 from 29th to third. The outdoor painting and smart meter excerpts show the remembered facts. The contractor excerpt is partial. The result for a late-payment penalty formerly at 138 disappeared from the returned 200. Its old preview matched only “owner”. Other below-page-one losses include 47th to 95th for utility charges and 26th to 54th for a waiting landlord. There is substantial room for improvement.

The 282-question comparison includes the earlier 258 and 24 additional paraphrases. The familiar 26 retained their first-page decision IDs in order. The 20 adversarial questions retained their first decisions. The 24 new citation checks are separate. Both versions returned all 24 on page one and 23 first. T250115 remained second behind a decision citing it. The two paraphrase sets are small samples, and the cases were inspected during development. A blind review on new case families is needed to estimate how often judges see better results. For 43 of the 54 paraphrases the remembered decision still misses page one. The next investigation should separate wording with no shared concepts from cases where useful evidence is distributed across passages. Review relevance for competing decisions too.

### Reproduce the additional sample

The [transfer fixture](../apps/api/tests/fixtures/search-transfer-v1.json) uses four further single-document families per L/T and date stratum, excluding the earlier draw and families already seen on the first pages of the original independent suite. The questions were written from source passages and frozen before testing. The source anchors and citations are for evaluation only. The same local command accepts a second switch.

```sh
pnpm --silent --filter @beedle/api benchmark:search "$LOCAL_PARTITION_PATHS" --transfer > "$TRANSFER_REPORT"
```

## Open recall and repeated citations

Run the 48 additional synthetic recollections against closed local copies of all 32 partitions.

```sh
pnpm --silent --filter @beedle/api benchmark:search "$LOCAL_PARTITION_PATHS" --recall > "$RECALL_REPORT"
```

The [recall fixture](../apps/api/tests/fixtures/search-recall-v1.json) contains two groups. The first 24 questions cover eight preselected subjects, from structural work to translation. The next 24 come from passages in findings of fact sampled across the L and T series and three date bands without subject selection. The two groups exclude previously sampled decision families. Questions approximate remembered details, including imprecise wording and inferences. Review the source before treating any detail as a finding.

Eight of the 48 citations identify multiple documents in the local reference corpus. The runner checks the SHA-256 hash of the original document ID before counting a hit or verifying its reference passage. It never supplies the expected identity or passage to search. This mode measures paraphrases only. The older suites retain their unique-citation checks.

Compare both first-page retrieval and first-page reference passages. Inspect displaced results and contradictory outcomes separately. These prompts have now been evaluated and should serve as regression cases. Use new families for independent validation of further ranking changes.
