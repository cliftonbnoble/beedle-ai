# First protected installation rehearsal

The protected upgrade job requires a prior private Pages deployment and matching member Worker. A new private installation starts without that pair. Never fill the missing records with a public version, a pilot receipt or a rehearsal result. Keep the normal rollout and [recovery gates](recovery.md) intact.

This procedure runs in isolated staging. It exercises the app on loopback with local D1 and R2. It has no Cloudflare deployment operation, no production approval and no path that emits a release receipt. Both role credentials and the history secret are synthetic. The hosted pilot has its own separate 68-document data set.

## Run the release tests

Use the two private Pages builds in [CI](../../.github/workflows/ci.yml) with Node 22, the pinned pnpm version, a frozen install and the test Chromium version. The API test needs the temporary production-shaped static directory and the private preview build in the normal static output location. From apps/api, with BEEDLE_TEST_PRIVATE_PRODUCTION_STATIC pointing to that temporary directory, run the following command.

```sh
node --test --test-timeout=210000 tests/workspace-pages.integration.mjs
```

Check that the **first private installation** subtest actually ran, with all seven interruption and refusal cases. Running without the second build omits that profile. Each nested case belongs to the current recovery test, so it can complete before the parent exits.

1. Start [the test driver](../../apps/api/tests/helpers/first-protected-install.mjs) with only the maintenance module. Check 11 paths, including an asset, signed-in gateway routes and upload and publication paths. Each must return the fixed private, non-cacheable 403 response without setting cookies or redirecting.
2. Verify the exact pair, revision, roster, history key reference, manifest, 32 distinct shard names, source store, service binding and archive bytes. Restore from the retained package into an empty location. Reject the original directory as its own backup.
3. Attach the member behind maintenance. Keep all 11 checks closed. Check the shard counts and source references before enabling the site. These fixtures contain 14,031 synthetic rows pointing to a shared synthetic body. Run the separate private corpus check with individual verified bodies before any release.
4. Install the matching protected site. Check the served revision and searchable total, anonymous and removed users, researcher restrictions, retained source, hidden document and restored history behavior. Check artifact identity again. Transition to the normal upgrade and rollback tests only after acceptance.
5. Exercise altered bytes, the wrong history key, reuse of the original as a backup, interruption after member installation, a missing source, an unexpectedly admitted removed user and a lost final acknowledgment. Each case must leave the emulator in verified maintenance. If closure itself fails, report an unknown state. Never replay an ambiguous hosted write.

The browser tests use an injected local issuer and real browser navigation. A synthetic example passing does not establish that real users are enrolled correctly. The private full-data drill must separately check original hashes and versions, ordered search results, filters, saved pagination, account isolation, source exclusions and a fresh-process recovery without the primary package store.

## Before proposing a hosted first installation

- Confirm a separately isolated target and its capacity before authorizing resources. Do not use live storage for staging. [Free D1 limits](https://developers.cloudflare.com/d1/platform/limits/) cannot host this 32-database topology. A first installation on a hosted target needs separate review.
- Inventory old aliases and version-specific URLs as well as the stable address. [Turning off branch builds](https://developers.cloudflare.com/pages/configuration/branch-build-controls/) only affects future builds. Validate an Access challenge on retained addresses. Record the canonical deployment, latest deployment and active Worker versions separately.
- Keep branch previews free of variables, secrets, databases and services. Verify the shared Git build switch, production and preview switches, failure modes and current serving identity independently. [Fail closed](https://developers.cloudflare.com/pages/functions/routing/) is mandatory for the protected pair. Cloudflare rejected unequal preview and production failure modes on the existing linked project. Defer shared controls until explicitly authorized. Never weaken a guard to match the current site.
- Verify the effective Access application and policy, including all path overrides. Test signed-in researchers, a removed user and the separate operator. Confirm an independent recovery administrator. Keep the member private with no public Worker address, old API bypass or custom-domain shortcut.
- Confirm independent private storage and custody before pinning the owner's staging public key. Independently verify its SHA-256 fingerprint. Separate production trust from staging. Never put a private signing key into the app, repository, Actions or chat. Verify the run-specific grant, archive bytes and signed receipt under [the recovery procedure](recovery.md).
- Require a separate change review for the hosted cutover. Hold traffic behind Access and maintenance while preparing the private member and the site at the existing address. Verify the active API and Pages pair on an authorized, restricted route before allowing users in. Record the protected baseline only from verified hosted state. If a step is ambiguous, inspect the exact attempted operation and keep traffic closed. Restore only a verified compatible protected pair, preserving current authorization, history and the corpus. Never roll back to public access.

The hosted workflow still has only two normal release targets. Do not dispatch a production promotion as a substitute for the installation rehearsal.
