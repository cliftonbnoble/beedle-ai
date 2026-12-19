# Private workspace recovery

This procedure covers the two-part private package built by the protected release job. A successful draft run tests local services. Hosted release requires a reviewed main revision, a manual first attempt, successful CI, and the owner's GitHub environment approval for each target. The 68-document pilot and the full 14,031-document rehearsal have separate infrastructure requirements. Never point a rehearsal at production storage.

## Prepare before opening the release gate

1. Record the current Pages deployment and serving member Worker, the exact revision and all private aliases. Under independent custody, verify the previous package against its original signed records and actually restore it to an empty location. Keep its settings, current roster, access rules and history root in their own protected stores. Never roll back membership or restore revoked access. Treat any older package with a separate machine module as a different format. Preserve that module and the original file list.
2. Verify the fallback can read the same approved manifest, physical bindings and document count. Preserve the complete rehearsal record. Bind its fingerprint through the reviewed rollback evidence. A full-scale deployment needs a compatible private fallback, including the verified prior deployment versions. If none exists, hold. Do not use an earlier public site for rollback.
3. Independently verify a dedicated private recovery bucket with no public address, custom domains, application bindings or corpus data. Decide retention, additional independent storage, access restrictions and cost first. Retain the previous compatible package until a replacement is independently recovered and accepted. The workflow cannot set a retention policy or delete objects. Review the [R2 lock settings](https://developers.cloudflare.com/r2/buckets/bucket-locks/) separately.
4. In each protected environment, pin WORKSPACE_RECOVERY_BUCKET and WORKSPACE_RECOVERY_PUBLIC_KEY as variables. Verify the Ed25519 public key (standard base64 DER SPKI) against an independent copy. Restrict changes to the protected settings. Keep the private signing key, R2 signing credentials and independent receipt writer outside Actions and both app runtimes. Use separate staging and production trust material.
5. Verify the metadata reader, deployment credential, account, partition bindings and reviewed release JSON separately. Never put private content in repository files, workflow inputs, logs, command arguments, caches or Actions artifacts.

## Two independent signatures

Use the reviewed module at [private-workspace-recovery.mjs](../../apps/api/scripts/lib/private-workspace-recovery.mjs) on the custodian's trusted machine. The release never receives a signing key. The examples below describe in-memory values in that module's API. Use a signer over the raw 32-byte signingBytes output, with standard padded base64 signatures. Do not sign a printed hex string.

**Before approving the waiting job**, check the exact run ID and revision, the entire private review and the prior restore evidence. Compute the scope from that independently checked review, account, bucket and decimal GitHub run ID string. Issue exactly three short-lived [R2 presigned URLs](https://developers.cloudflare.com/r2/api/s3/presigned-urls/) using the account's path-style S3 endpoint. Grant a PUT signed with host and If-None-Match set to *, a GET for the same object and a GET for the detached receipt at the object name plus .receipt. Sign the GETs with host only. Use the auto region, no extra query parameters, a lifetime of at most one hour and sufficient time for build, checks, custody and deployment.

```js
const scope = recoveryScope({review, run, account, bucket})
const grant = {put, get, receipt}
const {claim: permission} = grantMessage(scope, grant)
const signature = await independentSigner(signingBytes(permission))
const secret = JSON.stringify({...grant, signature})
```

Set only the target environment's WORKSPACE_RECOVERY_GRANT_JSON secret through a secure input stream before the job starts. Confirm no other release is waiting on that environment. Never reuse a grant across runs or targets. Confirm the signature covers the full review, including deployment baselines, identities, manifest, storage and recovery evidence. The runner validates all three capabilities and the permission signature before deposit.

**After deposit**, independently fetch the exact object. Compare the run's package SHA-256, inventory digest and byte count to the downloaded bytes. The Pages adapter can generate different output on a rebuild. Keep the received bytes. Only the member Worker and the allowed Pages files are included. The file index is regenerated. The job excludes build diagnostics, Wrangler settings, binding files and history secrets.

```js
const settings = {review, run, account, bucket, key: pinnedPublicKey}
const claim = inspectDeposit(settings, bytes, newEmptyPath, {artifact, bytes: length, sha256})
// Pause here. Inspect the recovered files and independently retain and verify the copy.
const signature = await independentSigner(signingBytes(claim))
const record = {claim, signature, digest: fingerprint(claim)}
```

Use fingerprint from [private-workspace-release.mjs](../../apps/api/scripts/lib/private-workspace-release.mjs). Store the record and original settings independently. Only after the custody checks pass, create the detached receipt once with a conditional write. Store exactly 88 ASCII bytes of base64 signature without a newline, BOM or encoding. Keep the independent record's digest with the release review and verify it against the recovery field of the deployed pair's receipt. Retain deployment identities separately. Remove obsolete environment grants after reconciling the run.

## Hold and restore

- Issue the package PUT once. On a successful response or a lost acknowledgement after transmission, reconcile with one full GET. Never replay a write. Any conflict, missing data, unexpected status, truncation, content mismatch, transport error before full send or malformed receipt stops the job. Only a missing detached signature is polled, with at most 24 reads at 15-second intervals. An unsuccessful deposit can leave an object requiring manual reconciliation.
- Before each application change, recheck the owner approval, main revision, review freshness, active deployment and restored bytes. A missing Worker acknowledgement or wrong serving version blocks Pages. If either change is uncertain, inspect the exact serving versions and restrict traffic. Do not rerun the job. Maintenance closure has its own owner approval and exact current Pages ID. It does not require a working archive service.
- To recover later, fetch the private package under separately authorized read access. Verify the pinned key, original settings and independent digest first. Use `recoverRetained(settings, bytes, newEmptyPath, record)` to restore into a new, private location. No signed URL is needed by this offline verifier. It rejects another run, review, account, bucket, signature or inventory. A local restoration cannot authorize an upload.
- On an approved isolated target, deny traffic, restore the member Worker first and verify it is serving before restoring matching Pages. Keep the session store isolated. Verify denial of mismatched versions, old endpoints, revoked accounts, cross-user history, unauthorized uploads and publishing. Check the ordered manifest on all 32 shards, ordinary and paginated searches, exact results, sampled original bytes, both researchers and the operator. Record the before, candidate and restored results and preserve failures. Remain closed on any mismatch.
