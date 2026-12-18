# Protecting the older Beedle API preview

**Local change only.** Do not merge independently of the Access switch. The existing job on main uses ordinary anonymous API requests. This candidate requires Access before calling Wrangler. Rehearse under an exclusive preview release window. The separate owner pilot, its branch and its private API stay independent.

## Why the order matters

The target is the base name of the preview Worker, not a versioned preview URL. The [workers.dev routing settings](https://developers.cloudflare.com/workers/configuration/routing/workers-dev/) must agree with future Wrangler deployments. A wildcard on version URLs does not cover the base host. The new check uses a [service token](https://developers.cloudflare.com/cloudflare-one/access-controls/service-credentials/service-tokens/) restricted by an Access Service Auth policy. The Cloudflare account API token stays on control-plane calls. No service credential belongs in the web build, Worker settings, logs or evidence.

| Caller | Contract to keep |
| --- | --- |
| Protected api-preview job | Both readiness checks, positive, negative and filtered searches, exact source hashes and revision checks. GET a non-sensitive health response before deployment to prove that Access and the API both work. |
| Optional Assistant release | Preserve the CORS preflight, rejected method, wrong origin, missing marker, two empty upload controls, cited answer and original hash. The two upload requests are fixed at empty JSON. A login page or an edge denial cannot stand in for application rejection. The existing operator itself stays behind its own policy. |
| Older Pages release alias | It uses the workers.dev API cross-origin. Browser preflights omit cookies and the ordinary chat request explicitly omits credentials. The operator portal uses a separate host. The Node tests cannot prove the browser path. |
| Staging operator | The research call is a named Worker service binding. Do not replace it with a direct HTTP call. Recheck both directions with staging fixtures. |
| Isolated owner alias | Its same-origin gateway uses a separate, non-public service. Never give the shared Pages project a binding to this service. |
| Production | No change to target, smoke plan, checks, permissions, deployment or credentials. No production dispatch. |

## Sequence for a separately authorized switch

1. Check the base revision and GitHub protections again. Confirm no queued, paused or in-flight preview release or older workflow rerun can race the change. Record the current policy, Worker versions, rollback artifacts and alias. Freeze only the legacy preview release lane. Never use the historical rollback service that shares live data.
2. Confirm the owner-only alias can serve the intended browser tasks. For old Pages clients that still need the API, arrange an approved same-origin handoff and test it before changing the base policy. Do not assume a login on one origin authenticates the other. See [Cloudflare Access CORS behavior](https://developers.cloudflare.com/cloudflare-one/access-controls/applications/http-apps/authorization-cookie/cors/). Do not copy a service credential into a browser, expose a shared proxy, or bypass Access for OPTIONS. Leave the switch pending if the old client is still required and cannot work.
3. Review the exact local diff, including workflow source. Require green CI and protected environment review. Provision a dedicated short-lived machine credential with an expiry owner and rotation date. Put its two values only in the encrypted api-preview environment secrets named `BEEDLE_PREVIEW_CLIENT_ID` and `BEEDLE_PREVIEW_CLIENT_SECRET`. Do not use repository-wide secrets. Do not echo or supply credentials on the command line. Review the effective rule scope independently. A client-side allowlist does not constrain an issued token at the edge.
4. Verify the proposed Access policy on a permitted isolated target first. Cover the exact preview hostname including the root and all paths. Exclude production, other apps, the upload operator and the pilot. Require a separate machine policy for just the needed paths and an exact Google owner rule wherever a human is permitted. No organization-wide grant, broad service-token selector or bypass. Ensure signed-out probes get the team login for the same host. If a service-only rule instead returns a generic 403, hold for review. Do not teach the verifier to accept a generic error.
5. In the coordinated window, activate the reviewed preview policy and test the candidate from the reviewed checkout with the credential injected securely. Run `node apps/api/scripts/check-preview-access.mjs`. It performs signed-out GETs first, then a credentialed health GET. No upload, case read, API deployment or account token is required for this command. Confirm the edge logs show the expected service identity and no additional principals. Test denial with an invalid and an expired credential separately. Verify actual methods and alternate host coverage separately.
6. Before resuming releases, run the existing semantic checks against the current preview revision with the protected preview plan. Exercise the Assistant canary and CORS controls on the real edge, including the authenticated OPTIONS response. Confirm no private details in output. Complete the separately approved preview-only merge and run the protected job at its reviewed head. Verify the expected version, 32 staging bindings and 68 documents, signed-out denial, operator isolation and browser journey again. Do not dispatch production. Retain the old workflow and version records.
7. If any check fails, hold preview dispatches and leave Access enforced. Keep the isolated owner alias available. Restore only a previously reviewed, protected and data-compatible preview version if necessary. Verify its credentials and all denials again. Revoke only the new credential if it is suspected compromised. A public rollback, unprotected release or operator permission change is outside this plan.

## Reproduce without accounts

Use the locked dependencies and Node 22. From apps/api run the following.

```sh
node --test tests/deploy-workflow-source.test.mjs tests/tooling-contracts.test.mjs tests/preview-release-transport-behavior.test.mjs tests/public-assistant-release-behavior.test.mjs tests/release-readiness-behavior.test.mjs tests/partition-release-behavior.test.mjs tests/reviewed-upload-release-behavior.test.mjs tests/workspace-release-behavior.test.mjs
```

These are synthetic and local SQLite checks. They do not establish policy coverage, token issuance, the browser session, live service routing or the hosted deployment result.

On 18 December the local run passed 61 tests with zero skipped. The router test used the original API code with 32 in-memory databases, a synthetic Access challenge and model, and a synthetic source. It checked one cited answer, one exact source download, the original negative controls and unchanged SQLite change counters in all 32 stores. The standalone check separately refused missing credentials before network access. The actual preview Access switch remains pending.
