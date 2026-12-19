# Private preview API permissions

[Design and rollout](README.md) · [Implementation review prompts](implementation-review-prompts.md)

**Staging authorization contract.** The inventory comes from the exported `routeInventory` in [apps/api/src/index.ts](../../apps/api/src/index.ts) with the route set first reviewed at tree `304605d`. It describes 70 method and path combinations registered by that router. It makes no claim about what a remote caller can reach today. The line links refer to the inspected checkout.

No anonymous grants. Every category is denied by default. The columns describe separate checks. A route's present cost bucket controls spending, never permission. A grant also needs the correct environment, identity type, object eligibility and rollout flags. No role can override the read-only corpus policy.

| Route class | Count | Rule |
|---|---:|---|
| Member | 6 | Verify publication and scope on each request. Assistant retains the model budget. |
| Summary | 1 | Return only the reviewed summary fields through a member-facing alias. |
| Probe | 2 | The preview service identity can reach readiness. The optional health route stays closed. |
| Staff | 23 | Deny on the member gateway. Require a separate staff grant before exposing any route. |
| Export | 2 | Keep disabled for members and ordinary staff. Require a separate audited export grant. |
| Off | 36 | Keep closed on this API for the read-only release, even for signed-in users. |

**Staff** is a review queue for permissions, not one role that unlocks all rows. For launch keep these blocked at the general gateway. Before restoring a required staff action, assign one specific capability, such as diagnostics, draft review or maintenance inspection, to the smallest group with a demonstrated need. Preserve any required internal service workflows with an explicit machine identity after inventory. Upload intake is a separate protected service. A matching path on this API does not give permission to call it.

**CI column** identifies a proposed upper bound for release checks on a separate, authenticated entry point. Readiness, search, source and chat must use the existing release checks. Scope original downloads and the chat question to the approved canary data. Include health only if required by the audited release tooling. Tests of denied routes should still see denial. Do not grant access just to recover a historical status code.

| # | Method | Existing route | Cost today | Route class | CI positive check |
|---:|---|---|---|---|---|
| [1](../../apps/api/src/index.ts#L115) | GET | `/admin/search-index/recovery` | review-read | Staff | — |
| [2](../../apps/api/src/index.ts#L116) | GET | `/admin/search-index/coverage` | review-read | Staff | — |
| [3](../../apps/api/src/index.ts#L117) | POST | `/admin/search-index/rebuild` | admin-write | Off | — |
| [4](../../apps/api/src/index.ts#L118) | POST | `/admin/search-index/rebuild/step` | admin-write | Off | — |
| [5](../../apps/api/src/index.ts#L119) | GET | `/admin/search-readiness` | review-read | Staff | — |
| [6](../../apps/api/src/index.ts#L120) | GET | `/admin/search-index` | review-read | Staff | — |
| [7](../../apps/api/src/index.ts#L121) | POST | `/admin/search-index/step` | admin-write | Off | — |
| [8](../../apps/api/src/index.ts#L123) | GET | `/admin/operations/health` | review-read | Staff | — |
| [9](../../apps/api/src/index.ts#L133) | GET | `/admin/release-readiness` | review-read | Probe | Readiness |
| [10](../../apps/api/src/index.ts#L134) | GET | `/health` | free | Probe | Closed |
| [11](../../apps/api/src/index.ts#L145) | GET | `/ingest/requests/:requestId` | review-read | Off | — |
| [12](../../apps/api/src/index.ts#L146) | POST | `/ingest/decision` | ingest | Off | — |
| [13](../../apps/api/src/index.ts#L147) | POST | `/ingest/decision-upload` | ingest | Off | — |
| [14](../../apps/api/src/index.ts#L148) | POST | `/ingest/law` | ingest | Off | — |
| [15](../../apps/api/src/index.ts#L149) | POST | `/decisions/:documentId/approve` | admin-write | Off | — |
| [16](../../apps/api/src/index.ts#L156) | GET | `/decisions/:documentId/chunks` | review-read | Member | — |
| [17](../../apps/api/src/index.ts#L161) | GET | `/admin/ingestion/:documentId/source` | review-read | Staff | — |
| [18](../../apps/api/src/index.ts#L162) | POST | `/search` | search | Member | Search cases |
| [19](../../apps/api/src/index.ts#L163) | POST | `/search/browse` | browse | Member | — |
| [20](../../apps/api/src/index.ts#L164) | POST | `/admin/retrieval/debug` | search | Staff | — |
| [21](../../apps/api/src/index.ts#L165) | GET | `/admin/retrieval/documents/:documentId/chunks` | review-read | Staff | — |
| [22](../../apps/api/src/index.ts#L170) | POST | `/admin/retrieval/activation/prepare` | admin-write | Off | — |
| [23](../../apps/api/src/index.ts#L171) | POST | `/admin/retrieval/activation/write` | admin-write | Off | — |
| [24](../../apps/api/src/index.ts#L172) | POST | `/admin/retrieval/activation/rollback` | admin-write | Off | — |
| [25](../../apps/api/src/index.ts#L173) | POST | `/admin/retrieval/vectors/backfill` | ingest | Off | — |
| [26](../../apps/api/src/index.ts#L174) | POST | `/admin/retrieval/vectors/probe` | ingest | Off | — |
| [27](../../apps/api/src/index.ts#L175) | POST | `/api/case-assistant` | llm | Off | — |
| [28](../../apps/api/src/index.ts#L176) | POST | `/api/assistant/chat` | llm | Member | Signed browser only |
| [29](../../apps/api/src/index.ts#L177) | POST | `/api/draft/conclusions` | llm | Off | — |
| [30](../../apps/api/src/index.ts#L178) | POST | `/api/draft/template` | llm | Off | — |
| [31](../../apps/api/src/index.ts#L179) | POST | `/api/draft/export` | export | Off | — |
| [32](../../apps/api/src/index.ts#L180) | POST | `/admin/draft/debug` | llm | Off | — |
| [33](../../apps/api/src/index.ts#L181) | GET | `/admin/config/taxonomy` | free | Staff | — |
| [34](../../apps/api/src/index.ts#L182) | POST | `/admin/config/taxonomy/resolve` | review-read | Staff | — |
| [35](../../apps/api/src/index.ts#L183) | POST | `/admin/config/taxonomy/validate` | admin-write | Off | — |
| [36](../../apps/api/src/index.ts#L184) | GET | `/references/:kind/:id` | review-read | Member | — |
| [37](../../apps/api/src/index.ts#L185) | GET | `/admin/references` | review-read | Staff | — |
| [38](../../apps/api/src/index.ts#L186) | GET | `/admin/references/rules` | review-read | Staff | — |
| [39](../../apps/api/src/index.ts#L187) | POST | `/admin/references/rebuild` | admin-write | Off | — |
| [40](../../apps/api/src/index.ts#L188) | POST | `/admin/references/backfill` | admin-write | Off | — |
| [41](../../apps/api/src/index.ts#L189) | POST | `/admin/references/verify-citations` | admin-write | Off | — |
| [42](../../apps/api/src/index.ts#L190) | GET | `/source/:documentId` | review-read | Member | Original hash |
| [43](../../apps/api/src/index.ts#L191) | GET | `/admin/ingestion/documents` | review-read | Staff | — |
| [44](../../apps/api/src/index.ts#L192) | GET | `/admin/reviewer-index` | review-read | Staff | — |
| [45](../../apps/api/src/index.ts#L193) | POST | `/admin/reviewer-index/step` | admin-write | Off | — |
| [46](../../apps/api/src/index.ts#L194) | GET | `/admin/ingestion/reviewer-peers` | review-read | Staff | — |
| [47](../../apps/api/src/index.ts#L195) | GET | `/admin/dashboard/summary` | review-read | Summary | — |
| [48](../../apps/api/src/index.ts#L196) | GET | `/admin/ingestion/searchability/candidates` | review-read | Staff | — |
| [49](../../apps/api/src/index.ts#L199) | POST | `/admin/ingestion/searchability/enable` | admin-write | Off | — |
| [50](../../apps/api/src/index.ts#L202) | GET | `/admin/ingestion/reviewer-export` | export | Export | — |
| [51](../../apps/api/src/index.ts#L203) | GET | `/admin/ingestion/reviewer-adjudication-template` | export | Export | — |
| [52](../../apps/api/src/index.ts#L206) | GET | `/admin/ingestion/documents/:documentId` | review-read | Staff | — |
| [53](../../apps/api/src/index.ts#L211) | POST | `/admin/ingestion/documents/:documentId/metadata` | admin-write | Off | — |
| [54](../../apps/api/src/index.ts#L216) | POST | `/admin/ingestion/documents/:documentId/approve` | admin-write | Off | — |
| [55](../../apps/api/src/index.ts#L221) | POST | `/admin/ingestion/documents/:documentId/reject` | admin-write | Off | — |
| [56](../../apps/api/src/index.ts#L226) | POST | `/admin/ingestion/documents/:documentId/reprocess` | admin-write | Off | — |
| [57](../../apps/api/src/index.ts#L232) | GET | `/admin/ingestion/documents/:documentId/generations` | review-read | Staff | — |
| [58](../../apps/api/src/index.ts#L236) | POST | `/admin/ingestion/documents/:documentId/generations/:generationId/restore` | admin-write | Off | — |
| [59](../../apps/api/src/index.ts#L241) | GET | `/admin/vector-jobs` | review-read | Staff | — |
| [60](../../apps/api/src/index.ts#L249) | GET | `/admin/references/versions` | review-read | Staff | — |
| [61](../../apps/api/src/index.ts#L250) | POST | `/admin/references/restore` | admin-write | Off | — |
| [62](../../apps/api/src/index.ts#L252) | GET | `/admin/cost-budgets` | review-read | Staff | — |
| [63](../../apps/api/src/index.ts#L257) | GET | `/admin/maintenance/jobs/:jobId` | review-read | Staff | — |
| [64](../../apps/api/src/index.ts#L258) | POST | `/admin/maintenance/jobs/:jobId/step` | ingest | Off | — |
| [65](../../apps/api/src/index.ts#L259) | POST | `/admin/maintenance/jobs/:jobId/cancel` | admin-write | Off | — |
| [66](../../apps/api/src/index.ts#L260) | POST | `/admin/maintenance/jobs/:jobId/retry` | admin-write | Off | — |
| [67](../../apps/api/src/index.ts#L262) | GET | `/admin/vector-generations` | review-read | Staff | — |
| [68](../../apps/api/src/index.ts#L263) | POST | `/admin/vector-generations/reconcile` | ingest | Off | — |
| [69](../../apps/api/src/index.ts#L264) | POST | `/admin/vector-generations/sync` | ingest | Off | — |
| [70](../../apps/api/src/index.ts#L265) | POST | `/admin/vector-generations/cleanup` | admin-write | Off | — |

## Edges outside this list

- Authenticate all Pages routes and assets, production, branch aliases, hash aliases and any custom hosts. Apply the same rules to Next data responses, prefetched requests, deep links and downloads. The Pages gateway handles authenticated `GET /gateway/v1/session` and `POST /gateway/v1/history-key` itself. Both require the pinned origin and verified roster member. The latter also requires the exact account, same-origin request, workspace and device-history intent, JSON media type and a configured secret. Deny query strings and other methods. Keep key responses private and out of caches and logs. Neither endpoint forwards to the 70-route router.
- Verify the separate [operator gateway](../../apps/api/src/corpus-upload-gateway.ts) and [Assistant portal](../../apps/api/src/assistant-portal.ts). Cover session and upload keys, uploads, review UI, request status, source, draft, publication packet, approval, publication preview, private chat, decision, original, redirects and static files. Retain explicit operator-only checks, independent of general membership. No production publishing grant is added.
- Audit version URLs, direct Worker access, private bucket settings, internal service bindings, scheduled events, queues, maintenance Workers and deployment tooling. A browser grant conveys no RPC, queue, storage or Cloudflare account privileges.
- Cover GET-equivalent HEAD, OPTIONS, query variants, trailing slashes, unsupported methods, invalid paths and unknown routes. Preflight must never authorize the eventual request. A catch-all cannot forward arbitrary URLs or headers.
- Each route declaration now requires permission metadata. [Workspace route tests](../../apps/api/tests/workspace-routes-behavior.test.mjs) compare the exported inventory to this table. Fail on additions, omissions, duplicates or unexpected mappings. Test that refused requests never touch corpus D1, R2, model calls or budget reservations. This document is a review aid, never runtime authorization.
