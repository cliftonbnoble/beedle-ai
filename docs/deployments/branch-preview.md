# Branch previews

A branch other than `main` can be released to the isolated **preview** environment for testing before it is merged.
Production releases still come only from `main`.

## What a branch preview deploys

The normal "Deploy API" workflow (`.github/workflows/deploy-api.yml`) with target `preview`, dispatched from the branch:

| Piece | Where it goes |
| --- | --- |
| API Worker | `beedle-api-preview` (preview databases, 68 searchable decisions as of 2026-12-10) |
| Operator Worker | `beedle-upload-staging` (when `release_assistant` is on) |
| Web app | Pages project `beedle-ai`, branch alias `https://<branch>.beedle-ai.pages.dev` (when `release_workspace` is on) |

The alias is the branch name as Pages writes it: lowercase, every other character becomes `-`, at most 28 characters.
`new-style` → `https://new-style.beedle-ai.pages.dev`. Like every Pages preview of this project, it is behind
Cloudflare Access; the release checks that it redirects to Access before it reports success.

The API, the operator Worker and the preview web app are shared: a branch preview replaces what preview ran before
(the `codex-audit-remediation` alias keeps its last web build but talks to the newly deployed preview API).

## What stays protected

- The deploy job runs for `production` only from `main` (`if: github.ref == 'refs/heads/main' || inputs.target == 'preview'`).
  `deploy-assistant-portal.mjs` and `release-workspace.mjs` apply the same rule.
- Production needs preview evidence from a successful preview run **from `main`** at the same commit
  (`verify-preview-run.mjs` checks `head_branch`), so a branch preview can never promote to production.
- A branch cannot publish to the protected `codex-audit-remediation` alias; the release checks that alias did not move.
- The GitHub environment `api-preview` keeps its required reviewers. Its deployment-branch policy must list the branch
  (Settings → Environments → `api-preview` → Deployment branches); that is a repository setting, changed by the owner.
- The preview API accepts browser requests only from the origins in `apps/api/wrangler.json`
  (`env.preview.vars.CORS_ALLOWED_ORIGINS`); add the branch alias there on the branch, as `new-style` does.

## Running one

1. On the branch: add `https://<alias>.beedle-ai.pages.dev` to the preview `CORS_ALLOWED_ORIGINS`, commit, push.
2. Owner: allow the branch in the `api-preview` environment's deployment branches.
3. Dispatch "Deploy API" from the branch: target `preview`, `release_assistant` and `release_workspace` on,
   `prepare_preview` off. Approve the environment when GitHub asks.
4. Sign in through Access at the alias. The run's evidence artifact (`release-preview-evidence`) holds the API smoke,
   operator and Pages receipts.

Known gap: the operator Worker's links to Dashboard and Search still point at the `codex-audit-remediation` alias
(`apps/api/src/assistant-portal.ts`).
