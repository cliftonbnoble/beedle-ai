import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import path from 'node:path';
const repoRoot = path.resolve(process.cwd(), '../..');
const read = name => fs.readFile(path.join(repoRoot, '.github/workflows', name), 'utf8');
test('production migration and deployment workflows share a non-cancelling lock and explicit targets', async () => {
    const deploy = await read('deploy-api.yml'), migrate = await read('apply-d1-migrations.yml');
    assert.doesNotMatch(deploy, /d1 migrations apply/);
    assert.match(deploy, /workflow_dispatch:/);
    assert.match(migrate, /workflow_dispatch:/);
    assert.match(migrate, /environment:\s*production-d1-migrations/);
    assert.match(migrate, /group: api-release-production/);
    assert.match(deploy, /group: api-release-\$\{\{ inputs.target \}\}/);
    for (const file of [deploy, migrate])
        assert.match(file, /cancel-in-progress: false/);
    assert.match(migrate, /pnpm wrangler d1 migrations apply beedle --remote --env production/);
    assert.match(deploy, /environment: api-\$\{\{ inputs.target \}\}/);
});
test('release reuses the full secretless gate and requires matching preview proof before production', async () => {
    const deploy = await read('deploy-api.yml'), ci = await read('ci.yml');
    assert.match(deploy, /uses: \.\/\.github\/workflows\/ci.yml/);
    assert.match(deploy, /needs: quality/);
    assert.match(ci, /workflow_call:/);
    for (const command of ['typecheck', 'test:behavior', 'test:source', 'test:utils', 'test:web', 'test:integration', 'pages:build', 'test:e2e', 'retrieval-search-queryability-gate.test.mjs'])
        assert.ok(ci.includes(command), command);
    assert.match(ci, /BEEDLE_E2E_ADAPTER: pages/);
    for (const marker of ['Verify preview evidence provenance', 'Download matching preview evidence', 'BEEDLE_PREVIEW_EVIDENCE'])
        assert.ok(deploy.indexOf(marker) < deploy.indexOf('pnpm deploy:production'));
    // Production only from main; a preview may come from a branch, and only main preview runs count as production evidence.
    assert.match(deploy, /if: github.ref == 'refs\/heads\/main' \|\| inputs.target == 'preview'/);
    const provenance = await fs.readFile(path.join(repoRoot, '.github/scripts/verify-preview-run.mjs'), 'utf8');
    assert.match(provenance, /run.head_branch !== 'main'/);
    const operator = await fs.readFile(path.join(repoRoot, 'apps/api/scripts/deploy-assistant-portal.mjs'), 'utf8');
    assert.match(operator, /env.GITHUB_REF==='refs\/heads\/main' \|\| \(target==='preview' && /);
    assert.doesNotMatch(deploy, /curl .*health|> \/dev\/null/);
});
test('the isolated API Workers bind the existing default operator and smoke after protected activation', async () => {
    const deploy = await read('deploy-api.yml');
    const apiRoot = path.join(repoRoot, 'apps/api');
    const config = JSON.parse(await fs.readFile(path.join(apiRoot, 'wrangler.json'), 'utf8'));
    assert.deepEqual(config.env.preview.services, [{ binding: 'ASSISTANT_MODEL', service: 'beedle-upload-staging' }]);
    assert.deepEqual(config.env.production.services, [{ binding: 'ASSISTANT_MODEL', service: 'beedle-upload-operator' }]);
    assert.equal(config.services, undefined);
    const apiDeploy = deploy.indexOf('pnpm deploy:production');
    assert.ok(deploy.indexOf('assertAssistantPreview(proof,process.env.GITHUB_SHA)') < apiDeploy);
    assert.ok(apiDeploy < deploy.indexOf('deploy:assistant-portal'));
    const operator = await fs.readFile(path.join(apiRoot, 'scripts/deploy-assistant-portal.mjs'), 'utf8');
    const activation = operator.indexOf('const activation=');
    const smoke = operator.indexOf('const publicAssistant=await publicAssistantSmoke');
    assert.ok(activation < operator.indexOf('await accessBoundary()', activation));
    assert.ok(operator.indexOf('await accessBoundary()', activation) < smoke);
    assert.ok(smoke < operator.indexOf('...record,publicAssistant,passed:true'));
});
test('Pages promotion is opt-in and requires an exact workspace build followed by the Worker releases', async () => {
    const deploy = await read('deploy-api.yml');
    assert.match(deploy, /release_workspace:\s*\n\s*description: .*\n\s*type: boolean\s*\n\s*default: false/);
    assert.match(deploy, /Workspace promotion requires a normal release with release_assistant/);
    assert.match(deploy, /CF_PAGES_BRANCH: \$\{\{ inputs.target == 'production' && 'main' \|\| \(github.ref == 'refs\/heads\/main' && 'codex\/audit-remediation' \|\| github.ref_name\) \}\}/);
    const steps = ['release-workspace.mjs preflight', 'pnpm --filter @beedle/web pages:build', 'release-workspace.mjs prepare',
        'pnpm deploy:production', 'deploy:assistant-portal', 'release-workspace.mjs deploy', 'workspace-pages.json'];
    for (let index = 1; index < steps.length; index++) {
        assert.ok(deploy.indexOf(steps[index - 1]) >= 0 && deploy.indexOf(steps[index]) > deploy.indexOf(steps[index - 1]), steps[index]);
    }
});
