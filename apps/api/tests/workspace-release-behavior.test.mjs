import assert from 'node:assert/strict';
import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { checkPagesDeployment, checkWorkspacePreview, findPagesPreviewAlias, inspectWorkspaceBuild, previewTarget } from '../../../.github/scripts/release-workspace.mjs';

const revision = 'a'.repeat(40);
const projectId = '00000000-1111-2222-3333-000000000004';
const deploymentId = '00000000-1111-2222-3333-000000000005';
const deploymentUrl = 'https://a0b1c2d3.beedle-ai.pages.dev';
const previewBranch = 'codex/audit-remediation';
const previewOrigin = 'https://codex-audit-remediation.beedle-ai.pages.dev';
const upload = 'https://beedle-upload-staging.clifton23.workers.dev/ingest/upload';
const routes = ['dashboard', 'search', 'case-assistant', 'uploads', 'add-decision'];

async function fakeBuild(t) {
    const dir = await mkdtemp(join(tmpdir(), 'workspace-pages-test-'));
    t.after(() => rm(dir, { force: true, recursive: true }));
    const file = async (path, contents) => {
        const destination = join(dir, path);
        await mkdir(dirname(destination), { recursive: true });
        await writeFile(destination, contents);
    };
    const nav = routes.slice(0, 4).map(route => `<a href="/${route}">${route}</a>`).join('');
    const html = (route, contents = '') => `<html>${nav}${contents}<script src="/_next/static/chunks/app/${route}/page-aa.js"></script></html>`;
    await file('_routes.json', '{"version":1,"include":["/*"]}');
    await file('_worker.js/index.js', 'export default {};');
    for (const route of routes) {
        await file(`_next/static/chunks/app/${route}/page-aa.js`, '/* Dummy app entry */');
        const main = route === 'case-assistant'
            ? '<main data-assistant-surface="app"></main>'
            : `<main><a href="${upload}">Open queue</a></main>`;
        await file(`${route}.html`, html(route, main));
    }
    await file('_next/static/chunks/app/case-assistant/page-aa.js', 'https://beedle-api-preview.clifton23.workers.dev /api/assistant/chat X-Beedle-Assistant');
    return { dir, file, html };
}

test('checks the deployable Pages adapter and fingerprints the actual asset tree', async t => {
    const { dir, file } = await fakeBuild(t);
    const before = await inspectWorkspaceBuild(dir, 'preview');
    assert.deepEqual(Object.keys(before.scripts), routes.map(route => `/${route}`));
    await file('_worker.js/index.js', 'export default { async fetch() {} };');
    const after = await inspectWorkspaceBuild(dir, 'preview');
    assert.notEqual(after.artifactSha256, before.artifactSha256);
    await assert.rejects(() => inspectWorkspaceBuild(dir, 'production'), /private queue/);
});

test('rejects protected Assistant builds and public upload forms', async t => {
    const { dir, file, html } = await fakeBuild(t);
    await file('dashboard.html', html('dashboard', `<a href="${new URL('/case-assistant', upload)}">Old Assistant</a>`));
    await assert.rejects(() => inspectWorkspaceBuild(dir, 'preview'), /links to the protected Assistant/);
    await file('dashboard.html', html('dashboard'));
    await file('case-assistant.html', html('case-assistant', '<main data-assistant-surface="operator"></main>'));
    await assert.rejects(() => inspectWorkspaceBuild(dir, 'preview'), /public app surface/);
    await file('case-assistant.html', html('case-assistant', '<main data-assistant-surface="app"></main>'));
    await file('uploads.html', html('uploads', `<form><input type="file"><a href="${upload}">Upload</a></form>`));
    await assert.rejects(() => inspectWorkspaceBuild(dir, 'preview'), /private queue/);
});

function previewDeployment() {
    return { id: deploymentId, project_id: projectId, project_name: 'beedle-ai', url: deploymentUrl,
        environment: 'preview', aliases: [previewOrigin], latest_stage: { name: 'deploy', status: 'success' },
        deployment_trigger: { type: 'ad_hoc', metadata: { branch: previewBranch, commit_hash: revision, commit_dirty: false } } };
}

test('requires the exact manually uploaded Pages deployment for the canonical branch and protected alias', () => {
    const deployed = previewDeployment();
    assert.doesNotThrow(() => checkPagesDeployment(deployed, projectId, 'preview', revision, deploymentUrl));
    for (const patch of [
        { aliases: [] }, { environment: 'production' }, { project_name: 'beedle-copy' },
        { deployment_trigger: { ...deployed.deployment_trigger, metadata: { ...deployed.deployment_trigger.metadata, branch: 'codex-audit-remediation' } } },
        { latest_stage: { name: 'build', status: 'success' } }, { deployment_trigger: { ...deployed.deployment_trigger,
            metadata: { ...deployed.deployment_trigger.metadata, commit_hash: 'b'.repeat(40) } } }
    ]) {
        assert.throws(() => checkPagesDeployment({ ...deployed, ...patch }, projectId, 'preview', revision, deploymentUrl), /exact prepared release/);
    }
});

test('finds the protected alias on the second page using the exact Pages project and slash branch', async () => {
    const active = previewDeployment();
    const result = [
        { ...active, id: 'older-branch', aliases: [] },
        { ...active, id: 'old-slug', deployment_trigger: { metadata: { branch: 'codex-audit-remediation' } } },
        { ...active, id: 'other-project', project_id: 'wrong' },
        { ...active, id: 'other-name', project_name: 'beedle-copy' },
        { ...active, id: 'stale-failed', latest_stage: { name: 'deploy', status: 'failure' } },
        { ...active, id: 'production', environment: 'production' },
        { ...active, id: 'invalid-unique-url', url: previewOrigin },
        { ...active, id: 'invalid-alias-list', aliases: `${previewOrigin}.invalid` }
    ];
    const firstPage = [...result, ...Array.from({ length: 25 - result.length }, (_, id) => ({ id: `unrelated-${id}` }))];
    const requested = [];
    const read = async (path, signal) => {
        assert.ok(signal instanceof AbortSignal);
        requested.push(path);
        const page = requested.length;
        return Response.json({ success: true, result: page === 1 ? firstPage : [active], result_info: { page, total_pages: 3, per_page: 25 } });
    };
    assert.equal(await findPagesPreviewAlias(projectId, read), deploymentId);
    assert.deepEqual(requested, [1, 2].map(page => `/pages/projects/beedle-ai/deployments?env=preview&per_page=25&page=${page}`));
});

test('pagination rejects missing and ambiguous aliases, inconsistent pages and excess history', async () => {
    const active = previewDeployment();
    const response = (result, result_info) => Response.json({ success: true, result, result_info });
    await assert.rejects(() => findPagesPreviewAlias(projectId, async () => response([{ ...active, aliases: [] }], { page: 1, total_pages: 1 })), /existing protected Pages preview alias/);
    await assert.rejects(() => findPagesPreviewAlias(projectId, async () => response([active, { ...active, id: 'duplicate' }])), /multiple deployments/);
    await assert.rejects(() => findPagesPreviewAlias(projectId, async () => response([active], { page: 2, total_pages: 3 })), /pagination was invalid/);
    let pages = 0;
    await assert.rejects(() => findPagesPreviewAlias(projectId, async () => response([], { page: ++pages, total_pages: 100 })), /pagination limit/);
    assert.equal(pages, 12);
});

test('Pages preview HTTP, transport, API and JSON failures omit provider response details', async () => {
    const sensitive = 'PRIVATE_PROVIDER_DETAILS';
    for (const [reply, message] of [
        [() => new Response(sensitive, { status: 400 }), 'Inspect Pages preview deployments failed (HTTP 400).'],
        [() => { throw new Error(sensitive); }, 'Inspect Pages preview deployments request failed.'],
        [() => Response.json({ success: false, errors: [sensitive] }), 'Inspect Pages preview deployments was not acknowledged.'],
        [() => new Response(sensitive), 'Inspect Pages preview deployments returned an invalid response.']
    ]) {
        await assert.rejects(() => findPagesPreviewAlias(projectId, reply), error => error.message === message && !error.stack.includes(sensitive));
    }
});

test('production promotion requires same-commit protected preview Pages proof', () => {
    const proof = { version: 1, passed: true, environment: 'preview', revision, projectId, origin: previewOrigin,
        deploymentId, deploymentUrl, artifactSha256: 'c'.repeat(64), accessVerified: true };
    assert.doesNotThrow(() => checkWorkspacePreview(proof, revision, projectId));
    assert.throws(() => checkWorkspacePreview(proof, 'b'.repeat(40), projectId), /same-revision/);
    assert.throws(() => checkWorkspacePreview({ ...proof, accessVerified: false }, revision, projectId), /same-revision/);
});

test('a preview from a branch gets that branch\'s own alias and never the protected main alias', () => {
    assert.deepEqual({ ...previewTarget('refs/heads/main') }, { branch: previewBranch, origin: previewOrigin, protectedAlias: true });
    assert.deepEqual({ ...previewTarget('refs/heads/new-style') },
        { branch: 'new-style', origin: 'https://new-style.beedle-ai.pages.dev', protectedAlias: false });
    assert.equal(previewTarget('refs/heads/Feature/Very_Long_Branch_Name_That_Keeps_Going').origin, 'https://feature-very-long-branch-nam.beedle-ai.pages.dev');
    for (const ref of ['refs/heads/codex/audit-remediation', 'refs/heads/codex-audit-remediation'])
        assert.throws(() => previewTarget(ref), /protected main preview alias/);
    for (const ref of [undefined, '', 'refs/tags/new-style', 'refs/pull/1/merge', 'refs/heads/-x', 'refs/heads/a b'])
        assert.throws(() => previewTarget(ref), /named branch other than main/);
});

test('a branch preview deployment must carry its own branch and alias', () => {
    const branch = previewTarget('refs/heads/new-style');
    const deployed = { ...previewDeployment(), aliases: [branch.origin],
        deployment_trigger: { type: 'ad_hoc', metadata: { branch: 'new-style', commit_hash: revision, commit_dirty: false } } };
    assert.doesNotThrow(() => checkPagesDeployment(deployed, projectId, 'preview', revision, deploymentUrl, branch));
    assert.throws(() => checkPagesDeployment(deployed, projectId, 'preview', revision, deploymentUrl), /exact prepared release/);
    assert.throws(() => checkPagesDeployment(previewDeployment(), projectId, 'preview', revision, deploymentUrl, branch), /exact prepared release/);
});

test('a branch alias may not exist before its first preview; the protected alias must', async () => {
    const branch = previewTarget('refs/heads/new-style');
    const only = Response.json({ success: true, result: [previewDeployment()], result_info: { page: 1, total_pages: 1 } });
    assert.equal(await findPagesPreviewAlias(projectId, async () => only.clone(), branch, { optional: true }), null);
    await assert.rejects(() => findPagesPreviewAlias(projectId, async () => only.clone(), branch), /existing protected Pages preview alias/);
    assert.equal(await findPagesPreviewAlias(projectId, async () => only.clone()), deploymentId);
    const own = { ...previewDeployment(), id: 'branch-deployment', aliases: [branch.origin],
        deployment_trigger: { type: 'ad_hoc', metadata: { branch: 'new-style' } } };
    const both = Response.json({ success: true, result: [previewDeployment(), own], result_info: { page: 1, total_pages: 1 } });
    assert.equal(await findPagesPreviewAlias(projectId, async () => both.clone(), branch, { optional: true }), 'branch-deployment');
});
