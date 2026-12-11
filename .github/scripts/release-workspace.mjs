import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdir, readFile, readdir, writeFile } from 'node:fs/promises';
import { join, relative } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';

const projectName = 'beedle-ai';
const subdomain = `${projectName}.pages.dev`;
const productionBranch = 'main';
const previewBranch = 'codex/audit-remediation';
const productionOrigin = `https://${subdomain}`;
const previewOrigin = `https://codex-audit-remediation.${subdomain}`;
// Releases from main keep the protected preview alias above; it is also the only preview production evidence can come from.
const mainPreview = Object.freeze({ branch: previewBranch, origin: previewOrigin, protectedAlias: true });
const projectPath = `/pages/projects/${projectName}`;
const previewPageSize = 25;
const maxPreviewPages = 12;
const web = fileURLToPath(new URL('../../apps/web/', import.meta.url));
const output = '.vercel/output/static';
const navigation = ['/dashboard', '/search', '/case-assistant', '/uploads'];
const checkedPages = [...navigation, '/add-decision'];
const revisionPattern = /^[a-f0-9]{40}$/;
const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const pagesId = /^[a-zA-Z0-9_-]{1,128}$/;
const digest = /^[a-f0-9]{64}$/;
const previewVersionUrl = /^https:\/\/[a-f0-9]{8}\.beedle-ai\.pages\.dev$/;
const routeChunk = /\bsrc="(\/_next\/static\/chunks\/app\/[a-z/-]+-[a-f0-9]+\.js)"/g;
const root = fileURLToPath(new URL('../../', import.meta.url));

function requireState(ok, reason) {
    if (!ok) throw new Error(reason);
}

// The preview a release publishes. From main: the protected alias. From another branch (preview only): that branch's own
// Pages alias, named the way Pages names it (lowercase, other characters become "-", at most 28 characters).
export function previewTarget(ref) {
    if (ref === 'refs/heads/main') return mainPreview;
    const branch = /^refs\/heads\/([A-Za-z0-9][A-Za-z0-9._/-]{0,99})$/.exec(ref ?? '')?.[1];
    requireState(branch && branch !== productionBranch, 'A branch preview needs a named branch other than main.');
    const alias = branch.toLowerCase().replace(/[^a-z0-9]/g, '-').slice(0, 28).replace(/-+$/, '');
    requireState(/^[a-z0-9][a-z0-9-]*$/.test(alias) && `https://${alias}.${subdomain}` !== previewOrigin,
        'A branch preview cannot use the protected main preview alias.');
    return Object.freeze({ branch, origin: `https://${alias}.${subdomain}`, protectedAlias: false });
}

function environment(target, preview = mainPreview) {
    requireState(target === 'preview' || target === 'production', 'Select an explicit Pages release environment.');
    const production = target === 'production';
    const api = production ? 'beedle-api' : 'beedle-api-preview';
    const operator = production ? 'beedle-upload-operator' : 'beedle-upload-staging';
    return { target, api, operator, branch: production ? productionBranch : preview.branch,
        origin: production ? productionOrigin : preview.origin,
        apiOrigin: `https://${api}.clifton23.workers.dev`, upload: `https://${operator}.clifton23.workers.dev/ingest/upload` };
}

function checkHtml(path, html, target) {
    requireState(navigation.every(link => html.includes(`href="${link}"`)), `Missing workspace navigation on ${path}.`);
    requireState(!/\bhref="https:\/\/beedle-upload-(?:operator|staging)\.clifton23\.workers\.dev\/(?:case-assistant|ingest\/assistant)/.test(html),
        `Workspace navigation still links to the protected Assistant on ${path}.`);
    if (path === '/case-assistant') {
        requireState(html.includes('data-assistant-surface="app"'), 'Pages Assistant must render the public app surface.');
    }
    if (path === '/uploads' || path === '/add-decision') {
        requireState(html.includes(`href="${target.upload}"`) && !/<form(?:\s|>)/i.test(html) && !/type="file"/i.test(html),
            'Pages uploads must link to the environment’s private queue.');
    }
    const scripts = [...html.matchAll(routeChunk)].map(match => match[1]).sort();
    requireState(scripts.some(script => script.startsWith(`/_next/static/chunks/app${path}/page-`)), `Missing adapter page chunk for ${path}.`);
    return scripts;
}

export async function inspectWorkspaceBuild(directory, name) {
    const target = environment(name);
    const routing = JSON.parse(await readFile(join(directory, '_routes.json'), 'utf8'));
    const worker = await readFile(join(directory, '_worker.js/index.js'));
    requireState(routing.version === 1 && routing.include?.includes('/*') && worker.length > 0, 'Expected built Pages adapter routing and Worker.');
    const scripts = {};
    let assistantHtml;
    for (const path of checkedPages) {
        const html = await readFile(join(directory, `${path.slice(1)}.html`), 'utf8');
        scripts[path] = checkHtml(path, html, target);
        if (path === '/case-assistant') assistantHtml = html;
    }
    const clientPaths = [...assistantHtml.matchAll(/\bsrc="(\/_next\/static\/[a-z0-9/_()[\].-]+\.js)"/gi)].map(match => match[1]);
    requireState(clientPaths.every(path => !path.split('/').some(part => part === '.' || part === '..')), 'Unexpected Pages client asset path.');
    const client = (await Promise.all(clientPaths.map(path => readFile(join(directory, path.slice(1)), 'utf8')))).join('\n');
    requireState(client.includes(target.apiOrigin) && client.includes('/api/assistant/chat') && client.includes('X-Beedle-Assistant'),
        'Pages Assistant bundle is missing its environment’s public chat transport.');

    const entries = await readdir(directory, { recursive: true, withFileTypes: true });
    requireState(entries.every(entry => entry.isFile() || entry.isDirectory()), 'Pages bundle contains an unexpected filesystem entry.');
    const files = entries.filter(entry => entry.isFile()).map(entry => join(entry.parentPath, entry.name)).sort();
    const hash = createHash('sha256');
    for (const file of files) {
        const bytes = await readFile(file);
        hash.update(JSON.stringify([relative(directory, file), createHash('sha256').update(bytes).digest('hex')]));
    }
    return { artifactSha256: hash.digest('hex'), scripts };
}

export function checkPagesDeployment(deployment, projectId, name, revision, url, preview = mainPreview) {
    const { branch, origin } = environment(name, preview);
    const metadata = deployment?.deployment_trigger?.metadata;
    requireState(pagesId.test(deployment?.id ?? '') && deployment.project_id === projectId && deployment.project_name === projectName &&
        deployment.environment === name && deployment.url === url && previewVersionUrl.test(url) &&
        deployment.deployment_trigger?.type === 'ad_hoc' && metadata?.branch === branch && metadata.commit_hash === revision &&
        metadata.commit_dirty !== true && deployment.latest_stage?.name === 'deploy' && deployment.latest_stage.status === 'success' &&
        (name === 'production' || (Array.isArray(deployment.aliases) && deployment.aliases.includes(origin))),
    'Pages deployment does not match the exact prepared release.');
}

async function readCloudflareEnvelope(fetchCloudflare, path, operation, signal) {
    let response;
    try {
        response = await fetchCloudflare(path, signal);
    } catch {
        throw new Error(`${operation} request failed.`);
    }
    if (!response.ok) {
        await response.body?.cancel().catch(() => {});
        throw new Error(`${operation} failed (HTTP ${response.status}).`);
    }
    let envelope;
    try {
        envelope = await response.json();
    } catch {
        throw new Error(`${operation} returned an invalid response.`);
    }
    requireState(envelope?.success === true && envelope.result != null, `${operation} was not acknowledged.`);
    return envelope;
}

export async function findPagesPreviewAlias(projectId, fetchCloudflare, preview = mainPreview, { optional = false } = {}) {
    const signal = AbortSignal.timeout(30_000);
    for (let page = 1; page <= maxPreviewPages; page++) {
        const { result, result_info: info } = await readCloudflareEnvelope(fetchCloudflare,
            `${projectPath}/deployments?env=preview&per_page=${previewPageSize}&page=${page}`, 'Inspect Pages preview deployments', signal);
        const totalPages = info?.total_pages;
        requireState(Array.isArray(result) && result.length <= previewPageSize && (info?.page === undefined || info.page === page) &&
            (totalPages === undefined || (Number.isSafeInteger(totalPages) && totalPages >= 0)),
        'Pages preview deployment pagination was invalid.');
        const aliases = result.filter(row => row?.project_id === projectId && row.project_name === projectName && row.environment === 'preview' &&
            pagesId.test(row.id ?? '') && previewVersionUrl.test(row.url ?? '') &&
            Array.isArray(row.aliases) && row.aliases.includes(preview.origin) && row.deployment_trigger?.metadata?.branch === preview.branch &&
            row.latest_stage?.name === 'deploy' && row.latest_stage.status === 'success');
        requireState(aliases.length <= 1, 'Pages reported multiple deployments for the protected preview alias.');
        if (aliases.length === 1) return aliases[0].id;
        if (totalPages === undefined ? result.length < previewPageSize : page >= totalPages) {
            if (optional) return null;
            throw new Error('Expected an existing protected Pages preview alias.');
        }
    }
    throw new Error('Protected Pages preview alias was not found within the deployment pagination limit.');
}

export function checkWorkspacePreview(proof, revision, projectId) {
    requireState(proof?.version === 1 && proof.passed === true && proof.environment === 'preview' && proof.revision === revision &&
        proof.projectId === projectId && proof.origin === previewOrigin && previewVersionUrl.test(proof.deploymentUrl ?? '') &&
        pagesId.test(proof.deploymentId ?? '') && digest.test(proof.artifactSha256 ?? '') && proof.accessVerified === true,
    'Matching same-revision protected Pages preview evidence is required.');
}

function checkWorkerReceipts(api, assistant, name, revision) {
    requireState(api?.passed === true && api.environment === name && api.codeRevision === revision && api.corpusReadOnly === true &&
        assistant?.passed === true && assistant.environment === name && assistant.revision === revision &&
        assistant.publicAssistant?.version === 1 && assistant.publicAssistant.passed === true &&
        uuid.test(assistant.apiVersion ?? '') && uuid.test(assistant.version ?? ''), 'Matching same-run API, operator and public chat evidence is required.');
}

async function request(url, init = {}) {
    const headers = new Headers(init.headers);
    headers.set('User-Agent', 'Beedle-Release-Smoke/1.0');
    const deadline = AbortSignal.timeout(15_000);
    const signal = init.signal ? AbortSignal.any([init.signal, deadline]) : deadline;
    try {
        return await fetch(url, { ...init, redirect: 'manual', credentials: 'omit', signal, headers });
    } catch {
        throw new Error('A Pages release verification request failed.');
    }
}

async function verifyAccess(origin) {
    for (const route of ['/case-assistant', '/uploads']) {
        const response = await request(origin + route);
        const location = new URL(response.headers.get('location') ?? '', origin);
        await response.body?.cancel();
        requireState([302, 303, 307].includes(response.status) && location.origin === 'https://clifton23.cloudflareaccess.com',
            'Pages preview Access challenge did not match the existing boundary.');
    }
}

async function verifyPublicPages(target, expected) {
    for (const path of checkedPages) {
        const response = await request(target.origin + path, { headers: { 'Cache-Control': 'no-cache' } });
        requireState(response.ok && response.headers.get('content-type')?.includes('text/html'), `Public Pages did not serve ${path}.`);
        const chunks = [];
        let bytes = 0;
        for await (const chunk of response.body) {
            bytes += chunk.byteLength;
            requireState(bytes <= 1024 * 1024, 'Pages HTML exceeded its verification bound.');
            chunks.push(chunk);
        }
        const scripts = checkHtml(path, Buffer.concat(chunks).toString('utf8'), target);
        requireState(JSON.stringify(scripts) === JSON.stringify(expected[path]), `Public Pages served different assets on ${path}.`);
    }
}

async function main(mode, env) {
    requireState(['preflight', 'prepare', 'deploy'].includes(mode) &&
        (env.GITHUB_REF === 'refs/heads/main' || env.TARGET === 'preview') &&
        revisionPattern.test(env.GITHUB_SHA ?? '') && env.RUNNER_TEMP, 'Protected main Pages release required.');
    const preview = previewTarget(env.GITHUB_REF);
    const target = environment(env.TARGET, preview), revision = env.GITHUB_SHA;
    const tmp = env.RUNNER_TEMP;
    const read = async file => JSON.parse(await readFile(join(tmp, file), 'utf8'));
    const write = (file, result, flag = 'wx') => writeFile(join(tmp, file), JSON.stringify(result) + '\n', { flag, mode: 0o600 });
    const prepared = 'workspace-pages-prepared.json';
    if (mode === 'prepare') {
        const config = JSON.parse(await readFile(join(root, 'apps/api/wrangler.json'), 'utf8')).env[target.target];
        requireState(config.name === target.api && config.vars.SOURCE_PROXY_BASE_URL === target.apiOrigin &&
            config.vars.CORS_ALLOWED_ORIGINS.split(',').map(origin => origin.trim()).includes(target.origin),
        'Pages target does not match its API origin and CORS declaration.');
        await write(prepared, { revision, environment: target.target, ...await inspectWorkspaceBuild(join(web, output), target.target) });
        return;
    }

    requireState(/^[a-f0-9]{32}$/.test(env.CLOUDFLARE_ACCOUNT_ID ?? '') && env.CLOUDFLARE_API_TOKEN, 'Missing protected Cloudflare release credentials.');
    const account = `https://api.cloudflare.com/client/v4/accounts/${env.CLOUDFLARE_ACCOUNT_ID}`;
    const fetchCloudflare = (path, signal) => request(account + path, { signal, headers: { Authorization: `Bearer ${env.CLOUDFLARE_API_TOKEN}` } });
    const cf = async (path, operation = 'Cloudflare Pages or Worker inspection') =>
        (await readCloudflareEnvelope(fetchCloudflare, path, operation)).result;
    const project = async () => {
        const result = await cf(projectPath, 'Read the existing Pages project with the protected release token');
        requireState(pagesId.test(result.id ?? '') && result.name === projectName && result.subdomain === subdomain &&
            result.production_branch === productionBranch && result.source?.config?.production_deployments_enabled === false &&
            result.canonical_deployment?.environment === 'production' && pagesId.test(result.canonical_deployment.id ?? ''), 'Unexpected existing Pages project or production baseline.');
        return result;
    };
    const previewAlias = projectId => findPagesPreviewAlias(projectId, fetchCloudflare);
    const branchAlias = projectId => findPagesPreviewAlias(projectId, fetchCloudflare, preview, { optional: true });
    const info = await project();
    const productionId = info.canonical_deployment.id;
    const previewId = await previewAlias(info.id);
    const baseline = { revision, environment: target.target, projectId: info.id, productionId, previewId };
    if (mode === 'preflight') {
        const capability = await cf(`${projectPath}/upload-token`, 'Existing release token Pages upload capability');
        requireState(typeof capability.jwt === 'string' && capability.jwt.length > 0, 'Existing release token has no Pages upload capability.');
        await verifyAccess(previewOrigin);
        if (target.target === 'production') {
            const proof = await read('preview-evidence/workspace-pages.json');
            checkWorkspacePreview(proof, revision, info.id);
            const previewOperator = await read('preview-evidence/assistant-portal.json');
            checkWorkerReceipts(await read('preview-evidence/release-report.json'), previewOperator, 'preview', revision);
            requireState(proof.apiVersion === previewOperator.apiVersion && proof.operatorVersion === previewOperator.version,
                'Pages preview proof does not match the API and operator from the same run.');
            requireState(proof.deploymentId === previewId, 'Matching Pages preview is no longer active on the protected alias.');
            checkPagesDeployment(await cf(`${projectPath}/deployments/${previewId}`), info.id, 'preview', revision, proof.deploymentUrl);
        }
        await write('workspace-pages-baseline.json', baseline);
        return;
    }

    const earlier = await read('workspace-pages-baseline.json');
    requireState(Object.keys(baseline).every(key => earlier[key] === baseline[key]), 'A Pages deployment moved after release preflight.');
    const built = await read(prepared);
    const checked = await inspectWorkspaceBuild(join(web, output), target.target);
    requireState(built.revision === revision && built.environment === target.target && built.artifactSha256 === checked.artifactSha256,
        'Prepared Pages artifact changed before promotion.');
    const assistant = await read('assistant-portal.json');
    checkWorkerReceipts(await read('release-report.json'), assistant, target.target, revision);
    const workers = async () => {
        for (const [name, version] of [[target.api, assistant.apiVersion], [target.operator, assistant.version]]) {
            const item = await cf(`/workers/scripts/${name}/deployments`);
            const rollouts = Array.isArray(item) ? item : item.deployments;
            const current = rollouts?.toSorted((a, b) => Date.parse(b.created_on) - Date.parse(a.created_on))[0]?.versions;
            requireState(current?.length === 1 && current[0].percentage === 100 && current[0].version_id === version,
                'API or operator moved during Pages promotion.');
        }
    };
    await workers();
    const record = { version: 1, passed: false, ...baseline, origin: target.origin, artifactSha256: checked.artifactSha256,
        apiVersion: assistant.apiVersion, operatorVersion: assistant.version };
    const receipt = 'workspace-pages.json';
    await write(receipt, record);
    const structuredOutput = join(tmp, 'workspace-pages-wrangler', 'records.jsonl');
    await mkdir(join(tmp, 'workspace-pages-wrangler'), { mode: 0o700 });
    requireState(execFileSync('git', ['rev-parse', 'HEAD'], { cwd: root, encoding: 'utf8' }).trim() === revision &&
        !execFileSync('git', ['status', '--porcelain'], { cwd: root, encoding: 'utf8' }).trim(), 'Pages promotion requires the exact clean checkout.');
    try {
        execFileSync('pnpm', ['exec', 'wrangler', 'pages', 'deploy', output, '--project-name', projectName,
            '--branch', target.branch, '--commit-hash', revision, '--commit-dirty=false', '--no-bundle'], {
            cwd: web, timeout: 240_000, stdio: ['ignore', 'pipe', 'pipe'], maxBuffer: 2 * 1024 * 1024,
            env: { ...env, WRANGLER_OUTPUT_FILE_PATH: structuredOutput }
        });
    } catch {
        throw new Error('Pages upload did not complete successfully. Review the retained baseline and current project deployments before retrying.');
    }

    const outputs = (await readFile(structuredOutput, 'utf8')).trim().split('\n').map(row => JSON.parse(row));
    const uploads = outputs.filter(row => row.type === 'pages-deploy' && row.version === 1);
    const uploaded = uploads[0];
    requireState(uploads.length === 1 && uploaded.pages_project === projectName && pagesId.test(uploaded.deployment_id ?? '') &&
        previewVersionUrl.test(uploaded.url), 'Missing exact Pages upload identity.');
    Object.assign(record, { deploymentId: uploaded.deployment_id, deploymentUrl: uploaded.url });
    await write(receipt, record, 'w');
    let deployment;
    for (let attempt = 0; attempt < 3; attempt++) {
        deployment = await cf(`${projectPath}/deployments/${record.deploymentId}`);
        const stage = deployment.latest_stage;
        if (stage?.status === 'failure' || (stage?.name === 'deploy' && stage.status === 'success')) break;
        if (attempt < 2) await delay(1500);
    }
    checkPagesDeployment(deployment, info.id, target.target, revision, record.deploymentUrl, preview);
    requireState(deployment.id === record.deploymentId, 'Pages returned an unexpected deployment identity.');
    const canonical = await project();
    requireState(canonical.id === info.id && canonical.canonical_deployment.id ===
        (target.target === 'production' ? record.deploymentId : productionId), 'Unexpected production Pages deployment after promotion.');
    if (target.target === 'preview' && preview.protectedAlias) {
        requireState(await previewAlias(info.id) === record.deploymentId, 'New Pages preview is missing from the protected alias.');
        await verifyAccess(previewOrigin);
        await verifyAccess(record.deploymentUrl);
        record.accessVerified = true;
    } else if (target.target === 'preview') {
        // A branch preview gets its own alias and must leave the protected main preview where it was.
        requireState(await branchAlias(info.id) === record.deploymentId, 'New Pages preview is missing from its branch alias.');
        requireState(await previewAlias(info.id) === previewId, 'The protected main preview moved during a branch preview.');
        await verifyAccess(preview.origin);
        await verifyAccess(record.deploymentUrl);
        record.accessVerified = true;
    } else {
        requireState(await previewAlias(info.id) === previewId, 'Protected Pages preview moved during production promotion.');
        await verifyPublicPages(target, checked.scripts);
    }
    await workers();
    await write(receipt, { ...record, passed: true }, 'w');
    console.log(`Verified the ${target.target} Pages deployment for the matching API and operator.`);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
    try {
        await main(process.argv[2], process.env);
    } catch (error) {
        console.error(error instanceof SyntaxError ? 'Invalid Pages release input or response.' : error.message);
        process.exitCode = 1;
    }
}
