import { releaseTransport } from './lib/preview-release-transport.mjs';
import fs from 'node:fs/promises';
import { parseArgs } from 'node:util';
import { semanticSmoke } from './lib/release-smoke.mjs';
import { contract, targetFingerprint } from './lib/release-preflight.mjs';
import { fingerprint } from './lib/release-contract.mjs';
import { validateDeployment } from './lib/deployment-config.mjs';
import { readProtectedReleaseConfig } from './lib/protected-release-files.mjs';
import { parseCorpusPartitionManifest } from './lib/corpus-partition-contract.mjs';
try {
    const { values } = parseArgs({ options: { environment: { type: 'string' }, plan: { type: 'string' }, revision: { type: 'string' }, out: { type: 'string' } } });
    if (!values.plan || !values.out || !/^[a-f0-9]{40}$/.test(values.revision || ''))
        throw new Error('Explicit --environment, --plan, --revision and new --out file are required');
    const config = readProtectedReleaseConfig(), target = validateDeployment(config, values.environment);
    const stat = await fs.stat(values.plan);
    if (!stat.isFile() || stat.size > 256 * 1024)
        throw new Error('Smoke plan must be a JSON file no larger than 256 KiB');
    const manifest=target.vars.CORPUS_PARTITIONS_JSON?parseCorpusPartitionManifest(target.vars.CORPUS_PARTITIONS_JSON):null;
    const transport = await releaseTransport(values.environment, target.vars.SOURCE_PROXY_BASE_URL);
    const report = await semanticSmoke({ fetchImpl: transport.fetchImpl, apiBase: target.vars.SOURCE_PROXY_BASE_URL, environment: values.environment, revision: values.revision,
        configSha256: await targetFingerprint(config, values.environment), contractSha256: await fingerprint(contract),
        plan: JSON.parse(await fs.readFile(values.plan, 'utf8')), reviewedBatch:manifest?.reviewedBatch });
    await transport.confirm();
    await fs.writeFile(values.out, JSON.stringify(report, null, 2) + '\n', { flag: 'wx', mode: 0o600 });
    console.log(JSON.stringify({ passed: true, checks: report.checks }));
}
catch (error) {
    console.error(['ZodError', 'SyntaxError'].includes(error.name) ? 'Invalid protected release input.' : error.message);
    process.exitCode = 1;
}
