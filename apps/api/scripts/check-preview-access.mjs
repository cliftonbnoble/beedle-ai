// Run inside the approved preview environment during the switch, before any
// Worker release. No deployment, operator secret, smoke plan or cases needed.
import { readFileSync } from 'node:fs';
import { releaseTransport } from './lib/preview-release-transport.mjs';

try {
    const { env: { preview } } = JSON.parse(readFileSync(new URL('../wrangler.json', import.meta.url)));
    if (process.argv.length !== 2 || preview.name !== 'beedle-api-preview' || preview.vars.APP_ENV !== 'preview')
        throw new Error();
    await releaseTransport('preview', preview.vars.SOURCE_PROXY_BASE_URL);
    console.log('Preview challenges and authenticated read-only health verified. No deployment performed.');
} catch {
    console.error('Preview Access check failed. Stop before deployment.');
    process.exitCode = 1;
}
