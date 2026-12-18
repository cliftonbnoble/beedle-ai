import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { releaseTransport } from '../../scripts/lib/preview-release-transport.mjs';

export const origin = 'https://beedle-api-preview.clifton23.workers.dev';
export const page = 'https://codex-audit-remediation.beedle-ai.pages.dev';
export const client = { BEEDLE_PREVIEW_CLIENT_ID: 'c'.repeat(32)+'.access', BEEDLE_PREVIEW_CLIENT_SECRET: 'test-only-'.repeat(4) };
export function challenge() {
    return new Response(null, { status:302, headers:{
        location:'https://clifton23.cloudflareaccess.com/cdn-cgi/access/login/'+new URL(origin).hostname,
        'Cache-Control':'private, no-store'
    } });
}
export async function fixtureTransport(handler, { anonymous = challenge, health = () =>
    Response.json({ ok:true, environment:'preview', corpusReadOnly:true }) } = {}) {
    const env = { ...client };
    const result = await releaseTransport('preview', origin, env, async (url, init) => {
        const headers = new Headers(init.headers);
        assert.equal(url.origin, origin);
        assert.equal(init.redirect, 'manual');
        assert.equal(init.credentials, 'omit');
        assert.equal(init.cache, 'no-store');
        assert.equal(headers.has('cookie') || headers.has('authorization'), false);
        if (!headers.has('CF-Access-Client-Id')) {
            assert.equal(init.method,'GET');
            assert.equal(headers.has('CF-Access-Client-Secret'), false);
            return anonymous(url.pathname);
        }
        assert.equal(headers.get('CF-Access-Client-Id'), client.BEEDLE_PREVIEW_CLIENT_ID);
        assert.equal(headers.get('CF-Access-Client-Secret'), client.BEEDLE_PREVIEW_CLIENT_SECRET);
        const response = url.pathname === '/health' ? health() : await handler(url,init);
        response.headers.set('x-request-id', randomUUID());
        return response;
    });
    assert.deepEqual(env, {});
    return result;
}
