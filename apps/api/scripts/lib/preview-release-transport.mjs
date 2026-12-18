// Server-side transport for the existing release preview only. Never put these
// credentials in the Worker configuration, browser bundle or a release report.
const origin = 'https://beedle-api-preview.clifton23.workers.dev';
const login = 'https://clifton23.cloudflareaccess.com';
const page = 'https://codex-audit-remediation.beedle-ai.pages.dev';
const chat = '/api/assistant/chat';
const agent = 'Beedle-Release-Smoke/1.0';
const failure = () => new Error('Preview Access verification failed. Hold the release and inspect the protected preview configuration.');
function check(ok) { if (!ok) throw failure(); }
function discard(response) { void response?.body?.cancel().catch(() => {}); }

async function verifyChallenge(send, path) {
    const response = await send(new URL(path, origin), {
        method: 'GET', credentials: 'omit', redirect: 'manual', cache: 'no-store',
        signal: AbortSignal.timeout(15000), headers: { 'User-Agent': agent }
    });
    try {
        const target = new URL(response.headers.get('location'));
        const cache = (response.headers.get('cache-control') ?? '').toLowerCase().split(',').map(v => v.trim());
        check(!response.redirected && [302, 303, 307].includes(response.status) &&
            target.origin === login && !target.password && !target.username &&
            target.pathname === '/cdn-cgi/access/login/' + new URL(origin).hostname &&
            cache.includes('no-store') && !cache.includes('public'));
    } finally { discard(response); }
}

// Scope the credential independently of the URLs in the release plan. Preserve
// the actual CORS checks, including the two deliberately invalid chat requests.
function allowed(url, method, headers, body) {
    check(url.origin === origin && !url.username && !url.password && url.href === origin + url.pathname);
    const path = url.pathname;
    const from = headers.get('origin');
    const marker = headers.get('x-beedle-assistant');
    const json = headers.get('content-type') === 'application/json';
    const preflight = headers.has('access-control-request-method') || headers.has('access-control-request-headers');
    const safeHeaders = ['user-agent', 'origin', 'cache-control', 'content-type', 'x-beedle-assistant',
        'access-control-request-method', 'access-control-request-headers'];
    check([...headers.keys()].every(k => safeHeaders.includes(k)) && headers.get('user-agent') === agent);
    if (method === 'OPTIONS') {
        return path === chat && from === page && body === undefined && !marker && !json &&
            headers.get('access-control-request-method') === 'POST' &&
            headers.get('access-control-request-headers') === 'content-type, x-beedle-assistant';
    }
    if (preflight) return false;
    if (method === 'GET') {
        if (body !== undefined || marker || json) return false;
        if (path === chat) return from === page;
        if (/^\/source\/[a-zA-Z0-9_-]{1,160}$/.test(path)) return from === null || from === page;
        return path === '/admin/release-readiness' && from === null;
    }
    if (method !== 'POST' || !json || typeof body !== 'string' || body.length > 256 * 1024) return false;
    if (path === '/search') return from === null && !marker;
    if (path === chat) {
        if (body === '{}') return (from === 'https://invalid.example' && marker === '1') || (from === page && marker === null);
        return from === page && marker === '1';
    }
    // These two empty negative controls must never accept an upload payload.
    return (path === '/ingest/upload' || path === '/ingest/decision-upload') &&
        body === '{}' && from === page && marker === '1';
}

async function verifyHealth(response) {
    check(response.status === 200 && /^application\/json\b/i.test(response.headers.get('content-type') ?? ''));
    const reader = response.body.getReader();
    let bytes = 0;
    const parts = [];
    try {
        for (;;) {
            const { value, done } = await reader.read();
            if (done) break;
            bytes += value.byteLength;
            check(bytes <= 8192);
            parts.push(value);
        }
    } finally {
        void reader.cancel().catch(() => {});
        reader.releaseLock();
    }
    const data = JSON.parse(Buffer.concat(parts).toString('utf8'));
    check(data.ok === true && data.environment === 'preview' && data.corpusReadOnly === true);
}

export async function releaseTransport(environment, apiOrigin, env = process.env, send = fetch) {
    const id = env.BEEDLE_PREVIEW_CLIENT_ID;
    const secret = env.BEEDLE_PREVIEW_CLIENT_SECRET;
    // Remove before launching Wrangler or any other child process.
    delete env.BEEDLE_PREVIEW_CLIENT_ID;
    delete env.BEEDLE_PREVIEW_CLIENT_SECRET;
    if (environment === 'production') {
        check(!id && !secret);
        return { fetchImpl: send, confirm: async () => {} };
    }
    check(environment === 'preview' && apiOrigin === origin && typeof id === 'string' &&
        /^[a-f0-9]{32}\.access$/.test(id) && typeof secret === 'string' && /^[!-~]{24,256}$/.test(secret));

    async function call(url, method, headers, body, signal) {
        let response;
        try {
            headers.set('CF-Access-Client-Id', id);
            headers.set('CF-Access-Client-Secret', secret);
            response = await send(url, { method, headers, body, signal, redirect: 'manual', credentials: 'omit', cache: 'no-store' });
            // A proxy denial must not pass the application's expected 403, 404 or 503 tests.
            check(!response.redirected && !response.headers.has('location') &&
                !(response.status >= 300 && response.status < 400) &&
                !/^text\/html/i.test(response.headers.get('content-type') ?? '') &&
                /^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/i.test(response.headers.get('x-request-id') ?? ''));
            return response;
        } catch {
            discard(response);
            throw failure();
        }
    }
    async function confirm() {
        let response;
        try {
            // Probe with GET only and synthetic paths. A rule covering health
            // alone is insufficient. Never put a real case or prompt in a challenge.
            for (const path of ['/health', '/admin/release-readiness', '/source/preview-probe',
                '/search', chat, '/ingest/upload', '/ingest/decision-upload']) {
                await verifyChallenge(send, path);
            }
            response = await call(new URL('/health', origin), 'GET', new Headers({ 'User-Agent': agent }),
                undefined, AbortSignal.timeout(15000));
            await verifyHealth(response);
        } catch {
            discard(response);
            throw failure();
        }
    }
    await confirm();
    return {
        confirm,
        async fetchImpl(target, init) {
            const url = new URL(target);
            const headers = new Headers(init.headers);
            const method = init.method ?? 'GET';
            check(allowed(url, method, headers, init.body));
            return call(url, method, headers, init.body, init.signal);
        }
    };
}
