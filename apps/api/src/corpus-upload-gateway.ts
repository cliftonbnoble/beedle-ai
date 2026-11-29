import { json } from './lib/http';
import { corpusUploadPage } from './corpus-upload-page';

interface UploadGatewayEnv {
    CORPUS_UPLOAD_INTAKE: { fetch(request: Request): Promise<Response> };
    UPLOAD_ACCESS_AUD: string;
    UPLOAD_OPERATOR_EMAIL: string;
    UPLOAD_ORIGIN: string;
    UPLOADS_ENABLED?: string;
}

interface AccessContext extends ExecutionContext {
    // Cloudflare authenticates this direct invocation before supplying Access context.
    readonly access?: { readonly aud: string; getIdentity(): Promise<unknown> };
}

const statusPath = /^\/ingest\/requests\/(?:[a-f0-9]{64}|[a-f0-9-]{36})(?:\/(?:source|draft))?$/i;
const reviewPath = /^\/ingest\/review\/[a-f0-9]{64}$/;
const privateHeaders = { 'cache-control': 'private, no-store', 'x-content-type-options': 'nosniff' };

export default {
    async fetch(request: Request, env: UploadGatewayEnv, ctx: AccessContext): Promise<Response> {
        const url = new URL(request.url);
        const session = request.method === 'GET' && url.pathname === '/ingest/session';
        const upload = request.method === 'POST' && url.pathname === '/ingest/decision-upload';
        const status = request.method === 'GET' && (statusPath.test(url.pathname) || url.pathname === '/ingest/upload-key');
        const page = request.method === 'GET' && (url.pathname === '/ingest/upload' || reviewPath.test(url.pathname));
        if (url.origin !== env.UPLOAD_ORIGIN || url.search || !(session || upload || status || page))
            return json({ error: 'Not found' }, { status: 404, headers: privateHeaders });

        if (!env.UPLOAD_ACCESS_AUD || ctx.access?.aud !== env.UPLOAD_ACCESS_AUD || !env.UPLOAD_OPERATOR_EMAIL)
            return json({ error: 'Operator access required' }, { status: 403, headers: privateHeaders });
        try {
            const identity = await ctx.access.getIdentity();
            const email = identity && typeof identity === 'object' ? Reflect.get(identity, 'email') : undefined;
            if (typeof email !== 'string' || email.toLowerCase() !== env.UPLOAD_OPERATOR_EMAIL.toLowerCase())
                return json({ error: 'Operator access required' }, { status: 403, headers: privateHeaders });

            if (session) return new Response(null, { status: 204, headers: privateHeaders });
            if (page) return corpusUploadPage(env.UPLOADS_ENABLED === 'true');

            if (env.UPLOADS_ENABLED !== 'true')
                return json({ error: 'Upload intake is paused' }, { status: 503, headers: privateHeaders });

            const origin = request.headers.get('Origin');
            const fetchSite = request.headers.get('Sec-Fetch-Site');
            if (upload && (request.headers.get('X-Beedle-Upload') !== '1' ||
                (origin !== null && origin !== url.origin) || (fetchSite !== null && fetchSite !== 'same-origin')))
                return json({ error: 'The upload request must come from the operator gateway' }, { status: 403, headers: privateHeaders });

            const headers = new Headers();
            for (const name of ['content-type', 'content-length', 'idempotency-key']) {
                const value = request.headers.get(name);
                if (value !== null) headers.set(name, value);
            }
            const forwarded = new Request(request, { headers, redirect: 'manual' });
            const result = await env.CORPUS_UPLOAD_INTAKE.fetch(forwarded);
            if (result.status >= 300 && result.status < 400)
                return json({ error: 'Upload intake is unavailable' }, { status: 503, headers: privateHeaders });
            const sanitized = new Response(result.body, result);
            for (const [name, value] of Object.entries(privateHeaders)) sanitized.headers.set(name, value);
            return sanitized;
        } catch {
            return json({ error: 'Upload intake is unavailable' }, { status: 503, headers: privateHeaders });
        }
    },
} satisfies ExportedHandler<UploadGatewayEnv>;
