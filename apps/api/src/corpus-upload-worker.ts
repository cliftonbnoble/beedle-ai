import { WorkerEntrypoint } from 'cloudflare:workers';
import { handleCorpusUploadIntake } from './corpus-upload-intake';
import { deploymentEnvironment } from './lib/deployment';
import { json } from './lib/http';
import type { Env } from './lib/types';

export default {
    fetch() { return new Response(null,{status:404}); },
} satisfies ExportedHandler<Env>;

// Only the authenticated operator gateway receives this named service binding.
export class CorpusUploadIntake extends WorkerEntrypoint<Env> {
    async fetch(request: Request): Promise<Response> {
        try {
            const env = deploymentEnvironment(this.env);
            if (env.APP_ENV === 'local' || env.RELEASE_MAINTENANCE_ONLY === 'true')
                return json({error:'Corpus intake is unavailable'},{status:503});
            return await handleCorpusUploadIntake(request,env);
        } catch {
            return json({error:'Corpus intake is unavailable'},{status:503});
        }
    }
}
