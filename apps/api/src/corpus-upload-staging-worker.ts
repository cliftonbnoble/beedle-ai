import operatorGateway from './corpus-upload-gateway';
import { handleCorpusUploadIntake } from './corpus-upload-intake';
import { deploymentEnvironment } from './lib/deployment';
import type { Env } from './lib/types';

type GatewayEnv = Parameters<typeof operatorGateway.fetch>[1];
type StagingEnv = Env & Omit<GatewayEnv, 'CORPUS_UPLOAD_INTAKE'>;

// An existing Access-protected staging Worker can exercise the same gateway and
// intake code without allocating a second service or reaching published shards.
export default {
    fetch(request, env, ctx) {
        if (env.APP_ENV !== 'preview' || env.RELEASE_MAINTENANCE_ONLY === 'true') {
            return new Response(null, { status: 404 });
        }
        return operatorGateway.fetch(request, { ...env, CORPUS_UPLOAD_INTAKE: {
            fetch: async forwarded => handleCorpusUploadIntake(forwarded, deploymentEnvironment(env)),
        } }, ctx);
    },
} satisfies ExportedHandler<StagingEnv>;
