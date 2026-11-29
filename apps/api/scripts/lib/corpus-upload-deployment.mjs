import { parseCorpusPartitionManifest, partitionResourceBindings } from './corpus-partition-contract.mjs';
import { corpusUploadBinding, corpusUploadClaimQuery, corpusUploadSourceBinding, parseCorpusUploadTargets } from './corpus-upload-targets.mjs';

const resourceName = /^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$/;
const keys = (value, fields) => value && typeof value === 'object' &&
    Object.keys(value).sort().join(',') === [...fields].sort().join(',');

export function buildCorpusUploadDeployment(config, releaseBindings, profile, environment) {
    if (!['preview','production'].includes(environment) || !keys(profile,['worker','sourceBucket','databases']) ||
        !resourceName.test(profile.worker) || !resourceName.test(profile.sourceBucket) || !Array.isArray(profile.databases))
        throw new Error('A reviewed isolated intake deployment profile is required');
    const selected = releaseBindings[environment];
    const published = parseCorpusPartitionManifest(selected.partitionManifest);
    const releaseResources = ['preview','production'].map(name => releaseBindings[name]);
    partitionResourceBindings({d1_databases:selected.databases},published);
    const protectedIds = new Set(releaseResources.flatMap(row=>row.databases.map(db=>db.database_id)));
    const protectedNames = new Set(releaseResources.flatMap(row=>row.databases.map(db=>db.database_name)));
    if (releaseResources.some(row=>row.sourceBucket===profile.sourceBucket) ||
        ['preview','production'].some(name=>config.env[name].name===profile.worker))
        throw new Error('Intake cannot reuse a published bucket or Worker');
    const names = new Set();
    for (const row of profile.databases) {
        if (!keys(row,['partitionIndex','database_name','database_id']) || !resourceName.test(row.database_name) ||
            names.has(row.database_name) || protectedNames.has(row.database_name) || protectedIds.has(row.database_id))
            throw new Error('Intake database storage must be isolated from every published target');
        names.add(row.database_name);
    }
    const targetsJson = JSON.stringify(profile.databases.map(row=>[row.partitionIndex,row.database_id]));
    parseCorpusUploadTargets(targetsJson,published,environment);
    const vars = config.env[environment].vars;
    return {
        name:profile.worker,main:'src/corpus-upload-worker.ts',
        compatibility_date:config.compatibility_date,compatibility_flags:config.compatibility_flags,
        workers_dev:false,preview_urls:false,upload_source_maps:true,
        vars:{ APP_ENV:environment,DEPLOYMENT_READY:'true',VECTOR_NAMESPACE:vars.VECTOR_NAMESPACE,
            SOURCE_PROXY_BASE_URL:vars.SOURCE_PROXY_BASE_URL,CORPUS_PARTITIONS_JSON:selected.partitionManifest,
            CORPUS_UPLOAD_TARGETS_JSON:targetsJson },
        r2_buckets:[{binding:corpusUploadSourceBinding,bucket_name:profile.sourceBucket}],
        d1_databases:profile.databases.map(row=>({
            binding:corpusUploadBinding(row.partitionIndex),
            database_name:row.database_name,database_id:row.database_id,
        })),
    };
}

export async function inspectCorpusUploadClaims(config, execute) {
    const manifest = parseCorpusPartitionManifest(config.vars.CORPUS_PARTITIONS_JSON);
    const targets = parseCorpusUploadTargets(config.vars.CORPUS_UPLOAD_TARGETS_JSON,manifest,config.vars.APP_ENV);
    for (const [partitionIndex,target] of targets) {
        const rows = await execute(target.binding,corpusUploadClaimQuery);
        if (!Array.isArray(rows) || rows.length !== 1 || rows[0]?.partitionIndex !== partitionIndex ||
            rows[0]?.resourceId !== target.resourceId)
            throw new Error('An intake database is missing its exact physical claim');
    }
}
