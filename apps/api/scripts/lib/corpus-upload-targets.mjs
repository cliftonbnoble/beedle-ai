const uuid = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
export const corpusUploadStorageGuardBytes = 512 * 1024 * 1024;
export const corpusUploadSourceBinding = 'CORPUS_UPLOAD_SOURCE_BUCKET';
export const corpusUploadBinding = index => `CORPUS_UPLOAD_DB_${String(index).padStart(2,'0')}`;
export const corpusUploadClaimQuery = `SELECT partition_index AS partitionIndex, resource_id AS resourceId
 FROM corpus_upload_target WHERE singleton=1`;

export function parseCorpusUploadTargets(text, published, environment) {
    if (typeof text !== 'string' || text.length > 5000 || !published || published.version !== 2)
        throw new Error('Corpus upload targets require a resource-bound published manifest');
    const rows = JSON.parse(text);
    if (!Array.isArray(rows) || rows.length < 1 || rows.length > 32 ||
        (environment === 'production' && rows.length !== 32))
        throw new Error('The corpus intake partition map is incomplete');
    const resources = new Set(published.partitions.map(part => part.resourceId));
    const targets = new Map();
    for (const row of rows) {
        if (!Array.isArray(row) || row.length !== 2)
            throw new Error('Invalid corpus intake target');
        const [partitionIndex, resourceId] = row;
        if (!Number.isSafeInteger(partitionIndex) || partitionIndex < 0 || partitionIndex >= 32 ||
            targets.has(partitionIndex) || typeof resourceId !== 'string' || !uuid.test(resourceId) ||
            resources.has(resourceId))
            throw new Error('Corpus intake targets must be unique and independent of published shards');
        resources.add(resourceId);
        targets.set(partitionIndex,{ partitionIndex, resourceId, binding: corpusUploadBinding(partitionIndex) });
    }
    return targets;
}
