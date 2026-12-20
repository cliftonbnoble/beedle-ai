// Aggregate shard sizes from the December 19 read-only preflight. No real
// database IDs, users, credentials or document contents belong in this test.
export const recoverySizes=Object.freeze([415,477,463,427,446,416,432,413,419,444,430,457,411,433,417,427,
    469,476,421,470,413,463,452,425,439,441,419,418,464,433,439,462]);

export function recoveryFixture(template) {
    const input=protectedBindingsFixture(template);
    const live=input.production;
    const m=JSON.parse(live.partitionManifest);
    const total=recoverySizes.reduce((a,b)=>a+b,0);
    live.partitionManifest=JSON.stringify({...m,version:2,inheritedSeals:[],documents:total,publishedDocuments:total,
        partitions:recoverySizes.map((count,index)=>[count,count,1,live.databases[index].database_id,null])});
    live.collectionInventory=JSON.stringify({...JSON.parse(live.collectionInventory),inventoryDocuments:14071});
    return input;
}

export function protectedBindingsFixture(template) {
    const bindings = { version: 1 };
    for (const [slot, environment] of ['preview', 'production'].entries()) {
        const target = template.env[environment];
        const manifests = {
            sourceManifestSha256: String(slot + 1).repeat(64),
            restorePlanSha256: String(slot + 3).repeat(64),
        };
        bindings[environment] = {
            databases: target.d1_databases.map(({ binding }, index) => ({
                binding,
                database_name: `fixture-${environment}-${index}`,
                database_id: `00000000-0000-4000-8000-${String((slot + 1) * 100 + index).padStart(12, '0')}`,
            })),
            sourceBucket: `fixture-${environment}-sources`,
            partitionManifest: JSON.stringify({
                version: 1, partitionCount: 32, readOnly: true, ...manifests,
                catalogVersion: 'fixture', catalogSha256: 'a'.repeat(64),
                restoreOwnerId: `00000000-0000-4000-8000-${String(slot + 1).padStart(12, '0')}`,
                documents: 32, publishedDocuments: 32,
                partitions: target.d1_databases.map(({ binding }, index) => ({
                    index, binding, documents: 1, publishedDocuments: 1, revision: 1,
                })),
            }),
            collectionInventory: JSON.stringify({ inventoryDocuments: 64, ...manifests }),
        };
    }
    return bindings;
}
