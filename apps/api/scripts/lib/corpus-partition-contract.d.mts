interface Partition {
 index:number;binding:string;documents:number;publishedDocuments:number;revision:number;
}
interface PartitionSeal {
 sourceManifestSha256:string;restoreOwnerId:string;restorePlanSha256:string;
}
interface ManifestShared extends PartitionSeal {
 partitionCount:32;readOnly:true;catalogVersion:string;catalogSha256:string;documents:number;publishedDocuments:number;
}
export interface ReviewedDraftDeclaration {
 partitionIndex:number;documentId:string;documentRevision:number;reviewSha256:string;sourceSha256:string;
}
export interface ReviewedReleaseRecord extends ReviewedDraftDeclaration {ownerId:string;planSha256:string}
export interface ReviewedBatchDeclaration {
 count:number;sha256:string;inventoryCount:number;inventorySha256:string;ledgerPartitions:number[];legacyPartition:number|null;
}
export type CorpusPartitionManifest = ManifestShared & (
 {version:1;reviewedDraft?:undefined;reviewedBatch?:undefined;partitions:Partition[]} |
 {version:2;reviewedDraft?:ReviewedDraftDeclaration;reviewedBatch?:ReviewedBatchDeclaration;
   partitions:Array<Partition & {resourceId:string;inheritedSeal:PartitionSeal|null}>}
);
export const partitionIntegrityCommands:Record<'metadata'|'body'|'phrase'|'physical'|'foreign_keys'|'source_sha',{command:string;sha256:string}>;
export const corpusPartitionPolicy:{id:string;partitions:number;readOnly:boolean;lexicalOnly:boolean;routing:string;candidateDocuments:number;fanout:number;rankingVersion:string;integrityCommands:Record<string,string>};
export function corpusPartitionBinding(index:number):string;
export function parseCorpusPartitionManifest(text:string):CorpusPartitionManifest;
export function partitionResourceBindings(target:{d1_databases:Array<{binding:string;database_name:string;database_id:string}>},manifest:CorpusPartitionManifest):Array<{binding:string;database_name:string;database_id:string}>;
export const partitionProofQuery:string;
export const partitionResourceClaimQuery:string;
export const reviewedDraftProofQuery:string;
export const reviewedDraftPublicationPolicy:'reviewed-draft-v1';
export const reviewedBatchPublicationPolicy:'reviewed-batch-v1';
export const reviewedBatchLimit:10;
export function partitionReviewedProofQuery(manifest:CorpusPartitionManifest,index:number):string|null;
export function assertReviewedDraftRouting(manifest:CorpusPartitionManifest):Promise<void>;
export function partitionProofProblems(manifest:CorpusPartitionManifest,index:number,row:Record<string,unknown>|null,
 claim?:Record<string,unknown>|null,draftProof?:Record<string,unknown>|null,batchProofs?:Record<string,unknown>[]):string[];
export function reviewedBatchFingerprint(declarations:ReviewedDraftDeclaration[]):Promise<string>;
export function assertReviewedBatchInventory(manifest:CorpusPartitionManifest,rows:Record<string,unknown>[]):Promise<void>;
export function composeReviewedBatch(previous:CorpusPartitionManifest,priorRows:ReviewedReleaseRecord[],next:CorpusPartitionManifest,
 additions:ReviewedDraftDeclaration[],legacyPartition?:number|null):Promise<{batch:ReviewedBatchDeclaration;rows:ReviewedReleaseRecord[]}>;
export const corpusReviewCacheProofQuery:string;
export function manifestTextFingerprint(text:string):Promise<string>;
export function corpusReviewCacheProblems(manifest:CorpusPartitionManifest,manifestSha:string,row:Record<string,unknown>|null,policy:string):string[];
