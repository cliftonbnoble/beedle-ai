import type { CorpusPartitionManifest } from './corpus-partition-contract.mjs';

export interface CorpusUploadTarget {
    partitionIndex: number;
    resourceId: string;
    binding: string;
}

export const corpusUploadStorageGuardBytes: number;
export const corpusUploadSourceBinding: string;
export function corpusUploadBinding(index: number): string;
export const corpusUploadClaimQuery: string;
export function parseCorpusUploadTargets(
    text: string | undefined,
    published: CorpusPartitionManifest,
    environment: string
): Map<number, CorpusUploadTarget>;
