import type { Env } from "../lib/types";
import { RequestConflictError, SearchIndexUnavailableError, SearchWorkBudgetError } from "../lib/http";
import {corpusPartitionPolicy,parseCorpusPartitionManifest,corpusPartitionBinding as bindingName,type CorpusPartitionManifest} from '../../scripts/lib/corpus-partition-contract.mjs';
export type {CorpusPartitionManifest};
export type CorpusPartition = CorpusPartitionManifest["partitions"][number] & { database: Env["DB"] };
type PartitionEnvironment = Pick<Env, "DB"> & {
  CORPUS_PARTITIONS_JSON?: string;
  CORPUS_COORDINATOR_DB?: Env["DB"];
  CORPUS_LOCAL_PARTITION?: number;
};

export function corpusPartitionBinding(index: number) {
  if (!Number.isInteger(index) || index < 0 || index >= 32) throw new Error("Invalid corpus partition index");
  return bindingName(index);
}

// This is a deployment declaration. The release controller independently verifies
// physical binding IDs, source ownership and complete per-database proof.
export function corpusPartitions(env: PartitionEnvironment): {manifest: CorpusPartitionManifest; partitions: CorpusPartition[]} | null {
  if (env.CORPUS_PARTITIONS_JSON === undefined || env.CORPUS_PARTITIONS_JSON === "") {
    if(env.CORPUS_COORDINATOR_DB||Array.from({length:31},(_,index)=>bindingName(index+1)).some(name=>Reflect.get(env,name)))
      throw new SearchIndexUnavailableError('Restored corpus partition manifest is missing.');
    return null;
  }
  try {
    const manifest = parseCorpusPartitionManifest(env.CORPUS_PARTITIONS_JSON);
    const seen = new Set<Env["DB"]>();
    const partitions = manifest.partitions.map((part, index) => {
      if (part.index !== index || part.binding !== corpusPartitionBinding(index) || part.publishedDocuments > part.documents) throw new Error("Invalid partition mapping");
      const database = (index === 0 ? env.CORPUS_COORDINATOR_DB ?? env.DB : Reflect.get(env, part.binding)) as Env["DB"] | undefined;
      if (!database || typeof database.prepare !== "function" || typeof database.batch !== "function" || seen.has(database)) throw new Error("Missing or aliased partition binding");
      seen.add(database);
      return { ...part, database };
    });
    if (partitions.reduce((n, part) => n + part.documents, 0) !== manifest.documents ||
        partitions.reduce((n, part) => n + part.publishedDocuments, 0) !== manifest.publishedDocuments) throw new Error("Incomplete corpus counts");
    return { manifest, partitions };
  } catch {
    throw new SearchIndexUnavailableError("Restored corpus partition configuration is unavailable.");
  }
}

export async function corpusPartitionIndex(documentId: string): Promise<number> {
  if (!documentId || new TextEncoder().encode(documentId).length > 512) throw new Error("Invalid document identity");
  const bytes = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(documentId));
  return new DataView(bytes).getUint32(0, false) % 32;
}

export async function documentPartitionEnvironment(env: Env, documentId: string): Promise<Env> {
  const layout = corpusPartitions(env);
  if (!layout) return env;
  const index = await corpusPartitionIndex(documentId);
  return { ...env, DB: layout.partitions[index]!.database,
    CORPUS_COORDINATOR_DB: layout.partitions[0]!.database, CORPUS_LOCAL_PARTITION: index };
}

export async function mapPartitions<T, R>(parts: readonly T[], run: (part: T) => Promise<R>) {
  const results: R[] = [];
  let next = 0;
  let stopped = false;
  const worker = async () => {
    while (!stopped && next < parts.length) {
      const index = next++;
      try {
        results[index] = await run(parts[index]!);
      } catch (error) {
        stopped = true;
        throw error;
      }
    }
  };
  await Promise.all(Array.from({length:Math.min(parts.length,corpusPartitionPolicy.fanout)},worker));
  return results;
}

export function assertPartitionRevision(revision: number | null, expected: number): asserts revision is number {
  if (!Number.isSafeInteger(revision) || revision !== expected) throw new RequestConflictError("The restored corpus changed. Reload after the release state is reconciled.");
}

// D1 may wrap a connection or storage reset in D1_ERROR. Other database
// failures (including overload, schema and permission errors) stay terminal.
function transientRevisionRead(error: unknown) {
  if (!(error instanceof Error)) return false;
  const transient = /network connection lost|replica disconnected from primary|cannot resolve D1 DB due to transient issue on remote node|D1 DB reset because its code was updated|internal error (?:while starting up|in) D1 DB storage caused object to be reset/i;
  return transient.test(error.message) || (error.cause instanceof Error && transient.test(error.cause.message));
}

// The first restoration release is immutable/read-only. Every partition epoch
// must match its sealed release manifest; a changed partition fails closed even
// when the coordinator's own epoch has not changed.
export async function assertCorpusPartitionRevisions(env: PartitionEnvironment, budget?: Env["SEARCH_WORK_BUDGET"]): Promise<number | null> {
  const layout = corpusPartitions(env);
  if (!layout) return null;
  const revisions = await mapPartitions(layout.partitions, async part => {
    const read = () => part.database.prepare("SELECT revision FROM vector_lifecycle_epoch WHERE singleton=1").first<number>("revision");
    let revision: number | null;
    try {
      revision = await read();
    } catch (error) {
      if (error instanceof SearchWorkBudgetError) throw error;
      const unavailable = new SearchIndexUnavailableError("Restored corpus revision is unavailable.");
      if (!budget || !transientRevisionRead(error) || !budget.claimRevisionRetry()) throw unavailable;
      // Share one retry across the request. Keep it in this fanout slot and
      // reuse the budgeted binding so only this read is repeated.
      await budget.bounded(() => new Promise<void>(resolve => setTimeout(resolve, 25 + Math.random() * 25)));
      try {
        revision = await read();
      } catch (retryError) {
        if (retryError instanceof SearchWorkBudgetError) throw retryError;
        throw unavailable;
      }
    }
    assertPartitionRevision(revision, part.revision);
    return revision;
  });
  return revisions[0]!;
}
