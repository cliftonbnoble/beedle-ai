import type {Env} from '../lib/types';
import {ServiceUnavailableError} from '../lib/http';
import {corpusPartitions,corpusPartitionBinding} from './corpus-partitions';

function denyWrite(): never {
  throw new ServiceUnavailableError('Assistant research requires read-only access');
}

export function readOnlyResearchDatabase(database: D1Database): D1Database {
  function wrapStatement(statement: D1PreparedStatement): D1PreparedStatement {
    return {
      bind: (...values: unknown[]) => wrapStatement(statement.bind(...values)),
      all: statement.all.bind(statement),
      first: statement.first.bind(statement),
      raw: statement.raw.bind(statement),
      run: denyWrite
    };
  }
  return {
    prepare(sql) {
      if (!/^\s*(SELECT|WITH)\b/i.test(sql) || /;|\b(INSERT|UPDATE|DELETE|REPLACE|DROP|CREATE|ALTER|ATTACH|DETACH|PRAGMA|REINDEX)\b/i.test(sql))
        return denyWrite();
      return wrapStatement(database.prepare(sql));
    },
    batch: denyWrite,
    exec: denyWrite,
    withSession: denyWrite,
    dump: denyWrite
  };
}

export function readOnlyResearchEnvironment(env:Env):Env {
  const membership=corpusPartitions(env);
  if(!membership) throw new ServiceUnavailableError('Assistant research requires the partitioned corpus');
  const result={...env, CORPUS_COORDINATOR_DB:undefined, CORPUS_PUBLICATION_CANDIDATE_DB:undefined,
    AI:undefined, VECTOR_INDEX:undefined, VECTOR_JOBS_QUEUE:undefined, LLM_API_KEY:undefined, ASSISTANT_MODEL:undefined,
    VECTOR_LIFECYCLE_READY:'false',VECTOR_FILTERS_READY:'false',
    SOURCE_BUCKET:new Proxy(env.SOURCE_BUCKET,{get(target,property) {
      return property==='get' ? target.get.bind(target) : denyWrite;
    }})};
  for(const partition of membership.partitions) {
    const binding=corpusPartitionBinding(partition.index);
    Reflect.set(result,binding,readOnlyResearchDatabase(partition.database));
  }
  return result;
}
