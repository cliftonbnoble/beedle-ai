// Manual, main-only private releases. The default/public deploy cannot select this path.
import {execFileSync} from 'node:child_process';
import {mkdtempSync,writeFileSync,rmSync,symlinkSync,lstatSync,realpathSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {pathToFileURL} from 'node:url';
import {createRequire} from 'node:module';
import {checkApproval} from './check-private-approval.mjs';
import {recoveryGate} from './lib/private-workspace-recovery.mjs';
import {assemble} from './build-private-workspace.mjs';
import {readProtectedReleaseConfig,withProtectedWranglerConfig} from './lib/protected-release-files.mjs';
import {preflight} from './lib/release-preflight.mjs';
import {parseCorpusPartitionManifest,partitionResourceBindings} from './lib/corpus-partition-contract.mjs';
import {checkAccess,checkProject,checkWorker,destination,fingerprint,linkedPagesFingerprint,privateTarget,requireCheck,requireLogin,
  resourceFingerprint,reviewFor,rollout,verifyStagingOperator} from './lib/private-workspace-release.mjs';

const cli=createRequire(import.meta.url).resolve('wrangler');
const environment=process.env;
// Wrangler writes diagnostics even when console logging is quiet. Its log
// override must end in .log to be treated as a file. Use a fresh private
// parent directory, including for read-only database checks and maintenance.
export function privateLogSink(dir){
  const sink=join(dir,'diagnostics.log');
  symlinkSync('/dev/null',sink);
  requireCheck(lstatSync(sink).isSymbolicLink()&&realpathSync(sink)==='/dev/null'&&
    lstatSync('/dev/null').isCharacterDevice(),'private diagnostics');
  return sink;
}

function invoke(cwd,args){
  // Never log subprocess output or forward GitHub or review secrets to Wrangler.
  const {PATH,HOME,CLOUDFLARE_API_TOKEN,CLOUDFLARE_ACCOUNT_ID}=environment;
  return execFileSync(process.execPath,[cli,...args],{cwd,encoding:'utf8',timeout:240000,
    stdio:['ignore','pipe','pipe'],env:{PATH,HOME,CLOUDFLARE_API_TOKEN,CLOUDFLARE_ACCOUNT_ID,
      CI:'true',NO_COLOR:'1',WRANGLER_SEND_METRICS:'false',CLOUDFLARE_LOAD_DEV_VARS_FROM_DOT_ENV:'false',
      WRANGLER_LOG_PATH:environment.WRANGLER_LOG_PATH,WRANGLER_LOG_SANITIZE:'true'}});
}

export function cloudReader(account,token,send=fetch){
  requireCheck(/^[0-9a-f]{32}$/.test(account)&&!!token,'management credentials');
  const histories=new Map();
  return async path=>{
    const response=await send('https://api.cloudflare.com/client/v4/accounts/'+account+path,
      {headers:{Authorization:'Bearer '+token},redirect:'error',signal:AbortSignal.timeout(20000)});
    requireCheck(response.ok,'management status');
    const data=await response.json();
    const page=path.match(/^\/pages\/projects\/(?:beedle-ai|beedle-owner-pilot)\/deployments\?page=(\d+)&per_page=25$/);
    const info=data.result_info;
    // Deployment history is ordered newest first. Only the head is used for
    // these three scripts. Never waive pagination checks for a full inventory.
    const head=/^\/workers\/scripts\/beedle-(?:upload-staging|workspace-(?:preview|production))\/deployments$/.test(path);
    if(head){
      const rows=data.result?.deployments;
      requireCheck(data.success===true&&!data.errors?.length&&Array.isArray(rows)&&rows.length>0&&
        (!info||info.page===1)&&(!(info?.total_pages>1)||rows.length===info.per_page)&&
        rows.every((row,i)=>Number.isFinite(Date.parse(row.created_on))&&
          (!i||Date.parse(rows[i-1].created_on)>Date.parse(row.created_on))),'current deployment page');
      return {deployments:[rows[0]]};
    }
    requireCheck(data.success===true&&!data.errors?.length&&data.result&&
      (page||!(info?.total_pages>1)),
      'management response or pagination');
    if(page){
      const n=Number(page[1]), key=path.split('?')[0], previous=histories.get(key);
      const total=info?.total_count;
      requireCheck(Array.isArray(data.result)&&info?.page===n&&info.per_page===25&&
        Number.isSafeInteger(total)&&total>0&&total<=250&&
        info.count===data.result.length&&info.count===Math.min(25,total-25*(n-1))&&
        (n===1||(previous?.next===n&&previous.total===total)),'incomplete Pages history');
      histories.set(key,{next:n+1,total});
    }
    return data.result;
  };
}

// Old deployment URLs remain separate entry points after a branch moves.
export async function deploymentHosts(get,dest,active,visit=undefined){
  const hosts=new Set([dest.root,dest.host]),seen=new Set();
  for(let n=1;n<=11;n++){
    const batch=await get('/pages/projects/'+dest.project+'/deployments?page='+n+'&per_page=25');
    requireCheck(Array.isArray(batch)&&batch.length<=25,'deployment inventory');
    for(const row of batch){
      requireCheck(typeof row.id==='string'&&!seen.has(row.id)&&seen.size<250&&
        (row.environment==='preview'||(row.environment==='production'&&dest.target==='production')),'deployment identity');
      seen.add(row.id);
      if(visit)visit(row,seen.size);
      for(const value of [row.url,...(row.aliases??[])]){
        const u=new URL(value);
        requireCheck(value==='https://'+u.hostname&&(u.hostname===dest.root||
          (/^[a-z0-9-]{1,63}$/.test(u.hostname.split('.')[0])&&u.hostname.endsWith('.'+dest.root)&&
           u.hostname.split('.').length===dest.root.split('.').length+1)),'deployment alias');
        hosts.add(u.hostname);
      }
      if(row.id===active.id)requireCheck(row.url===active.url,'deployment URL');
    }
    if(batch.length<25){
      requireCheck(seen.has(active.id),'active deployment in inventory');
      return hosts;
    }
  }
  throw Error('Private workspace hold at deployment inventory');
}

// Skipped Git pushes stay "queued/idle" in the Pages history. A real queued
// build, an unknown status or a stale project snapshot must block a release.
export async function inspectPages(get,dest,review,{closing=false,afterClose=false}={}){
  const path='/pages/projects/'+dest.project;
  const project=await get(path);
  const active=checkProject(dest,project);
  if(project.source==null){
    requireCheck(review?.linkedPages===undefined,'missing reviewed Pages source');
    return active;
  }
  const pin=linkedPagesFingerprint(project);
  if(!closing){
    const evidence=review?.linkedPages;
    requireCheck(evidence?.project===pin&&typeof evidence.rehearsal==='string'&&
      /^[a-f0-9]{64}$/.test(evidence.rehearsal)&&evidence.rehearsal!==pin&&
      !Object.values(review).includes(evidence.rehearsal),'reviewed Git-linked Pages rehearsal');
  }
  // Keep space for the candidate, emergency closure and restoration. Closure
  // itself does not require a new release review or recovery credential.
  const reserve=closing?(afterClose?1:2):(review.baselinePages===active.id?3:2);
  let latestSeen=false;
  await deploymentHosts(get,dest,active,(row,count)=>{
    requireCheck(count+reserve<=250,'Pages recovery capacity');
    const stage=row.latest_stage;
    const skipped=row.is_skipped===true&&stage?.name==='queued'&&stage.status==='idle';
    const finished=row.is_skipped===false&&((stage?.name==='deploy'&&stage.status==='success')||
      stage?.status==='failure'||stage?.status==='canceled');
    requireCheck(skipped||finished,'pending Pages deployment');
    if(row.id===active.id)requireCheck(finished&&row.environment==='production'&&
      stage.name==='deploy'&&stage.status==='success'&&row.deployment_trigger?.type==='ad_hoc'&&
      row.deployment_trigger.metadata?.branch===dest.branch&&row.deployment_trigger.metadata.commit_dirty===false&&
      row.deployment_trigger.metadata?.commit_hash===active.deployment_trigger.metadata.commit_hash,
      'serving Pages record');
    if(count===1)latestSeen=row.id===project.latest_deployment?.id;
  });
  const end=await get(path);
  const verified=checkProject(dest,end);
  requireCheck(latestSeen&&end.latest_deployment?.id===project.latest_deployment.id&&
    linkedPagesFingerprint(end)===pin&&verified.id===active.id&&verified.url===active.url&&
    verified.deployment_trigger.metadata.commit_hash===active.deployment_trigger.metadata.commit_hash,
    'Pages changed during inspection');
  return verified;
}

export function compareBindings(settings,worker){
  const b=new Map(settings.bindings.map(item=>[item.name,item]));
  const expected=1+worker.d1_databases.length+worker.services.length+worker.r2_buckets.length+
    worker.ratelimits.length+Object.keys(worker.vars).length;
  return b.size===expected&&settings.bindings.length===expected&&
    b.get('WORKSPACE_CONFIG')?.type==='secret_text'&&
    Object.entries(worker.vars).every(([k,v])=>b.get(k)?.type==='plain_text'&&b.get(k).text===v)&&
    worker.d1_databases.every(d=>b.get(d.binding)?.type==='d1'&&b.get(d.binding).id===d.database_id&&
      b.get(d.binding).database_id===d.database_id)&&
    b.get('SOURCE_BUCKET')?.type==='r2_bucket'&&b.get('SOURCE_BUCKET').bucket_name===worker.r2_buckets[0].bucket_name&&
    b.get('ASSISTANT_MODEL')?.type==='service'&&!b.get('ASSISTANT_MODEL').entrypoint&&
    b.get('ASSISTANT_MODEL').service===worker.services[0].service&&
    [undefined,'production'].includes(b.get('ASSISTANT_MODEL').environment)&&
    worker.ratelimits.every(r=>b.get(r.name)?.type==='ratelimit'&&String(b.get(r.name).namespace_id)===r.namespace_id&&
      b.get(r.name).simple?.limit===r.simple.limit&&b.get(r.name).simple.period===r.simple.period);
}

// A rollback restores executable code, not a historical database snapshot.
// Require the protected baseline to read the same corpus, even when the
// fallback is a different revision. Its archive and roster need review too.
export function checkProductionFallback(review,active,serving,settings,worker){
  const dest=destination('production');
  const meta=active?.deployment_trigger?.metadata;
  const fallback=review.rollback;
  const manifest=parseCorpusPartitionManifest(worker.vars.CORPUS_PARTITIONS_JSON);
  requireCheck(review.target==='production'&&worker.name===dest.api&&review.documents===14031&&
    manifest.documents===review.documents&&manifest.publishedDocuments===review.documents&&
    resourceFingerprint(worker)===review.resources&&partitionResourceBindings(worker,manifest).length===32&&
    active?.project_name===dest.project&&active.environment==='production'&&active.id===review.baselinePages&&
    active.latest_stage?.status==='success'&&active.latest_stage.name==='deploy'&&meta?.branch===dest.branch&&
    meta.commit_dirty===false&&/^[a-f0-9]{40}$/.test(meta.commit_hash)&&
    serving?.id===review.baselineWorker&&fallback?.revision===meta.commit_hash&&
    fallback.pages===active.id&&fallback.worker===serving.id&&fallback.target==='production'&&
    fallback.documents===review.documents&&fallback.resources===review.resources&&
    fallback.roster===review.roster&&fallback.audience===review.audience&&
    /^[0-9a-f]{64}$/.test(fallback.archive)&&/^[0-9a-f]{64}$/.test(fallback.rehearsal)&&
    fallback.archive!==fallback.rehearsal&&fingerprint(fallback)===review.rollbackEvidence,
    'protected production fallback');
  const previous={...worker,vars:{...worker.vars,RELEASE_REVISION:meta.commit_hash}};
  requireCheck(compareBindings(serving.resources,previous)&&compareBindings(settings,previous),
    'rollback corpus bindings');
}

export function controls(get,dest,review,worker,challenge=requireLogin){
  const script='/workers/scripts/'+dest.api;
  const inspect=async()=>{
    requireCheck(/^[a-f0-9-]{36}$/.test(review.appId),'Access identifier');
    const app='/access/apps/'+review.appId;
    const current=await get(app);
    requireCheck(current.allowed_idps?.length===1&&/^[a-f0-9-]{36}$/.test(current.allowed_idps[0]),'identity provider');
    const policies=await get(app+'/policies');
    checkAccess(dest,review,current,policies,await get('/access/identity_providers/'+current.allowed_idps[0]));
    if(dest.target==='preview')await verifyStagingOperator(get,current,policies);
    const active=await inspectPages(get,dest,review);
    const settings=await get(script+'/settings');
    const deployment=async()=>(await get(script+'/deployments')).deployments[0];
    const head=await deployment();
    const version=checkWorker(dest,settings,await get(script+'/subdomain'),await get(script+'/schedules'),
      await get('/workers/domains'),head);
    const serving=await get(script+'/versions/'+version);
    const end=await deployment();
    requireCheck(serving?.id===version&&Array.isArray(serving.resources?.bindings)&&
      typeof head.id==='string'&&head.id.length>0&&end?.id===head.id&&end?.versions?.length===1&&end.versions[0].percentage===100&&
      end.versions[0].version_id===version,'serving member version');
    if(dest.target==='production'&&version===review.baselineWorker)
      checkProductionFallback(review,active,serving,settings,worker);
    return {pages:active.id,worker:version,exact:compareBindings(settings,worker)&&
      compareBindings(serving.resources,worker),active};
  };
  const anonymous=async({active},full=true)=>{
    const host=new URL(active.url).hostname;
    requireCheck(host.endsWith('.'+dest.root)&&/^[a-f0-9]{8}$/.test(host.split('.')[0])&&
      host.length===dest.root.length+9,'deployment host');
    const sites=full?await deploymentHosts(get,dest,active):new Set([host,dest.host,dest.root]);
    for(const name of sites)for(const path of ['/','/gateway/v1/session','/gateway/v1/history-key','/uploads'])
      await challenge(name,path);
    // The release credential has seven separate path scopes. Check each
    // anonymously with GET, without invoking an upload or the model.
    for(const path of ['/health','/admin/release-readiness','/source/synthetic','/search','/api/assistant/chat',
      '/ingest/upload','/ingest/decision-upload'])
      await challenge(dest.legacy+'.clifton23.workers.dev',path);
    await challenge(dest.operator+'.clifton23.workers.dev','/ingest/upload');
  };
  return {inspect,anonymous};
}

export async function confirmPilot(pilot,proof){
  const current=await pilot.inspect();
  requireCheck(current.exact&&current.pages===proof.pages&&current.worker===proof.worker&&
    current.active.deployment_trigger.metadata.commit_hash===proof.revision,'preview still current');
  await pilot.anonymous(current,false);
}

export function checkPagesAck(dest,active,output,commit){
  const receipt=output.match(/https:\/\/([0-9a-f]{8})\.[a-z0-9-]+\.pages\.dev\b/g)??[];
  requireCheck(receipt.includes(active.url)&&new URL(active.url).hostname.endsWith('.'+dest.root)&&
    active.project_name===dest.project&&active.deployment_trigger.metadata.commit_hash===commit&&
    active.deployment_trigger.metadata.commit_dirty===false&&active.latest_stage.name==='deploy','Pages acknowledgement');
}

export function writeClosedPackage(dir){
  writeFileSync(join(dir,'_routes.json'),JSON.stringify({version:1,include:['/*'],exclude:[]}),{flag:'wx'});
  writeFileSync(join(dir,'_worker.js'),`export default {
  async fetch() {
    return new Response('Workspace temporarily closed.',{status:403,headers:{
      'Content-Type':'text/plain; charset=utf-8','Cache-Control':'private, no-store',
      'X-Content-Type-Options':'nosniff','Referrer-Policy':'no-referrer','X-Robots-Tag':'noindex, nofollow'
    }});
  }
};\n`,{flag:'wx'});
}

async function run(dir){
  const {TARGET:target,GITHUB_SHA:revision,PRIVATE_ACTION:action}=environment;
  requireCheck(environment.GITHUB_REPOSITORY==='cliftonbnoble/beedle-ai'&&environment.GITHUB_REF==='refs/heads/main'&&
    environment.GITHUB_EVENT_NAME==='workflow_dispatch'&&environment.GITHUB_RUN_ATTEMPT==='1'&&
    /^[0-9a-f]{40}$/.test(revision)&&['close','release'].includes(action),'protected manual job');
  const dest=destination(target);
  requireCheck(!!environment.CLOUDFLARE_API_TOKEN,'deployment credential');
  const get=cloudReader(environment.CLOUDFLARE_ACCOUNT_ID,environment.WORKSPACE_READ_TOKEN);
  delete environment.WORKSPACE_READ_TOKEN;
  environment.WRANGLER_LOG_PATH=privateLogSink(dir);
  environment.WRANGLER_LOG_SANITIZE='true';
  environment.CLOUDFLARE_LOAD_DEV_VARS_FROM_DOT_ENV='false';
  const upload=path=>invoke(mkdtempSync(join(dir,'site-')),['pages','deploy',path,'--project-name',dest.project,'--branch',dest.branch,
    '--commit-hash',revision,'--commit-dirty=false','--commit-message','Private workspace '+action]);
  if(action==='close'){
    // No old public build is eligible as a fallback, including on the first cutover.
    const prior=await inspectPages(get,dest,null,{closing:true});
    requireCheck(prior.id===environment.CLOSE_BASELINE,'exact maintenance target');
    const path=mkdtempSync(join(dir,'closed-'));
    writeClosedPackage(path);
    const output=upload(path);
    const closed=await inspectPages(get,dest,null,{closing:true,afterClose:true});
    requireCheck(closed.id!==prior.id,'maintenance readback');
    checkPagesAck(dest,closed,output,revision);
    await requireLogin(dest.host,'/gateway/v1/session');
    console.log('Closed package confirmed. Leave traffic restricted pending signed-in checks.');
    return;
  }
  const ownerToken=environment.GH_TOKEN;
  delete environment.GH_TOKEN;
  const {WORKSPACE_RECOVERY_BUCKET:bucket,WORKSPACE_RECOVERY_PUBLIC_KEY:key,
    WORKSPACE_RECOVERY_GRANT_JSON:rawGrant}=environment;
  delete environment.WORKSPACE_RECOVERY_GRANT_JSON;
  delete environment.WORKSPACE_RECOVERY_PUBLIC_KEY;
  delete environment.WORKSPACE_RECOVERY_BUCKET;
  requireCheck(rawGrant&&key&&bucket,'missing recovery settings');
  const review=JSON.parse(environment.WORKSPACE_REVIEW_JSON);
  const proof=target==='production'?JSON.parse(environment.PRIVATE_PREVIEW_RECEIPT):undefined;
  reviewFor(target,revision,review,proof);
  const file=join(dir,'bindings.json');
  writeFileSync(file,environment.RELEASE_PARTITION_BINDINGS_JSON,{mode:0o600,flag:'wx'});
  delete environment.RELEASE_PARTITION_BINDINGS_JSON;
  delete environment.WORKSPACE_REVIEW_JSON;
  const config=readProtectedReleaseConfig(file);
  const {pins,worker}=privateTarget(config,review);
  const pilot=proof?controls(get,destination('preview'),{...proof,appId:review.previewAppId},privateTarget(config,proof).worker):undefined;
  const recheck=async()=>{
    if(pilot)await confirmPilot(pilot,proof);
    requireCheck(await checkApproval({...environment,GH_TOKEN:ownerToken}),'current main and approval');
    reviewFor(target,revision,review,proof);
  };
  await recheck();
  requireCheck(!Object.values(config.env).some(t=>t.r2_buckets.some(b=>b.bucket_name===bucket)),
    'separate recovery storage');
  const source=join(dir,'assembled'),restored=join(dir,'restored');
  const bundle=await assemble(source,undefined,pins);
  const artifact=fingerprint(bundle.hashes);
  const retain=recoveryGate({review,run:environment.GITHUB_RUN_ID,account:environment.CLOUDFLARE_ACCOUNT_ID,
    bucket,key,grant:JSON.parse(rawGrant),artifact,source,destination:restored});
  const result=await rollout({review,retain,recheck,...controls(get,dest,review,worker),
    verifyData:async()=>{
      const report=await withProtectedWranglerConfig(config,configPath=>preflight(config,target,{configPath}));
      requireCheck(report.corpusReadOnly&&report.partitionCount===32&&report.publishedDocuments===review.documents,
        'release database contract');
      reviewFor(target,revision,review,proof);
    },
    uploadWorker:()=>{
      reviewFor(target,revision,review,proof);
      // Deploy the readback itself. Keep transient settings outside both trees.
      const work=mkdtempSync(join(dir,'worker-'));
      const wrangler=join(work,'wrangler.json');
      writeFileSync(wrangler,JSON.stringify({...worker,main:'../restored/member.mjs'}),{mode:0o600,flag:'wx'});
      const outText=invoke(work,['deploy','--config',wrangler,'--no-bundle','--tag',revision]);
      return outText.match(/Current Version ID:\s*([a-f0-9-]{36})/)?.[1];
    },
    uploadPages:()=>{
      reviewFor(target,revision,review,proof);
      return upload(join(restored,'pages'));
    },
    observePages:({active},output)=>checkPagesAck(dest,active,output,revision)
  });
  const receipt={...result,artifact};
  if(target==='preview')writeFileSync(environment.GITHUB_OUTPUT,'receipt='+JSON.stringify(receipt)+'\n',{flag:'a'});
  console.log('Private deployment metadata and anonymous challenges verified. Receipt digest',fingerprint(receipt));
  console.log('Signed-in functional checks still required.');
}

if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
  const dir=mkdtempSync(join(tmpdir(),'beedle-private-'));
  try{await run(dir);}
  catch(e){
    console.error(/^Private workspace hold at [A-Za-z0-9 /-]+$/.test(e?.message)?e.message:
      'Private release stopped. Reconcile any issued deployment before a new attempt.');
    process.exitCode=1;
  } finally {rmSync(dir,{recursive:true,force:true});}
}
