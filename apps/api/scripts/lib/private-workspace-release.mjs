import {createHash} from 'node:crypto';
import {memberBudgets} from '../build-private-workspace.mjs';
import {parseCorpusPartitionManifest} from './corpus-partition-contract.mjs';

export const sha=text=>createHash('sha256').update(text).digest('hex');
const digest=/^[0-9a-f]{64}$/;
const revision=/^[0-9a-f]{40}$/;
const id=/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const team='https://clifton23.cloudflareaccess.com';
const hash=value=>typeof value==='string'&&digest.test(value);
const isDate=value=>typeof value==='string'&&Number.isFinite(Date.parse(value))&&new Date(value).toISOString()===value;
export function requireCheck(ok,step) {
  if(!ok)throw new Error('Private workspace hold at '+step);
}
function stable(value) {
  if(Array.isArray(value))return value.map(stable);
  if(value!==null&&typeof value==='object')
    return Object.fromEntries(Object.keys(value).sort().map(k=>[k,stable(value[k])]));
  return value;
}
export const fingerprint=value=>sha(JSON.stringify(stable(value)));

export function destination(target){
  requireCheck(target==='preview'||target==='production','target');
  const live=target==='production';
  const project=live?'beedle-ai':'beedle-owner-pilot';
  return {target,project,branch:live?'main':'owner',root:project+'.pages.dev',
    host:(live?'':'owner.')+project+'.pages.dev',
    api:live?'beedle-workspace-production':'beedle-workspace-preview',
    legacy:live?'beedle-api':'beedle-api-preview',
    operator:live?'beedle-upload-operator':'beedle-upload-staging',
    history:live?'WORKSPACE_PRODUCTION_HISTORY_SECRET':'WORKSPACE_PILOT_HISTORY_SECRET'};
}

export function reviewFor(target,commit,review,proof,now=Date.now()){
  const dest=destination(target);
  requireCheck(revision.test(commit)&&review?.revision===commit&&review.target===target&&
    review.version===1&&id.test(review.appId)&&id.test(review.baselinePages)&&id.test(review.baselineWorker)&&
    ['roster','resources','access','audience','rollbackEvidence'].every(key=>hash(review[key]))&&
    Number.isSafeInteger(review.documents)&&review.documents===(target==='preview'?68:14031),'review');
  const age=now-Date.parse(review.checkedAt);
  requireCheck(isDate(review.checkedAt)&&age>=0&&age<86400000,'expired review');
  if(target==='production'){
    const elapsed=now-Date.parse(proof?.checkedAt);
    const evidence=['rollbackEvidence','browserEvidence','operatorEvidence','originEvidence','recoveryEvidence'];
    requireCheck(proof?.version===1&&proof.revision===commit&&proof.target==='preview'&&proof.documents===68&&
      id.test(review.previewAppId)&&review.previewAppId!==review.appId&&isDate(proof.checkedAt)&&elapsed>=age&&
      id.test(proof.pages)&&id.test(proof.worker)&&proof.pages!==review.baselinePages&&
      proof.worker!==review.baselineWorker&&elapsed>=0&&elapsed<86400000&&
      ['roster','resources','access','audience'].every(k=>hash(proof[k])&&proof[k]!==review[k])&&
      hash(proof.artifact)&&hash(proof.recovery)&&review.previewReceipt===fingerprint(proof)&&evidence.every(k=>hash(review[k]))&&
      new Set(evidence.map(k=>review[k])).size===evidence.length,
      'exact private preview and independent review');
  }
  return dest;
}

// The physical mapping includes ordered resource identities, both manifest
// strings and the bucket. Compare against the separately reviewed inventory.
export function resourceFingerprint(target){
  return fingerprint({databases:target.d1_databases.map(d=>[d.binding,d.database_id]),
    bucket:target.r2_buckets[0].bucket_name,manifest:target.vars.CORPUS_PARTITIONS_JSON,
    inventory:target.vars.CORPUS_COLLECTION_INVENTORY});
}
export function privateTarget(config,review){
  const dest=destination(review.target);
  const t=config.env[dest.target], v=t.vars;
  const other=config.env[dest.target==='preview'?'production':'preview'];
  const manifest=parseCorpusPartitionManifest(v.CORPUS_PARTITIONS_JSON);
  requireCheck(t.name===dest.legacy&&v.APP_ENV===dest.target&&v.DEPLOYMENT_READY==='true'&&
    manifest.readOnly&&manifest.publishedDocuments===review.documents&&manifest.documents===review.documents&&
    t.r2_buckets.length===1&&t.r2_buckets[0].binding==='SOURCE_BUCKET'&&t.d1_databases.length===32&&
    new Set(t.d1_databases.map(r=>r.database_id)).size===32&&t.d1_databases.every((r,i)=>id.test(r.database_id)&&
      r.binding===manifest.partitions[i].binding&&!other.d1_databases.some(o=>o.database_id===r.database_id))&&
    !other.r2_buckets.some(b=>b.bucket_name===t.r2_buckets[0].bucket_name)&&
    resourceFingerprint(t)===review.resources,'protected resources');
  requireCheck(t.services.length===1&&t.services[0].binding==='ASSISTANT_MODEL'&&
    t.services[0].service===dest.operator&&!t.services[0].entrypoint&&!t.services[0].environment,'model service');
  const pins={target:dest.target,roster:review.roster,revision:review.revision,audience:review.audience,
    corpus:sha(JSON.stringify([v.CORPUS_PARTITIONS_JSON,v.CORPUS_COLLECTION_INVENTORY]))};
  const vars={...v,RELEASE_REVISION:review.revision};
  return {pins,worker:{name:dest.api,main:'./member.mjs',workers_dev:false,preview_urls:false,
    compatibility_date:config.compatibility_date,compatibility_flags:config.compatibility_flags,
    vars,observability:{enabled:false},ratelimits:memberBudgets(t.ratelimits,dest.target),
    services:[{binding:'ASSISTANT_MODEL',service:dest.operator}],
    d1_databases:t.d1_databases.map(({binding,database_id,database_name})=>({binding,database_id,database_name})),
    r2_buckets:t.r2_buckets.map(({binding,bucket_name})=>({binding,bucket_name}))}};
}

// A Git-connected Pages project retains its source even when every branch
// is disabled. Pin its identity and both sets of switches independently.
export function linkedPagesFingerprint(project){
  return fingerprint({id:project.id,name:project.name,root:project.subdomain,
    production:project.production_branch,source:project.source});
}

function checkLinkedSource(dest,project){
  const git=project.source?.config;
  requireCheck(dest.target==='production'&&dest.project==='beedle-ai'&&id.test(project.id)&&
    project.source?.type==='github'&&git?.owner==='cliftonbnoble'&&git.owner_id==='12377813'&&
    git.repo_name==='beedle-ai'&&git.repo_id==='1199803353'&&git.production_branch==='main'&&
    git.deployments_enabled===false&&git.production_deployments_enabled===false&&
    git.preview_deployment_setting==='none','private Pages Git controls');
  // Branch previews cannot inherit private settings, even if an administrator
  // later starts a build. Fail closed on any new preview binding category.
  const {preview,production}=project.deployment_configs??{};
  const options=new Set(['fail_open','always_use_latest_compatibility_date','compatibility_date',
    'compatibility_flags','build_image_major_version','usage_model','placement','wrangler_config_hash']);
  const emptyOrSetting=([key,value])=>options.has(key)||
    (value!==null&&typeof value==='object'&&!Object.keys(value).length);
  // Git-linked Pages can return env_vars: null for an unconfigured preview.
  // Keep other null bindings invalid and require the production secrets below.
  const emptyPreview=([key,value])=>key==='env_vars'
    ?value===null||(typeof value==='object'&&!Array.isArray(value)&&!Object.keys(value).length)
    :emptyOrSetting([key,value]);
  requireCheck(preview?.fail_open===false&&Object.entries(preview).every(emptyPreview),'private Pages preview isolation');
  requireCheck(production&&Object.entries(production).every(entry=>
    ['services','env_vars'].includes(entry[0])||emptyOrSetting(entry)),'private Pages production isolation');
  const active=project.canonical_deployment;
  requireCheck(active?.project_name===dest.project&&active.is_skipped===false&&
    active.latest_stage?.name==='deploy'&&active.deployment_trigger?.type==='ad_hoc'&&
    active.deployment_trigger.metadata?.commit_dirty===false&&
    revision.test(active.deployment_trigger.metadata.commit_hash),'private Pages manual deployment');
}

export function checkProject(dest,project){
  const live=dest.target==='production', cfg=project.deployment_configs?.[dest.target];
  if(project.source!=null)checkLinkedSource(dest,project);
  requireCheck(project.name===dest.project&&project.subdomain===dest.root&&
    project.production_branch===(live?'main':'reserved-no-deploy')&&
    (live||!project.canonical_deployment)&&project.domains?.length===1&&project.domains[0]===dest.root&&
    cfg?.fail_open===false&&Object.keys(cfg.services??{}).length===1&&
    cfg.services.WORKSPACE_API?.service===dest.api&&!cfg.services.WORKSPACE_API?.entrypoint&&
    [undefined,'','production'].includes(cfg.services.WORKSPACE_API.environment)&&
    Object.keys(cfg.env_vars??{}).length===2&&['WORKSPACE_CONFIG',dest.history].every(k=>cfg.env_vars[k]?.type==='secret_text')&&
    ['d1_databases','r2_buckets','kv_namespaces','durable_object_namespaces'].every(k=>!Object.keys(cfg[k]??{}).length),'private Pages bindings');
  const active=live?project.canonical_deployment:project.latest_deployment;
  requireCheck(id.test(active?.id)&&active.environment===dest.target&&active.latest_stage?.status==='success'&&
    active.deployment_trigger?.metadata?.branch===dest.branch &&
    (live||active.aliases?.includes('https://'+dest.host)), 'active Pages branch');
  return active;
}
export function checkWorker(dest,settings,subdomain,schedules,domains,active){
  const ids=active?.versions;
  requireCheck(subdomain?.enabled===false&&subdomain.previews_enabled===false&&
    schedules?.schedules?.length===0&&!domains.some(x=>x.service===dest.api)&&
    ids?.length===1&&ids[0].percentage===100&&id.test(ids[0].version_id)&&
    settings.bindings.filter(b=>b.type==='secret_text').length===1&&
    settings.bindings.some(b=>b.name==='WORKSPACE_CONFIG'&&b.type==='secret_text'),'private API isolation');
  return ids[0].version_id;
}

export function accessFingerprint(app,policies){
  return fingerprint({audience:app.aud,hosts:[...app.self_hosted_domains].sort(),providers:app.allowed_idps,
    session:app.session_duration,policies:policies.map(({decision,include,exclude,require:required,session_duration})=>
      fingerprint({decision,include,exclude,required,session_duration})).sort()});
}
export function checkAccess(dest,review,app,policies,provider){
  const hosts=[dest.root,'*.'+dest.root].sort();
  const names=policies.flatMap(p=>p.include.map(x=>x.email?.email?.toLowerCase()));
  requireCheck(app.id===review.appId&&app.type==='self_hosted'&&hash(app.aud)&&sha(app.aud)===review.audience&&
    app.auto_redirect_to_identity===true&&app.allow_authenticate_via_warp!==true&&app.options_preflight_bypass!==true&&
    app.allowed_idps?.length===1&&id.test(provider.id)&&provider.id===app.allowed_idps[0]&&provider.type==='google'&&
    app.session_duration==='30m'&&app.http_only_cookie_attribute===true&&
    fingerprint([...(app.self_hosted_domains??[])].sort())===fingerprint(hosts)&&
    // A public path override skips Access even when both hostname rules and
    // every policy match. The older self_hosted_domains field cannot show it.
    Array.isArray(app.destinations)&&app.destinations.length===hosts.length&&
    app.destinations.every(x=>x?.type==='public'&&typeof x.uri==='string'&&
      (x.overrides===undefined||(Array.isArray(x.overrides)&&x.overrides.length===0)))&&
    fingerprint(app.destinations.map(x=>x.uri).sort())===fingerprint(hosts)&&
    names.length>=2&&names.length<=(dest.target==='preview'?2:50)&&new Set(names).size===names.length&&
    policies.every(p=>p.decision==='allow'&&p.include.length>0&&(!p.session_duration||p.session_duration==='30m')&&
      p.include.every(x=>Object.keys(x).length===1&&/^[^@*\s]+@[^@*\s]+$/.test(x.email?.email))&&
      p.require.some(r=>Object.keys(r).length===1&&r.login_method?.id===provider.id))&&
    accessFingerprint(app,policies)===review.access,'reviewed Access application');
}

// The hosted upload gateway checks the application audience and one email
// independently of the member UI. Refuse to put either pilot reader on both sides.
export function checkPilotUploadSeparation(app,policies,settings){
  const names=policies.flatMap(p=>p.include.map(x=>x.email?.email?.toLowerCase()));
  const binding=name=>{
    const values=settings.bindings.filter(x=>x.name===name);
    requireCheck(values.length===1&&values[0].type==='plain_text'&&typeof values[0].text==='string','staging operator binding');
    return values[0].text;
  };
  const email=binding('UPLOAD_OPERATOR_EMAIL').toLowerCase();
  const audience=binding('UPLOAD_ACCESS_AUD');
  requireCheck(binding('APP_ENV')==='preview'&&
    binding('UPLOAD_ORIGIN')==='https://'+destination('preview').operator+'.clifton23.workers.dev'&&
    hash(audience)&&audience!==app.aud&&names.length===2&&new Set(names).size===2&&
    [email,...names].every(x=>typeof x==='string'&&/^[^@*\s]+@[^@*\s]+$/.test(x))&&
    !names.includes(email),'staging operator separation');
  return fingerprint({email,audience});
}

// /settings can reflect an inactive upload while the old version still serves requests.
export async function verifyStagingOperator(get,app,policies){
  const path='/workers/scripts/'+destination('preview').operator;
  const serving=async()=>{
    const versions=(await get(path+'/deployments'))?.deployments?.[0]?.versions;
    requireCheck(versions?.length===1&&versions[0].percentage===100&&id.test(versions[0].version_id),
      'staging operator deployment');
    return versions[0].version_id;
  };
  const version=await serving();
  const active=await get(path+'/versions/'+version);
  requireCheck(active?.id===version&&Array.isArray(active.resources?.bindings),'staging operator version');
  const identity=checkPilotUploadSeparation(app,policies,active.resources);
  requireCheck(identity===checkPilotUploadSeparation(app,policies,await get(path+'/settings'))&&
    await serving()===version,'staging operator changed');
}

// Reject a generic redirect, a login page returned with 200, or a cached challenge.
export async function requireLogin(host,path,send=fetch){
  const response=await send('https://'+host+path,{credentials:'omit',redirect:'manual',cache:'no-store',
    headers:{'User-Agent':'Beedle-Staging-Check/1.0','Cache-Control':'no-cache'},signal:AbortSignal.timeout(12000)});
  await response.body?.cancel();
  const location=new URL(response.headers.get('location')||'about:blank');
  requireCheck(!response.redirected&&[302,303,307].includes(response.status)&&!location.username&&!location.password&&
    location.origin===team&&location.pathname==='/cdn-cgi/access/login/'+host&&
    /(?:^|,)\s*no-store\s*(?:,|$)/i.test(response.headers.get('cache-control')??'')&&
    !/\bpublic\b/i.test(response.headers.get('cache-control')??''),'signed-out challenge');
}

export async function rollout({review,inspect,verifyData,retain,recheck,uploadWorker,uploadPages,observePages,anonymous}){
  const before=await inspect();
  requireCheck(before.pages===review.baselinePages&&before.worker===review.baselineWorker,'baseline');
  await verifyData();
  await anonymous(before);
  const fresh=await inspect();
  requireCheck(fresh.pages===before.pages&&fresh.worker===before.worker,'changed during checks');
  requireCheck(typeof retain==='function'&&typeof recheck==='function','missing recovery gate');
  const archive=await retain();
  requireCheck(hash(archive?.digest)&&typeof archive.verify==='function','recovery confirmation');
  // The external custodian may take minutes. Re-inspect the live baseline
  // and challenges after that wait, before issuing the first app change.
  await recheck();
  await anonymous(fresh);
  const current=await inspect();
  requireCheck(current.pages===before.pages&&current.worker===before.worker,'changed during recovery');
  await archive.verify();
  const version=await uploadWorker();
  requireCheck(id.test(version)&&version!==before.worker,'API upload acknowledgement');
  await recheck();
  const bound=await inspect();
  requireCheck(bound.worker===version&&bound.pages===before.pages&&bound.exact,'API readback');
  await archive.verify();
  const url=await uploadPages();
  const after=await inspect();
  requireCheck(after.worker===version&&after.exact&&after.pages!==before.pages,'Pages readback');
  await observePages(after,url);
  await anonymous(after);
  return {version:1,target:review.target,revision:review.revision,pages:after.pages,worker:version,recovery:archive.digest,
    documents:review.documents,roster:review.roster,resources:review.resources,access:review.access,
    audience:review.audience,checkedAt:new Date().toISOString()};
}
