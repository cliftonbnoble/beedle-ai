import test from 'node:test';
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {mkdtempSync,readFileSync,readdirSync,rmSync} from 'node:fs';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {pathToFileURL} from 'node:url';
import {protectedBindingsFixture,recoveryFixture} from './helpers/protected-release-bindings-fixture.mjs';
import {bindProtectedReleaseTargets} from '../scripts/lib/protected-release-bindings.mjs';
import {assemble} from '../scripts/build-private-workspace.mjs';
import {assertPublicRelease} from '../scripts/guard-public-workspace.mjs';
import {approvedFor,checkApproval} from '../scripts/check-private-approval.mjs';
import {accessFingerprint,checkAccess,checkPilotUploadSeparation,checkProject,checkWorker,destination,fingerprint,privateTarget,
  requireLogin,resourceFingerprint,reviewFor,rollout,sha,verifyStagingOperator} from '../scripts/lib/private-workspace-release.mjs';
import {checkPagesAck,checkProductionFallback,cloudReader,compareBindings,confirmPilot,controls,deploymentHosts,writeClosedPackage} from '../scripts/deploy-private-workspace.mjs';

const read=p=>readFileSync(new URL(p,import.meta.url),'utf8');
const template=JSON.parse(read('../wrangler.json'));
const bound=()=>bindProtectedReleaseTargets(template,protectedBindingsFixture(template));
const revision='a'.repeat(40),now=Date.parse('2026-12-19T06:00:00Z');
const date=offset=>new Date(now+offset).toISOString();
const pilot=destination('preview'),live=destination('production');
const receipt={version:1,revision,target:'preview',checkedAt:date(-60000),documents:68,pages:randomUUID(),
  worker:randomUUID(),roster:sha('A'),access:sha('B'),audience:sha('C'),resources:sha('D'),artifact:sha('E'),recovery:sha('F')};
const review={version:1,revision,target:'production',checkedAt:date(-30000),documents:14031,appId:randomUUID(),
  baselineWorker:randomUUID(),baselinePages:randomUUID(),roster:sha('a'),access:sha('b'),audience:sha('c'),resources:sha('d'),
  previewAppId:randomUUID(),previewReceipt:fingerprint(receipt),rollbackEvidence:sha('e'),browserEvidence:sha('f'),
  operatorEvidence:sha('g'),originEvidence:sha('h'),recoveryEvidence:sha('i')};
const mutation=(value,edit)=>{const x=structuredClone(value);edit(x);return x;};

test('deployment requires an explicit target and a current review for that exact corpus and commit',()=>{
  for(const value of [undefined,'main','Preview','',true])assert.throws(()=>destination(value));
  assert.equal(pilot.host,'owner.beedle-owner-pilot.pages.dev');
  assert.equal(live.host,'beedle-ai.pages.dev');
  const p={...review,target:'preview',documents:68};
  assert.deepEqual(reviewFor('preview',revision,p,undefined,now),pilot);
  for(const change of [{appId:undefined},{version:2},{documents:14031},{revision:'e'.repeat(40)},{checkedAt:date(1)},
    {checkedAt:date(-86400000)},{rollbackEvidence:''},{roster:'bad'},{baselineWorker:undefined},{target:'production'}])
    assert.throws(()=>reviewFor('preview',revision,{...p,...change},undefined,now));
});
test('production requires a fresh matching preview, separate identities, resources and reviewed evidence',()=>{
  const admit=(r,p)=>reviewFor('production',revision,r,p,now);
  assert.deepEqual(admit(review,receipt),live);
  assert.throws(()=>admit(review));
  for(const key of ['previewReceipt','browserEvidence','operatorEvidence','originEvidence','recoveryEvidence','rollbackEvidence','previewAppId'])
    assert.throws(()=>admit({...review,[key]:undefined},receipt));
  for(const change of [{previewAppId:review.appId},{browserEvidence:review.operatorEvidence},{checkedAt:date(-61000)},
    {previewReceipt:sha('old')},{baselinePages:receipt.pages}])assert.throws(()=>admit({...review,...change},receipt));
  for(const change of [{version:0},{documents:32},{target:'production'},{checkedAt:date(-86400000)},{checkedAt:date(50)},
    {artifact:''},{recovery:undefined},{access:undefined},{worker:'missing'},{revision:'1'.repeat(40)},...['roster','resources','audience','access'].map(k=>({[k]:review[k]}))]){
    const p={...receipt,...change};
    assert.throws(()=>admit({...review,previewReceipt:fingerprint(p)},p));
  }
});
function projection(config,target){
  return privateTarget(config,{...review,target,documents:32,resources:resourceFingerprint(config.env[target])});
}
for(const dest of [pilot,live])test('only reviewed member capabilities reach the '+dest.target+' Worker',async()=>{
  const config=bound(), {worker,pins}=projection(config,dest.target);
  assert.equal(worker.name,dest.api);
  assert.equal(worker.workers_dev,false);assert.equal(worker.preview_urls,false);
  assert.deepEqual(worker.services,[{binding:'ASSISTANT_MODEL',service:dest.operator}]);
  assert.deepEqual(worker.ratelimits.map(r=>r.simple.limit).sort((a,b)=>a-b),[6,60,180]);
  assert.equal(worker.d1_databases.length,32);assert.equal(worker.r2_buckets.length,1);
  assert.equal(worker.vars.RELEASE_REVISION,revision);
  for(const k of ['queues','routes','triggers','ai','vectorize','durable_objects'])assert.ok(!(k in worker));
  for(const k of ['WORKSPACE_CONFIG',dest.history,'INGESTION_ENABLED'])assert.ok(!(k in worker.vars));
  for(const change of [{target:'local'},{audience:''},{roster:''},{bogus:true},{corpus:'x'},{revision:''}])
    await assert.rejects(assemble('ignored','ignored',{...pins,...change}),/Invalid private release pins/);
  const t=config.env[dest.target],other=config.env[dest===pilot?'production':'preview'];
  const r={...review,target:dest.target,documents:32,resources:resourceFingerprint(t)};
  for(const edit of [v=>v.d1_databases.reverse(),v=>v.services[0].entrypoint='Admin',v=>v.services[0].service='wrong',
    v=>v.ratelimits=[],v=>v.vars.DEPLOYMENT_READY='false',v=>v.r2_buckets[0].bucket_name='other']){
    assert.throws(()=>privateTarget({...config,env:{...config.env,[dest.target]:mutation(t,edit)}},r));
  }
  other.d1_databases[1].database_id=t.d1_databases[1].database_id;
  assert.throws(()=>projection(config,dest.target));
  const clone=bound();clone.env.preview.r2_buckets[0].bucket_name=clone.env.production.r2_buckets[0].bucket_name;
  assert.throws(()=>projection(clone,dest.target));
});
function project(dest){
  const {root,branch,host,api,target,history}=dest;
  const active={id:randomUUID(),url:'https://abc01234.'+root,project_name:dest.project,aliases:['https://'+host],
    environment:target,latest_stage:{name:'deploy',status:'success'},deployment_trigger:{metadata:{branch,commit_hash:revision,commit_dirty:false}}};
  return {name:dest.project,subdomain:root,production_branch:dest===live?'main':'reserved-no-deploy',domains:[root],
    [dest===live?'canonical_deployment':'latest_deployment']:active,deployment_configs:{[target]:{fail_open:false,
      services:{WORKSPACE_API:{service:api,environment:''}},
      env_vars:{WORKSPACE_CONFIG:{type:'secret_text'},[history]:{type:'secret_text'}}}}};
}
test('public job refuses a provisioned private workspace, even if the binding group is incomplete',()=>{
  const prior={name:'beedle-ai',production_branch:'main',deployment_configs:{production:{env_vars:{},fail_open:true}}};
  assertPublicRelease(prior);
  assert.throws(()=>assertPublicRelease(project(live)));
  for(const extra of [{services:{WORKSPACE_API:{}}},{services:{unexpected:{}}},{fail_open:false},{env_vars:undefined},
    {env_vars:{WORKSPACE_CONFIG:{type:'secret_text'}}}])
    assert.throws(()=>assertPublicRelease(mutation(prior,p=>Object.assign(p.deployment_configs.production,extra))));
});
for(const dest of [pilot,live])test('exact Pages branch, binding scope, acknowledged revision and upload URL for '+dest.target,()=>{
  const p=project(dest),active=checkProject(dest,p);
  checkPagesAck(dest,active,active.url,revision);
  for(const edit of [a=>a.deployment_trigger.metadata.commit_dirty='true',a=>a.project_name='wrong',
    a=>a.deployment_trigger.metadata.commit_hash='old',a=>a.latest_stage.name='build'])
    assert.throws(()=>checkPagesAck(dest,mutation(active,edit),active.url,revision));
  assert.throws(()=>checkPagesAck(dest,active,'deployment pending',revision));
  for(const edit of [cfg=>cfg.fail_open=true,cfg=>cfg.services.WORKSPACE_API.environment='test',
    cfg=>cfg.services.WORKSPACE_API.entrypoint='rpc',cfg=>cfg.env_vars.EXTRA={},cfg=>cfg.r2_buckets={EXTRA:{}},
    cfg=>cfg.env_vars.WORKSPACE_CONFIG.type='plain_text',cfg=>delete cfg.env_vars[dest.history]])
    assert.throws(()=>checkProject(dest,mutation(p,x=>edit(x.deployment_configs[dest.target]))));
  for(const edit of [x=>x.domains.push('example.net'),x=>x.production_branch='bad',x=>x.source={}])
    assert.throws(()=>checkProject(dest,mutation(p,edit)));
});
function settings(w){
  return {bindings:[{name:'WORKSPACE_CONFIG',type:'secret_text'},...Object.entries(w.vars).map(([name,text])=>({name,text,type:'plain_text'})),
    ...w.d1_databases.map(d=>({name:d.binding,type:'d1',id:d.database_id,database_id:d.database_id})),
    {name:'SOURCE_BUCKET',type:'r2_bucket',bucket_name:w.r2_buckets[0].bucket_name},
    {name:'ASSISTANT_MODEL',type:'service',service:w.services[0].service,environment:'production'},
    ...w.ratelimits.map(r=>({...r,type:'ratelimit'}))]};
}
test('private Worker has one active version, no public host or schedules and the exact physical bindings',()=>{
  const {worker}=projection(bound(),'production'),s=settings(worker);
  const args=[live,s,{enabled:false,previews_enabled:false},{schedules:[]},[],{versions:[{version_id:receipt.worker,percentage:100}]}];
  assert.equal(checkWorker(...args),receipt.worker);assert.equal(compareBindings(s,worker),true);
  for(const edit of [v=>v[1].bindings.push({type:'secret_text'}),v=>v[2].enabled=true,v=>v[2].previews_enabled=true,
    v=>v[3].schedules.push({}),v=>v[4].push({service:live.api}),v=>v[5].versions[0].percentage=99])
    assert.throws(()=>checkWorker(...mutation(args,edit)));
  for(const edit of [b=>b.push(b[0]),b=>b.find(x=>x.type==='d1').database_id=randomUUID(),
    b=>b.find(x=>x.type==='service').entrypoint='Admin',b=>b.find(x=>x.type==='ratelimit').simple.limit++,
    b=>b.find(x=>x.type==='plain_text').text='other',b=>b.find(x=>x.type==='r2_bucket').bucket_name+='-different'])
    assert.equal(compareBindings(mutation(s,v=>edit(v.bindings)),worker),false);
});
function access(dest=pilot){
  const provider={type:'google',id:randomUUID()};
  const app={type:'self_hosted',id:randomUUID(),aud:sha('aud'),auto_redirect_to_identity:true,allowed_idps:[provider.id],
    http_only_cookie_attribute:true,session_duration:'30m',self_hosted_domains:[dest.root,'*.'+dest.root]};
  app.destinations=app.self_hosted_domains.map(uri=>({type:'public',uri}));
  const policies=['one','two'].map(x=>({decision:'allow',include:[{email:{email:x+'@example.org'}}],exclude:[],require:[{login_method:{id:provider.id}}]}));
  return {provider,app,policies,r:{appId:app.id,access:accessFingerprint(app,policies),audience:sha(app.aud)}};
}
test('both reader rules allow Google only, require exact hosts and forbid broad or bypass selectors',()=>{
  const {r,app,policies,provider}=access();
  checkAccess(pilot,r,app,policies.toReversed(),provider);
  for(const edit of [a=>a.session_duration='24h',a=>a.options_preflight_bypass=true,a=>a.allowed_idps.push(randomUUID()),
    a=>a.http_only_cookie_attribute=false,a=>a.self_hosted_domains.pop(),a=>a.allow_authenticate_via_warp=true,
    a=>a.destinations=[{type:'public',uri:'other.invalid'}],a=>a.aud=sha('other')]){
    const changed=mutation(app,edit);
    assert.throws(()=>checkAccess(pilot,{...r,access:accessFingerprint(changed,policies)},changed,policies,provider));
  }
  for(const edit of [p=>p[0].decision='bypass',p=>p[0].require=[],p=>p[0].session_duration='24h',
    p=>p[0].include=[{everyone:{}}],p=>p[0].include=p[1].include,p=>p[0].include.push({email:{email:'third@example.org'}})]){
    const changed=mutation(policies,edit);
    assert.throws(()=>checkAccess(pilot,{...r,access:accessFingerprint(app,changed)},app,changed,provider));
  }
  assert.throws(()=>checkAccess(pilot,r,app,policies,{...provider,type:'onetimepin'}));
  assert.throws(()=>checkAccess(pilot,{...r,access:sha('stale')},app,policies,provider));
});
test('a dedicated Google policy for both pilot readers requires a fresh review and cannot admit a third reader',()=>{
  const {r,app,policies,provider}=access();
  const dedicated=[{...policies[0],session_duration:'30m',include:policies.flatMap(p=>p.include)}];
  const reviewed={...r,access:accessFingerprint(app,dedicated)};
  assert.throws(()=>checkAccess(pilot,r,app,dedicated,provider),/reviewed Access application/);
  checkAccess(pilot,reviewed,app,dedicated,provider);
  const changed=mutation(dedicated,p=>p[0].include[1].email.email='other@example.org');
  assert.throws(()=>checkAccess(pilot,reviewed,app,changed,provider),/reviewed Access application/);
  for(const edit of [p=>p[0].include.push({email:{email:'disposable@example.org'}}),
    p=>p[0].require=[],p=>p[0].decision='block',p=>p[0].include.pop(),p=>p.push(policies[0])]){
    const drift=mutation(dedicated,edit);
    assert.throws(()=>checkAccess(pilot,{...r,access:accessFingerprint(app,drift)},app,drift,provider),
      /reviewed Access application/);
  }
});
for(const dest of [pilot,live])test('a '+dest.target+' review cannot authorize missing destinations or public path exceptions',()=>{
  const {r,app,policies,provider}=access(dest);
  const check=x=>checkAccess(dest,{...r,access:accessFingerprint(x,policies)},x,policies,provider);
  check(mutation(app,a=>{a.destinations.reverse();a.destinations[0].overrides=[];}));
  for(const value of [undefined, null, false, [], app.destinations.slice(0,1), [...app.destinations,app.destinations[0]]])
    assert.throws(()=>check({...app,destinations:value}),/reviewed Access application/);
  for(const i of [0,1])for(const overrides of [null,{},'none',[{behavior:'public',path_pattern:'/gateway/v1/*'}]]){
    const changed=mutation(app,a=>a.destinations[i].overrides=overrides);
    assert.throws(()=>check(changed),/reviewed Access application/);
  }
});
test('anonymous checks require a non-cacheable login at the correct Access team and exact hostname',async()=>{
  const good='https://clifton23.cloudflareaccess.com/cdn-cgi/access/login/'+pilot.host;
  const run=(location=good,code=302,cache='private, no-store')=>requireLogin(pilot.host,'/uploads',async(url,init)=>{
    assert.equal(init.credentials,'omit');assert.equal(init.redirect,'manual');
    return new Response(null,{status:code,headers:{location,'cache-control':cache}});
  });
  await run();
  for(const args of [[good,200],[good,302,'public'],[good,302,'no-store, public'],[good+'x'],[good.replace('clifton23','other')],[good,401]])
    await assert.rejects(run(...args));
});
test('management reads stop on incomplete or failed responses without following redirects',async()=>{
  for(const body of [{success:false},{success:true,result:{} ,errors:[{}]},{success:true,result:[],result_info:{total_pages:2}}]){
    const get=cloudReader('a'.repeat(32),'synthetic',async(url,init)=>{
      assert.equal(init.redirect,'error');return Response.json(body);
    });
    await assert.rejects(get('/pages/projects'));
  }
});
test('only a verified newest deployment can be taken from a paginated history',async()=>{
  const path='/workers/scripts/beedle-upload-staging/deployments';
  const rows=[{created_on:date(-1000)},{created_on:date(-2000)}];
  const body={success:true,result:{deployments:rows},result_info:{page:1,per_page:2,total_pages:4}};
  const reader=data=>cloudReader('a'.repeat(32),'synthetic',async()=>Response.json(data));
  assert.deepEqual((await reader(body)(path)).deployments,[rows[0]]);
  for(const edit of [b=>b.result_info.page++,b=>b.result.deployments.pop(),b=>b.result.deployments.reverse(),
    b=>b.result.deployments[1].created_on=rows[0].created_on,b=>b.result.deployments[0].created_on='invalid'])
    await assert.rejects(reader(mutation(body,edit))(path));
  for(const other of ['/workers/domains','/access/apps',path+'?page=2'])
    await assert.rejects(reader(body)(other));
});
test('the private production fallback must retain the reviewed corpus, version, identity and exact bindings',async()=>{
  const config=bindProtectedReleaseTargets(template,recoveryFixture(template)),site=project(live);
  const active=site.canonical_deployment;
  const resources=resourceFingerprint(config.env.production);
  const {app,policies,provider}=access(live);
  active.deployment_trigger.metadata.commit_hash='b'.repeat(40);
  const {worker}=privateTarget(config,{...review,resources});
  const previous=structuredClone(worker);
  previous.vars.RELEASE_REVISION=active.deployment_trigger.metadata.commit_hash;
  const baseline=settings(previous),serving={id:review.baselineWorker,resources:baseline};
  const rollback={target:'production',revision:previous.vars.RELEASE_REVISION,pages:active.id,
    worker:serving.id,documents:review.documents,resources,roster:review.roster,
    audience:sha(app.aud),archive:sha('private archive'),rehearsal:sha('rehearsal')};
  const r={...review,resources,baselinePages:active.id,rollback,rollbackEvidence:fingerprint(rollback),
    appId:app.id,access:accessFingerprint(app,policies),audience:sha(app.aud)};
  checkProductionFallback(r,active,serving,baseline,worker);
  const script='/workers/scripts/'+live.api,appPath='/access/apps/'+app.id;
  const current={id:randomUUID(),versions:[{version_id:serving.id,percentage:100}]};
  const data=new Map([[appPath,app],[appPath+'/policies',policies],['/access/identity_providers/'+provider.id,provider],
    ['/pages/projects/'+live.project,site],[script+'/settings',baseline],[script+'/schedules',{schedules:[]}],
    [script+'/subdomain',{enabled:false,previews_enabled:false}],['/workers/domains',[]],
    [script+'/deployments',{deployments:[current]}],[script+'/versions/'+serving.id,serving]]);
  const inspect=controls(path=>data.get(path),live,r,worker).inspect;
  assert.equal((await inspect()).worker,serving.id);
  let writes=0;
  const issue=()=>{writes++;};
  await assert.rejects(rollout({review:r,inspect,verifyData:()=>{
    data.set(script+'/versions/'+serving.id,mutation(serving,x=>x.resources.bindings.find(b=>b.type==='d1').id=randomUUID()));
  },anonymous:()=>{},uploadWorker:issue,uploadPages:issue}),/rollback corpus bindings/);
  assert.equal(writes,0);
  data.set(script+'/versions/'+serving.id,serving);
  let reads=0;
  await assert.rejects(controls(path=>{
    if(path===script+'/deployments'&&++reads===2)return {deployments:[{...current,id:randomUUID()}]};
    return data.get(path);
  },live,r,worker).inspect(),/serving member version/);
  for(const edit of [v=>v.documents=12563,v=>v.pages=randomUUID(),v=>v.worker=randomUUID(),
    v=>v.roster=sha('revoked roster'),v=>v.target='preview',v=>v.audience=sha('other app'),
    v=>v.resources=sha('wrong corpus'),v=>v.archive=v.rehearsal,v=>v.revision=revision]){
    const changed=mutation(rollback,edit);
    assert.throws(()=>checkProductionFallback({...r,rollback:changed,rollbackEvidence:fingerprint(changed)},active,serving,baseline,worker));
  }
  assert.throws(()=>checkProductionFallback({...r,rollbackEvidence:sha('stale')},active,serving,baseline,worker));
  for(const edit of [s=>s.find(b=>b.type==='d1').id=randomUUID(),
    s=>s.find(b=>b.name==='CORPUS_PARTITIONS_JSON').text='former manifest',
    s=>s.find(b=>b.type==='r2_bucket').bucket_name='other',
    s=>s.find(b=>b.name==='RELEASE_REVISION').text=revision,
    s=>s.push({type:'secret_text',name:'EXTRA'})]){
    const drift=mutation(baseline,b=>edit(b.bindings));
    assert.throws(()=>checkProductionFallback(r,active,{...serving,resources:drift},baseline,worker));
    assert.throws(()=>checkProductionFallback(r,active,serving,drift,worker));
  }
});
test('coverage includes earlier Pages hashes and branch aliases, with bounded pagination and no off-site requests',async()=>{
  const active=project(pilot).latest_deployment;
  const old=Array.from({length:25},(_,i)=>({id:randomUUID(),environment:'preview',url:'https://hash-'+i+'.'+pilot.root}));
  old[0].aliases=['https://old.'+pilot.root];
  const get=p=>p.includes('page=1&')?old:[active];
  const hosts=await deploymentHosts(get,pilot,active);
  assert.ok(hosts.has('old.'+pilot.root));assert.equal(hosts.size,29);
  for(const rows of [old,[],[active,active],[{...active,environment:'production'}],
    [{...active,aliases:['https://unrelated.invalid']}],[{...active,url:'https://another.'+pilot.root}]])
    await assert.rejects(deploymentHosts(()=>rows,pilot,active));
});
function stagingOperator(email='operator@example.org',audience=sha('operator')){
  return {bindings:Object.entries({UPLOAD_OPERATOR_EMAIL:email,UPLOAD_ACCESS_AUD:audience,APP_ENV:'preview',
    UPLOAD_ORIGIN:'https://'+pilot.operator+'.clifton23.workers.dev'}).map(([name,text])=>({name,text,type:'plain_text'}))};
}
test('the staging upload gateway cannot authorize a pilot researcher or inherit the member audience',()=>{
  const {app,policies}=access();
  checkPilotUploadSeparation(app,policies,stagingOperator());
  for(const bad of [stagingOperator('one@example.org'),stagingOperator('TWO@EXAMPLE.ORG'),stagingOperator('*@example.org'),
    stagingOperator(undefined,app.aud),stagingOperator(''),{bindings:[]},
    mutation(stagingOperator(),s=>s.bindings.push(s.bindings[0])),
    mutation(stagingOperator(),s=>s.bindings[2].text='production'),
    mutation(stagingOperator(),s=>s.bindings[3].text='https://wrong.invalid')])
    assert.throws(()=>checkPilotUploadSeparation(app,policies,bad),/staging operator/);
});
function operatorData(version=randomUUID(),resources=stagingOperator()){
  const path='/workers/scripts/'+pilot.operator;
  return new Map([[path+'/deployments',{deployments:[{versions:[{version_id:version,percentage:100}]}]}],
    [path+'/versions/'+version,{id:version,resources}],[path+'/settings',stagingOperator()]]);
}
test('an inactive upload cannot hide the serving operator, a traffic split or deployment drift',async()=>{
  const {app,policies}=access(),version=randomUUID(),path='/workers/scripts/'+pilot.operator;
  for(const resources of [stagingOperator('two@example.org'),stagingOperator('other@example.org'),
    stagingOperator(undefined,sha('unrelated'))]){
    const rows=operatorData(version,resources);
    await assert.rejects(verifyStagingOperator(p=>rows.get(p),app,policies),/staging operator/);
  }
  const rows=operatorData(version);
  rows.get(path+'/deployments').deployments[0].versions.push({version_id:randomUUID(),percentage:1});
  await assert.rejects(verifyStagingOperator(p=>rows.get(p),app,policies),/staging operator deployment/);
  const first=operatorData(version),second=operatorData();
  let reads=0;
  await assert.rejects(verifyStagingOperator(p=>p.endsWith('/deployments')&&reads++ ? second.get(p) : first.get(p),
    app,policies),/staging operator changed/);
  first.get(path+'/versions/'+version).id=randomUUID();
  await assert.rejects(verifyStagingOperator(p=>first.get(p),app,policies),/staging operator version/);
});
test('production rechecks the hosted pilot version, bindings, Access policy and anonymous boundaries',async()=>{
  const {app,policies,r,provider}=access(), {worker}=projection(bound(),'preview');
  const page=project(pilot);page.latest_deployment.id=receipt.pages;
  const script='/workers/scripts/'+pilot.api,appPath='/access/apps/'+app.id;
  const data=new Map([[appPath,app],[appPath+'/policies',policies],['/access/identity_providers/'+provider.id,provider],
    ['/pages/projects/'+pilot.project,page],[script+'/settings',settings(worker)],[script+'/schedules',{schedules:[]}],
    [script+'/subdomain',{enabled:false,previews_enabled:false}],['/workers/domains',[]],
    [script+'/deployments',{deployments:[{id:randomUUID(),versions:[{version_id:receipt.worker,percentage:100}]}]}],
    [script+'/versions/'+receipt.worker,{id:receipt.worker,resources:settings(worker)}]]);
  const routes=[];
  const operatorPath='/workers/scripts/'+pilot.operator+'/settings';
  for(const [path,row] of operatorData())data.set(path,row);
  const c=controls(path=>data.get(path),pilot,r,worker,(host,path)=>routes.push(host+path));
  await confirmPilot(c,receipt);
  const serving=data.get(script+'/versions/'+receipt.worker);
  serving.resources.bindings.find(x=>x.type==='d1').id=randomUUID();
  await assert.rejects(confirmPilot(c,receipt),/preview still current/);
  serving.resources=settings(worker);
  assert.ok(routes.includes(pilot.host+'/gateway/v1/session'));
  assert.ok(routes.includes(pilot.host+'/gateway/v1/history-key'));
  const expected=['/health','/admin/release-readiness','/search','/source/synthetic','/api/assistant/chat',
    '/ingest/upload','/ingest/decision-upload'];
  const older=pilot.legacy+'.clifton23.workers.dev';
  assert.deepEqual(routes.filter(route=>route.startsWith(older+'/')).sort(),expected.map(path=>older+path).sort());
  assert.ok(routes.includes(pilot.operator+'.clifton23.workers.dev/ingest/upload'));
  const partial=controls(path=>data.get(path),pilot,r,worker,(host,path)=>{
    if(host===older&&path==='/ingest/decision-upload')throw Error('missing challenge');
  });
  await assert.rejects(confirmPilot(partial,receipt),/missing challenge/);
  for(const edit of [x=>x.pages=randomUUID(),x=>x.worker=randomUUID(),x=>x.revision=sha('wrong')])
    await assert.rejects(confirmPilot(c,mutation(receipt,edit)));
  data.set(operatorPath,stagingOperator('two@example.org'));await assert.rejects(confirmPilot(c,receipt),/staging operator separation/);
  data.set(operatorPath,stagingOperator());
  provider.type='other';await assert.rejects(confirmPilot(c,receipt));
});
test('interrupted or ambiguous operations never repeat a write or advance to Pages on partial evidence',async()=>{
  const start={pages:review.baselinePages,worker:review.baselineWorker},next={...start,worker:randomUUID(),exact:true},last={...next,pages:randomUUID()};
  for(const fail of ['baseline','changed','data','challenge','missing','retention','moved','stale','tamper','stalePages','tamperPages','unknown','worker','partial','pages','ack','post','none']){
    const steps=[start,start,start,next,last].map(s=>({...s}));let api=0,site=0,checks=0;
    if(fail==='baseline')steps[0].pages=randomUUID();
    if(fail==='changed')steps[1].worker=randomUUID();
    if(fail==='moved')steps[2].pages=randomUUID();
    if(fail==='partial')steps[3].exact=false;
    const stop=()=>{throw Error('held');};
    const run=()=>rollout({review,inspect:()=>steps.shift(),verifyData:()=>fail==='data'&&stop(),
      anonymous:()=>{if(++checks===1?fail==='challenge':checks===3&&fail==='post')stop();},
      recheck:async()=>{if(fail===(api?'stalePages':'stale'))stop();},
      retain:fail==='missing'?undefined:async()=>{
        if(fail==='retention')stop();
        return {digest:sha('verified'),async verify(){if(fail===(api?'tamperPages':'tamper'))stop();}};
      },
      uploadWorker:()=>{api++;if(fail==='worker')stop();return fail==='unknown'?undefined:next.worker;},
      uploadPages:()=>{site++;if(fail==='pages')stop();},observePages:()=>fail==='ack'&&stop()});
    if(fail==='none'){assert.equal((await run()).pages,last.pages);assert.equal(checks,3);}
    else await assert.rejects(run());
    assert.equal(api,['baseline','changed','data','challenge','missing','retention','moved','stale','tamper'].includes(fail)?0:1,fail);
    assert.equal(site,['pages','ack','post','none'].includes(fail)?1:0,fail);
  }
});
test('maintenance catches every path, contains no app files and refuses to overwrite',async t=>{
  const dir=mkdtempSync(join(tmpdir(),'closed-test-'));t.after(()=>rmSync(dir,{recursive:true,force:true}));
  writeClosedPackage(dir);assert.throws(()=>writeClosedPackage(dir));
  assert.deepEqual(readdirSync(dir).sort(),['_routes.json','_worker.js']);
  assert.deepEqual(JSON.parse(readFileSync(join(dir,'_routes.json'))),{version:1,include:['/*'],exclude:[]});
  const {default:worker}=await import(pathToFileURL(join(dir,'_worker.js')));
  for(const path of ['/','/gateway/v1/session','/gateway/v1/history-key','/uploads','/search']){
    const response=await worker.fetch(new Request('https://fixture.invalid'+path));
    assert.equal(response.status,403);assert.match(response.headers.get('cache-control'),/no-store/);
    assert.equal(await response.text(),'Workspace temporarily closed.');
  }
});
test('bypassing the environment, combining approvals or advancing main cannot authorize a deployment',async()=>{
  const approvals=['preview','production'].map(name=>({state:'approved',user:{login:'cliftonbnoble',type:'User'},
    environments:[{name:'api-'+name}]}));
  const env={GITHUB_REPOSITORY:'cliftonbnoble/beedle-ai',GITHUB_REF:'refs/heads/main',GITHUB_RUN_ATTEMPT:'1',
    GITHUB_EVENT_NAME:'workflow_dispatch',GITHUB_RUN_ID:'123',GITHUB_SHA:revision,GH_TOKEN:'synthetic',TARGET:'production',PRIVATE_ACTION:'release'};
  const read=async(url,init)=>{
    assert.equal(init.redirect,'error');
    assert.match(url,/\/(actions\/runs\/123\/approvals|git\/ref\/heads\/main)$/);
    return Response.json(url.endsWith('/approvals')?approvals:{ref:env.GITHUB_REF,object:{type:'commit',sha:revision}});
  };
  assert.ok(await checkApproval(env,read));
  for(const change of [{GITHUB_SHA:'0'.repeat(40)},{GITHUB_RUN_ATTEMPT:'2'},{GITHUB_REF:'refs/heads/test'},
    {GITHUB_EVENT_NAME:'push'},{GITHUB_REPOSITORY:'other/repo'}])assert.equal(await checkApproval({...env,...change},read),false);
  assert.ok(approvedFor([approvals[1]],'production','close'));
  for(const edit of [r=>r.pop(),r=>r.shift(),r=>r.push(r[0]),r=>r[0].environments.push(r[1].environments[0]),
    r=>r[1].user.login='other',r=>r[0].user.type='Bot',r=>r[0].state='rejected']){
    assert.equal(approvedFor(mutation(approvals,edit),'production','release'),false);
  }
});
test('manual workflow uses protected environments, serialized releases, a CI gate and a same-run receipt',()=>{
  const main=read('../../../.github/workflows/deploy-private-workspace.yml');
  const target=read('../../../.github/workflows/private-target.yml');
  assert.match(main,/workflow_dispatch:/);assert.doesNotMatch(main,/push:|pull_request:|secrets: inherit/);
  assert.match(main,/default: preview/);assert.match(main,/needs: quality/);assert.match(main,/needs\.pilot\.outputs\.receipt/);
  assert.match(main,/inputs.operation == 'preview-and-production'/);
  assert.match(target,/environment: api-\$\{\{ inputs.target \}\}/);
  assert.match(target,/group: api-release-/);assert.match(target,/cancel-in-progress: false/);
  assert.match(target,/github.ref == 'refs\/heads\/main'/);assert.match(target,/github.run_attempt == '1'/);
  assert.match(target,/persist-credentials: false/);assert.match(target,/check-private-approval\.mjs/);
  assert.doesNotMatch(target.split('Validate target, deploy')[0],/secrets\./);
  const [before,deployment]=target.split('Validate target, deploy');
  assert.doesNotMatch(before,/WORKSPACE_RECOVERY_/);
  for(const name of ['BUCKET','PUBLIC_KEY','GRANT_JSON'])
    assert.ok(deployment.includes("inputs.action == 'release' && "+(name==='GRANT_JSON'?'secrets':'vars')+'.WORKSPACE_RECOVERY_'+name));
  assert.doesNotMatch(main,/WORKSPACE_RECOVERY_/);
  const old=read('../../../.github/workflows/deploy-api.yml');
  assert.ok(old.includes('guard-public-workspace.mjs')&&old.indexOf('guard-public-workspace.mjs')<old.indexOf('Validate release inputs'));
});
