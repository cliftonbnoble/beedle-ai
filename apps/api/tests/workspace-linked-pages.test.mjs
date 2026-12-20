import test from 'node:test';
import assert from 'node:assert/strict';
import {randomUUID} from 'node:crypto';
import {cloudReader,inspectPages} from '../scripts/deploy-private-workspace.mjs';
import {checkProject,destination,linkedPagesFingerprint,rollout,sha} from '../scripts/lib/private-workspace-release.mjs';
import {recoveryScope} from '../scripts/lib/private-workspace-recovery.mjs';
import {assertPublicRelease} from '../scripts/guard-public-workspace.mjs';

const live=destination('production'),pilot=destination('preview');
const route='/pages/projects/'+live.project;
const revision=sha('release').slice(0,40);
function fixture(size=3){
  const source={type:'github',config:{owner:'cliftonbnoble',owner_id:'12377813',repo_name:'beedle-ai',
    repo_id:'1199803353',production_branch:'main',deployments_enabled:false,
    production_deployments_enabled:false,preview_deployment_setting:'none'}};
  const active={id:randomUUID(),url:'https://aa001122.'+live.root,environment:'production',
    project_name:live.project,is_skipped:false,latest_stage:{name:'deploy',status:'success'},
    deployment_trigger:{type:'ad_hoc',metadata:{branch:'main',commit_dirty:false,commit_hash:revision}}};
  const rows=Array.from({length:size},(_,i)=>({id:randomUUID(),environment:'preview',is_skipped:true,
    latest_stage:{name:'queued',status:'idle'},url:'https://old-'+i+'.'+live.root,aliases:[]}));
  rows[1]=active;
  rows.at(-1).is_skipped=false;
  rows.at(-1).latest_stage={name:'build',status:'failure'};
  const project={id:randomUUID(),name:live.project,production_branch:'main',subdomain:live.root,domains:[live.root],
    source,canonical_deployment:active,latest_deployment:rows[0],deployment_configs:{
      preview:{fail_open:false,env_vars:{},services:{},compatibility_flags:['nodejs_compat']},
      production:{fail_open:false,services:{WORKSPACE_API:{service:live.api}},
        env_vars:{WORKSPACE_CONFIG:{type:'secret_text'},[live.history]:{type:'secret_text'}}}}};
  const review={revision,target:'production',baselinePages:active.id,
    linkedPages:{project:linkedPagesFingerprint(project),rehearsal:sha('isolated rehearse and recover')}};
  const get=async path=>{
    if(path===route)return structuredClone(project);
    const page=Number(new URL(path,'https://example.invalid').searchParams.get('page'));
    assert.equal(path,route+'/deployments?page='+page+'&per_page=25');
    return structuredClone(rows.slice((page-1)*25,page*25));
  };
  return {review,project,get,rows,active};
}

test('manual, linked private Pages can retain the same URL while public deployment stays disabled',async()=>{
  const {get,review,active,project}=fixture(237);
  assert.deepEqual(await inspectPages(get,live,review),active);
  assert.equal(active.url,'https://aa001122.beedle-ai.pages.dev');
  assert.throws(()=>assertPublicRelease(project));
  assert.throws(()=>checkProject(pilot,project),/Git controls/);
  assert.throws(()=>checkProject(live,{...project,source:false}));
});

test('each independent Git control is mandatory even when the new fingerprint is supplied',async()=>{
  const invalid={owner:'someone',owner_id:'0',repo_name:'another',repo_id:'0',production_branch:'dev',
    preview_deployment_setting:'all',production_deployments_enabled:true,deployments_enabled:true};
  for(const [key,bad] of Object.entries(invalid))for(const value of [bad,undefined,null,'false']){
    const {get,project,review}=fixture();
    project.source.config[key]=value;
    review.linkedPages.project=linkedPagesFingerprint(project);
    await assert.rejects(inspectPages(get,live,review),/Git controls/);
  }
  for(const edit of [p=>p.source.type='gitlab',p=>p.source.config.preview_deployment_setting='custom',
    p=>p.id='unknown',p=>p.production_branch='other',p=>p.domains.push('other.example'),
    p=>p.deployment_configs.production.fail_open=true,p=>delete p.deployment_configs.production.services,
    p=>p.canonical_deployment.is_skipped=true,p=>p.canonical_deployment.deployment_trigger.type='github:push',
    p=>p.canonical_deployment.deployment_trigger.metadata.commit_dirty=true]){
    const {project}=fixture();
    edit(project);
    assert.throws(()=>checkProject(live,project));
  }
});

test('Pages can return null for a preview with no environment variables',()=>{
  const {project,active}=fixture();
  const {preview,production}=project.deployment_configs;
  preview.env_vars=null;
  assert.deepEqual(checkProject(live,project),active);
  for(const value of [false,0,'',[],{OTHER:{type:'plain_text'}}]){
    assert.throws(()=>checkProject(live,{...project,deployment_configs:{
      preview:{...preview,env_vars:value},production}}),/preview isolation/);
  }
  for(const key of ['services','d1_databases','r2_buckets','future_binding']){
    assert.throws(()=>checkProject(live,{...project,deployment_configs:{
      preview:{...preview,[key]:null},production}}),/preview isolation/);
  }
  production.env_vars=null;
  assert.throws(()=>checkProject(live,project),/private Pages bindings/);
});

test('native rollback serves the restored version even when a newer manual deployment is listed first',async()=>{
  const {get,review,rows,active,project}=fixture();
  const newer={...structuredClone(active),id:randomUUID(),url:'https://bb001122.'+live.root};
  newer.deployment_trigger.metadata.commit_hash=sha('candidate').slice(0,40);
  rows.splice(0,rows.length,newer,active);
  project.latest_deployment=newer;
  assert.deepEqual(await inspectPages(get,live,review),active);
  rows.pop();
  await assert.rejects(inspectPages(get,live,review),/active deployment in inventory/);
});

test('no implicit preview data access, services, keys or fail-open behavior',()=>{
  for(const key of ['env_vars','services','d1_databases','r2_buckets','kv_namespaces','durable_object_namespaces',
    'queues','ai_bindings','vectorize_bindings','unknown_future_binding']){
    const {project}=fixture();
    project.deployment_configs.preview[key]={EXTRA:{type:'secret_text'}};
    assert.throws(()=>checkProject(live,project),/preview isolation/);
  }
  const {project}=fixture();
  project.deployment_configs.production.new_resource={binding:'unreviewed'};
  assert.throws(()=>checkProject(live,project),/production isolation/);
  for(const preview of [undefined,{},null,{fail_open:true},{fail_open:false,services:null}]){
    const {project}=fixture();project.deployment_configs.preview=preview;
    assert.throws(()=>checkProject(live,project),/preview isolation/);
  }
});

test('linkage and staging evidence are bound into the independently signed recovery scope',async()=>{
  const {get,project,review}=fixture();
  const scope=r=>recoveryScope({review:r,run:'123',account:'a'.repeat(32),bucket:'test-private-stage'});
  const proof=review.linkedPages;
  assert.notEqual(scope(review).review,scope({...review,linkedPages:{...proof,rehearsal:sha('changed')}}).review);
  for(const linkedPages of [undefined,{}, {...proof,project:sha('stale')},{...proof,rehearsal:proof.project},
    {...proof,rehearsal:'sign-off'}])await assert.rejects(inspectPages(get,live,{...review,linkedPages}),/rehearsal/);
  project.source=null;
  await assert.rejects(inspectPages(get,live,review),/missing reviewed/);
});

test('unresolved jobs and drift in the linked project stop inspection on any inventory page',async()=>{
  for(const latest_stage of [{name:'queued',status:'idle'},{name:'build',status:'active'},
    {name:'deploy',status:'unknown'},{name:'build',status:'success'},undefined]){
    const {get,review,rows}=fixture(75);
    rows[55]={...rows[55],is_skipped:false,latest_stage};
    await assert.rejects(inspectPages(get,live,review),/pending/);
  }
  for(const edit of [p=>p.source.config.deployments_enabled=true,p=>p.id=randomUUID(),
    p=>p.latest_deployment.id=randomUUID(),p=>p.canonical_deployment.id=randomUUID(),
    p=>p.canonical_deployment.deployment_trigger.metadata.commit_hash=sha('changed').slice(0,40)]){
    const {get,review}=fixture();
    let reads=0;
    const race=async path=>{const p=await get(path);if(path===route&&++reads===2)edit(p);return p;};
    await assert.rejects(inspectPages(race,live,review));
  }
});

test('space is reserved for the release, closure and recovery without tying closure to R2',async()=>{
  const {get,review}=fixture(247);
  await inspectPages(get,live,review);
  const next=fixture(248);
  await assert.rejects(inspectPages(next.get,live,next.review),/capacity/);
  await inspectPages(next.get,live,{...next.review,baselinePages:randomUUID()});
  await inspectPages(next.get,live,null,{closing:true});
  const locked=fixture(249);
  await assert.rejects(inspectPages(locked.get,live,null,{closing:true}),/capacity/);
  await inspectPages(locked.get,live,null,{closing:true,afterClose:true});
});

test('Pages pagination refuses short results, changed totals or a missing page before approval',async()=>{
  const {rows}=fixture(26);
  const page=(n,total=26)=>({success:true,result:rows.slice((n-1)*25,n*25),
    result_info:{page:n,total_count:total,per_page:25,count:n===1?25:1}});
  const path=n=>route+'/deployments?page='+n+'&per_page=25';
  const read=responses=>cloudReader('a'.repeat(32),'synthetic',async()=>Response.json(responses.shift()));
  const good=read([page(1),page(2)]);
  assert.equal((await good(path(1))).length,25);
  assert.equal((await good(path(2))).length,1);
  for(const edit of [b=>b.result.pop(),b=>b.result_info.count--,b=>b.result_info.per_page=20,
    b=>delete b.result_info,b=>b.result_info.total_count=251,b=>b.result_info.page=2]){
    const first=page(1);edit(first);await assert.rejects(read([first])(path(1)));
  }
  await assert.rejects(read([page(2)])(path(2)));
  const drift=read([page(1,27),page(2)]);
  await drift(path(1));await assert.rejects(drift(path(2)));
});

test('rehearsal evidence cannot reuse another attachment or authorize a different source',async()=>{
  const {get,review,project}=fixture();
  await assert.rejects(inspectPages(get,live,{...review,rollbackEvidence:review.linkedPages.rehearsal}),/rehearsal/);
  project.source.config.pr_comments_enabled=true;
  await assert.rejects(inspectPages(get,live,review),/rehearsal/);
});

test('linked release checks Git settings after custody, before Pages, and on final readback',async()=>{
  for(const change of ['while-retaining','after-worker','after-pages','none']){
    const {project,get,review,active,rows}=fixture();
    let worker=review.baselineWorker=randomUUID(),workerUploads=0,pagesUploads=0;
    const drift=()=>{project.source.config.preview_deployment_setting='all';};
    const run=()=>rollout({review,inspect:async()=>{
      const current=await inspectPages(get,live,review);
      return {pages:current.id,worker,exact:true,active:current};
    },verifyData:()=>{},recheck:()=>{},anonymous:()=>{},observePages:()=>{},
    retain:()=>{
      if(change==='while-retaining')drift();
      return {digest:sha('test'),verify(){}};
    },
    uploadWorker:()=>{
      workerUploads++;worker=randomUUID();
      if(change==='after-worker')drift();
      return worker;
    },
    uploadPages:()=>{
      pagesUploads++;
      const candidate={...active,id:randomUUID(),url:'https://bb001122.'+live.root};
      rows.unshift(candidate);project.latest_deployment=candidate;project.canonical_deployment=candidate;
      if(change==='after-pages')drift();
      return candidate.url;
    }});
    if(change==='none')assert.equal((await run()).pages,project.canonical_deployment.id);
    else await assert.rejects(run(),/Git controls/);
    assert.equal(workerUploads,change==='while-retaining'?0:1);
    assert.equal(pagesUploads,['none','after-pages'].includes(change)?1:0);
  }
});
