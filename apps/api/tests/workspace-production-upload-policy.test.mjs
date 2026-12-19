import test from 'node:test';
import assert from 'node:assert/strict';
import {loadTs} from './helpers/load-ts.mjs';
import {prepareUploadPolicy, compareUploadProjection, uploadAccessBaseline}
  from '../scripts/lib/production-upload-policy.mjs';

const live='beedle-upload-operator', stage='beedle-upload-staging', rollback='beedle-api-rollback-rehearsal';
const old='Beedle rollback rehearsal owner', proposed='Beedle production uploads - operator PIN only';
const readers=['reader@example.org','former@example.org'], operator='intake@example.net';
const aud='a'.repeat(64),stageAud='b'.repeat(64),memberAudience='c'.repeat(64);
function snapshot(name, email, audience) {
  const vars={UPLOAD_ORIGIN:'https://'+name+'.clifton23.workers.dev',UPLOAD_ACCESS_AUD:audience,
    UPLOAD_OPERATOR_EMAIL:email,UPLOADS_ENABLED:'true',CORPUS_DRAFT_APPROVALS:'true'};
  if (name===live) vars.ASSISTANT_BUDGET_ID='physical';
  else vars.APP_ENV='preview';
  const bindings=Object.fromEntries(Object.entries(vars).map(([name,text])=>[name,{name,text,type:'plain_text'}]));
  if (name===live) {
    const service=(name,service,entrypoint)=>({type:'service',name,service,entrypoint,environment:'production'});
    bindings.CORPUS_UPLOAD_INTAKE=service('CORPUS_UPLOAD_INTAKE','beedle-corpus-upload-intake','CorpusUploadIntake');
    bindings.ASSISTANT_RESEARCH=service('ASSISTANT_RESEARCH','beedle-api','AssistantResearch');
    bindings.ASSISTANT_BUDGET_DB={name:'ASSISTANT_BUDGET_DB',type:'d1',id:'physical'};
    bindings.ASSISTANT_OPENROUTER_KEY={name:'ASSISTANT_OPENROUTER_KEY',type:'secret_text'};
  }
  return {name,percentage:100,versions:1,settingsMatchActive:true,previewUrls:false,publicSubdomain:true,
    customDomains:0,schedules:0,module:'d'.repeat(64),runtime:'e'.repeat(64),scriptSettings:'f'.repeat(64),bindings};
}
function fixture() {
  return {readers:[...readers],previous:readers[1],operator,memberAudience,
    access:uploadAccessBaseline(readers[1],operator),production:snapshot(live,readers[1],aud),
    pilot:snapshot(stage,operator,stageAud),dependencies:{intakePrivate:true,rollbackReadOnly:true,
      productionReadOnly:true,productionDocuments:14031,rollbackDocuments:12563,snapshot:'7'.repeat(64)}};
}
function projection() {
  const x=fixture();
  x.production.bindings.UPLOAD_OPERATOR_EMAIL.text=operator;
  x.access[live].rules=[proposed];
  x.access.policies[old].applications=[rollback];
  x.access.policies[proposed]={allow:[operator],require:['One-time PIN'],session:'30m',applications:[live]};
  return x;
}
test('preparation is offline, redacted and describes one email change with independent Access rules',()=>{
  const input=fixture(), copy=structuredClone(input);
  const plan=prepareUploadPolicy(input);
  assert.deepEqual(input,copy);
  assert.doesNotMatch(JSON.stringify(plan),/@|physical|secret_text/);
  assert.deepEqual(plan.change,['UPLOAD_OPERATOR_EMAIL']);
  assert.equal(plan.unchangedBindings,9);
  assert.equal(plan.applied,false);
  assert.equal(plan.approved,false);
  assert.notEqual(plan.before,plan.after);
  compareUploadProjection(plan,projection());
  assert.throws(()=>compareUploadProjection(plan,copy));
});

test('refuses the wrong mailbox, provider, audience, rollback grant or application scope',()=>{
  for(const change of [
    x=>x.operator=readers[0].toUpperCase(),x=>x.operator=readers[1],x=>x.operator='*@example.net',
    x=>x.readers.pop(),x=>x.previous=operator,x=>x.pilot.bindings.UPLOAD_OPERATOR_EMAIL.text='other@example.net',
    x=>x.memberAudience=aud,x=>x.production.bindings.UPLOAD_ACCESS_AUD.text=stageAud,
    x=>x.access[rollback].session='24h',x=>x.access[live].pinOnly=false,
    x=>x.access.policies[old].applications.pop(),x=>x.access.policies[old].allow.push(operator),
    x=>x.access[stage].rules.push(old),x=>x.access[live].rules.push('another grant')
  ]){
    const input=fixture();change(input);
    assert.throws(()=>prepareUploadPolicy(input),/Private workspace hold/);
  }
});

test('refuses ambiguous traffic, exposed intake, production drift and real secret material',()=>{
  for(const change of [
    x=>x.production.percentage=90,x=>x.pilot.versions=2,x=>x.production.settingsMatchActive=false,
    x=>x.production.previewUrls=true,x=>x.production.customDomains++,x=>x.production.name=stage,
    x=>x.production.bindings.CORPUS_UPLOAD_INTAKE.entrypoint='wrong',
    x=>x.production.bindings.ASSISTANT_RESEARCH.service='beedle-api-preview',
    x=>x.production.bindings.ASSISTANT_OPENROUTER_KEY.text='must-never-be-present',
    x=>x.production.bindings.ASSISTANT_BUDGET_DB.id='moved',
    x=>x.dependencies.intakePrivate=false,x=>x.dependencies.rollbackReadOnly=false,
    x=>x.dependencies.productionReadOnly='false',x=>x.dependencies.productionDocuments--
  ]) {
    const input=fixture();change(input);
    assert.throws(()=>prepareUploadPolicy(input),/Private workspace hold/);
  }
});

test('projected state rejects edits to rollback, extra grants, weaker rules or unrelated version changes',()=>{
  const plan=prepareUploadPolicy(fixture());
  for(const change of [
    x=>x.access[live].rules.push(old),x=>x.access[rollback].rules=[],
    x=>x.access.policies[old].allow=[operator],x=>x.access.policies[proposed].allow.push(...readers),
    x=>x.access.policies[proposed].require=[],x=>x.access.policies[proposed].session='24h',
    x=>x.access.policies[proposed].applications.push(stage),x=>x.production.module='0'.repeat(64),
    x=>x.production.runtime='1'.repeat(64),x=>x.pilot.percentage=0,
    x=>x.dependencies.snapshot='0'.repeat(64),x=>x.production.bindings.UPLOAD_OPERATOR_EMAIL.text=readers[1]
  ]){
    const projected=projection();change(projected);
    assert.throws(()=>compareUploadProjection(plan,projected),/unreviewed upload/);
  }
});

test('production portal simulation denies former and current readers, and permits only operator intake and review',async()=>{
  const {createAssistantPortal}=loadTs('src/assistant-portal.ts');
  const portal=createAssistantPortal({}), projected=projection();
  compareUploadProjection(prepareUploadPolicy(fixture()),projected);
  const env=Object.fromEntries(Object.values(projected.production.bindings)
    .filter(b=>b.type==='plain_text').map(b=>[b.name,b.text]));
  const calls=[];
  env.CORPUS_UPLOAD_INTAKE={async fetch(request){calls.push(request);return new Response(null,{status:204})}};
  const send=(email,audience,path)=>portal.fetch(new Request(env.UPLOAD_ORIGIN+path,{
    method:'POST',body:'{}',headers:{Origin:env.UPLOAD_ORIGIN,'Sec-Fetch-Site':'same-origin',
      'X-Beedle-Upload':'1','X-Beedle-Review':'1','X-Beedle-Reviewer':readers[1]}}),
    env,{access:{aud:audience,getIdentity:async()=>({email})}});
  const draft='/ingest/requests/'+'5'.repeat(64);
  for(const email of [...readers,operator]){
    for(const audience of [aud,stageAud,memberAudience]){
      for(const path of ['/ingest/decision-upload',draft+'/approval',draft+'/publication-preview',draft+'/publish']){
        if(email===operator && audience===aud && !path.endsWith('/publish'))continue;
        assert.equal((await send(email,audience,path)).status,path.endsWith('/publish')?404:403);
      }
    }
  }
  assert.equal(calls.length,0);
  assert.equal((await send(operator,aud,'/ingest/decision-upload')).status,204);
  assert.equal((await send(operator,aud,draft+'/approval')).status,204);
  assert.equal(calls.length,2);
  assert.equal(calls[1].headers.get('X-Beedle-Reviewer'),operator);
});
