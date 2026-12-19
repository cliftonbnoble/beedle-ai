import test from 'node:test';
import assert from 'node:assert/strict';
import {generateKeyPair,SignJWT,exportJWK} from 'jose';
import {loadTs} from './helpers/load-ts.mjs';
const {createAssistantPortal}=loadTs('src/assistant-portal.ts');
const {privateOperator}=loadTs('src/workspace/operator.ts');

test('operator preview retains the independent operator check and limits chat to the active signed operator',async t=>{
  const {privateKey,publicKey}=await generateKeyPair('RS256');
  const origin='https://beedle-upload-staging.clifton23.workers.dev',issuer='https://pilot.cloudflareaccess.com';
  const email='operator@example.org',audience='a'.repeat(64),memberAudience='b'.repeat(64);
  const memberOrigin='https://team.beedle-ai.pages.dev';
  const config={memberOrigin,issuer,audience,memberAudience,operator:{name:'Staff',email,operator:true,subject:'one'}};
  t.mock.method(globalThis,'fetch',async url=>{
    assert.equal(String(url),issuer+'/cdn-cgi/access/certs');
    return Response.json({keys:[{...await exportJWK(publicKey),kid:'test',alg:'RS256',use:'sig'}]});
  });
  let chats=0;
  const env={UPLOAD_ORIGIN:origin,UPLOAD_ACCESS_AUD:audience,UPLOAD_OPERATOR_EMAIL:email,
    WORKSPACE_OPERATOR_CONFIG:JSON.stringify(config),ASSISTANT_BUDGET_DB:{},ASSISTANT_OPENROUTER_KEY:'fixture',ASSISTANT_BUDGET_ID:'fixture',
    ASSISTANT_RESEARCH:{chat(target){assert.equal(target,'preview');chats++;return Response.json({ok:true});}}};
  const context={access:{aud:audience,getIdentity:async()=>({email})}};
  const portal=createAssistantPortal({});
  const token=(sub='one',aud=audience,exp='1h')=>new SignJWT({iss:issuer,aud:[aud],email,sub,type:'app'})
    .setProtectedHeader({alg:'RS256',kid:'test'}).setIssuedAt().setExpirationTime(exp).sign(privateKey);
  const valid=await token();
  async function run(path='/ingest/workspace-session',jwt=valid,ctx=context,extra={},hint=''){
    const chat=path.endsWith('/chat');
    const r=new Request(origin+path,{method:chat?'POST':'GET',headers:{'Cf-Access-Jwt-Assertion':jwt,
      'x-beedle-account':hint,origin,'sec-fetch-site':'same-origin','x-beedle-assistant':'1','content-type':'application/json'},
      body:chat?JSON.stringify({messages:[{role:'user',content:'What was decided?'}]}):undefined});
    return privateOperator(r,{...env,...extra},ctx,portal);
  }
  for(const bad of ['',await token('two'),await token('one',memberAudience),await token('one',audience,'2h')])
    for(const path of ['/ingest/workspace-session','/ingest/upload','/case-assistant','/ingest/assistant/chat'])
      assert.equal((await run(path,bad)).status,401);
  assert.equal((await run(undefined,valid,{})).status,403);
  assert.equal((await run(undefined,valid,{access:{aud:audience,getIdentity:async()=>({email:'other@example.org'})}})).status,403);
  assert.equal((await run(undefined,valid,context,{WORKSPACE_OPERATOR_CONFIG:''})).status,503);
  const forwarded=[];
  const intake={...env,UPLOADS_ENABLED:'true',CORPUS_DRAFT_APPROVALS:'true',
    CORPUS_UPLOAD_INTAKE:{async fetch(r){forwarded.push(r);return Response.json({ok:true});}}};
  const id='1'.repeat(64);
  const access={origin,'sec-fetch-site':'same-origin','x-beedle-upload':'1','x-beedle-review':'1'};
  for(const action of ['/ingest/decision-upload','/ingest/requests/'+id+'/approval','/ingest/requests/'+id+'/publication-preview']){
    const submit=(jwt,ctx,headers=access)=>privateOperator(new Request(origin+action,{method:'POST',
      headers:{...headers,'cf-access-jwt-assertion':jwt,authorization:'synthetic',cookie:'fake=1','x-beedle-reviewer':'other@example.org'},
      body:'fixture'}),intake,ctx,portal);
    const before=forwarded.length;
    for(const bad of ['',await token('two'),await token('one',memberAudience)])
      assert.equal((await submit(bad,context)).status,401);
    for(const bad of [{},{access:{...context.access,aud:memberAudience}},{access:{...context.access,getIdentity:async()=>({email:'other@example.org'})}}])
      assert.equal((await submit(valid,bad)).status,403);
    for(const invalid of [{origin:'https://other.example.org'},{'sec-fetch-site':'cross-site'},
        {'x-beedle-review':'','x-beedle-upload':''},{origin:'','sec-fetch-site':''}])
      assert.equal((await submit(valid,context,{...access,...invalid})).status,403);
    const noOrigin={...access};delete noOrigin.origin;delete noOrigin['sec-fetch-site'];
    assert.equal((await submit(valid,context,noOrigin)).status,403);
    assert.equal(forwarded.length,before);
    assert.equal((await submit(valid,context)).status,200);
    assert.equal(forwarded.length,before+1);
    const request=forwarded.at(-1);
    for(const name of ['authorization','cookie','cf-access-jwt-assertion'])assert.equal(request.headers.has(name),false);
    assert.equal(request.headers.get('x-beedle-reviewer'),action.endsWith('decision-upload')?null:email);
  }
  const actor=await (await run()).json();
  assert.match(actor.account,/^[a-f0-9]{64}$/);assert.equal(actor.operator,true);assert.ok(!('email' in actor));
  assert.equal((await run('/dashboard')).headers.get('location'),memberOrigin+'/dashboard');
  const chat='/ingest/assistant/chat';
  assert.equal((await run(chat)).status,403);
  assert.equal((await run(chat,valid,context,{},'c'.repeat(64))).status,403);assert.equal(chats,0);
  assert.equal((await run(chat,valid,context,{},actor.account)).status,200);assert.equal(chats,1);
});
