import {createHash} from 'node:crypto';
import test, { before, after } from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {generateKeyPair, SignJWT, exportJWK} from 'jose';
import {memoryD1} from './helpers/d1-memory.mjs';
import {loadTs} from './helpers/load-ts.mjs';
const {gateway,prefix,memberPath}=loadTs('src/workspace/gateway.ts');
const {default:worker}=loadTs('src/workspace/worker.ts');
const {routeInventory}=loadTs('src/index.ts');
const {createSearchSession,readSearchSession,searchSnapshotPage,searchCorpusRevision}=loadTs('src/services/search-sessions.ts');
const {privateKey,publicKey}=await generateKeyPair('RS256');
const issuer='https://fixture.cloudflareaccess.com',origin='https://workspace.beedle-ai.pages.dev',audience='b'.repeat(64);
const members=['one','two'].map((name,i)=>({name,subject:'sub-'+name,email:name+'@example.org',operator:i===1}));
const settings={origin,issuer,audience,members};
const env={APP_ENV:'preview',WORKSPACE_CONFIG:JSON.stringify(settings),DEPLOYMENT_READY:'true',VECTOR_NAMESPACE:'beedle-docs-preview'};
const native=globalThis.fetch;
before(()=>{globalThis.fetch=async url=>{
  assert.equal(String(url),issuer+'/cdn-cgi/access/certs');
  return Response.json({keys:[{...await exportJWK(publicKey),kid:'fixture',alg:'RS256',use:'sig'}]});
}});
after(()=>{globalThis.fetch=native});
async function sign(i=0) {
 const m=members[i];
 return new SignJWT({iss:issuer,aud:[audience],type:'app',sub:m.subject,email:m.email})
  .setProtectedHeader({alg:'RS256',kid:'fixture'}).setIssuedAt().setExpirationTime('1h').sign(privateKey);
}
const member=await sign(),operator=await sign(1);
const account = createHash("sha256").update(JSON.stringify(["beedle-workspace-v1",issuer,origin,audience,members[0].subject])).digest("hex");
test('stale tabs cannot send a private chat under a different account',async()=>{
 for(const hint of ['', 'a'.repeat(64),account]) {
   const r=request(prefix+'/api/assistant/chat','POST',operator,{'X-Beedle-Account':hint});
   assert.equal((await via(r)).status,403);
   assert.equal((await worker.fetch(r,env,{})).status,403);
 }
});
function request(path,method='GET',token=member,extra={}) {
 return new Request(origin+path,{method,headers:{...(token?{'Cf-Access-Jwt-Assertion':token}:{}),
  ...(method==='POST'?{Origin:origin,'Sec-Fetch-Site':'same-origin','content-type':'application/json',
   'X-Beedle-Assistant':'1','X-Beedle-Workspace':'1','X-Beedle-Account':account}:{}),...extra},...(method==='POST'?{body:'{}'}:{})});
}
const unexpected=()=>{throw Error('unexpected dispatch')};
const via=(r,api=unexpected,pages=unexpected)=>gateway(r,env,pages,api);
function pilotFixture() {
  const site='https://owner.beedle-owner-pilot.pages.dev';
  const pair={...settings,origin:site,pilotMode:'two-readers',members:members.map(m=>({...m,operator:false}))};
  const both={...env,WORKSPACE_CONFIG:JSON.stringify(pair),WORKSPACE_HISTORY_SECRET:'ac'.repeat(32)};
  const send=(path,token,hint)=>new Request(site+path,{headers:{'Cf-Access-Jwt-Assertion':token},
    ...(hint ? {method:'POST',headers:{'Cf-Access-Jwt-Assertion':token,Origin:site,
      'Sec-Fetch-Site':'same-origin','content-type':'application/json','X-Beedle-Account':hint,
      'X-Beedle-Assistant':'1','X-Beedle-Workspace':'1','X-Beedle-History':'device-v1'},body:'{}'} : {})});
  return {both,send,pair,tokens:[member,operator]}; // Both signed identities are readers here.
}
test('a general history secret cannot unlock the pilot, cross-reader chat or operator tools',async t=>{
  t.mock.method(console,'info',()=>{});
  const {both,send,tokens}=pilotFixture();
  const accounts=[];
  for (const token of tokens) {
    const session=await gateway(send(prefix+'/session',token),both,unexpected,unexpected);
    assert.equal(session.status,200);
    const info=await session.json();
    assert.equal(info.deviceHistory,false);
    assert.equal(info.operator,false);
    accounts.push(info.account);
  }
  assert.notEqual(accounts[0],accounts[1]);
  for (const [i,token] of tokens.entries()) {
    const chat=hint=>send(prefix+'/api/assistant/chat',token,hint);
    const other=accounts[1-i];
    assert.equal((await gateway(chat(other),both,unexpected,unexpected)).status,403);
    assert.equal((await worker.fetch(chat(other),both,{})).status,403);
    assert.equal((await gateway(chat(accounts[i]),both,unexpected,async()=>new Response('fixture'))).status,200);
    const key=send(prefix+'/history-key',token,accounts[i]);
    assert.equal((await gateway(key,both,unexpected,unexpected)).status,403);
    const draft='/ingest/requests/'+'a'.repeat(64);
    for (const path of ['/uploads','/add-decision',prefix+'/ingest/upload',prefix+'/ingest/decision-upload',
      prefix+draft+'/approval',prefix+draft+'/publication-preview',prefix+draft+'/publish',prefix+'/admin/publish']) {
      const r=send(path,token,path.startsWith(prefix)?accounts[i]:undefined);
      assert.equal((await gateway(r,both,unexpected,unexpected)).status,403);
      assert.equal((await worker.fetch(r,both,{})).status,403);
    }
  }
});
test('the pilot history key requires the dedicated root and the current signed reader',async t=>{
  const events=[];
  t.mock.method(console,'info',value=>events.push(value));
  const {both,send,pair,tokens}=pilotFixture();
  const root=Buffer.from(crypto.getRandomValues(new Uint8Array(32)));
  const sealed={...both,WORKSPACE_HISTORY_SECRET:undefined,WORKSPACE_PILOT_HISTORY_SECRET:root.toString('hex')};
  const run=(req,config=sealed)=>gateway(req,config,unexpected,unexpected);
  const session=async(token,config=sealed)=>(await run(send(prefix+'/session',token),config)).json();
  const key=(token,hint)=>send(prefix+'/history-key',token,hint);
  const users=await Promise.all(tokens.map(token=>session(token)));
  for(const u of users) {
    assert.equal(u.deviceHistory,true);
    assert.equal(u.operator,false);
  }
  for(const value of [undefined,'', '1'.repeat(64),'ac'.repeat(31)]) {
    const invalid={...both,WORKSPACE_PILOT_HISTORY_SECRET:value};
    assert.equal((await session(member,invalid)).deviceHistory,false);
    assert.equal((await run(key(member,users[0].account),invalid)).status,403);
  }
  const getKey=async(token,hint)=>{
    const reply=await run(key(token,hint));
    assert.equal(reply.status,200);
    assert.equal(reply.headers.get('cache-control'),'private, no-store');
    assert.equal(reply.headers.get('cross-origin-resource-policy'),'same-origin');
    assert.equal(reply.headers.get('access-control-allow-origin'),null);
    assert.equal(reply.headers.get('content-type'),'application/octet-stream');
    const bytes=Buffer.from(await reply.arrayBuffer());
    assert.ok(bytes.length===32 && !bytes.equals(root));
    return bytes;
  };
  const keys=[];
  for(const [i,token] of tokens.entries()){
    const own=users[i].account;
    const value=await getKey(token,own);
    assert.ok(value.equals(await getKey(await sign(i),own)));
    keys.push(value);
    assert.equal((await run(key(token,users[1-i].account))).status,403);
    assert.equal((await run(key(token))).status,403);
    const crossOrigin=key(token,own);
    crossOrigin.headers.set('Origin',origin);
    assert.equal((await run(crossOrigin)).status,403);
    assert.equal((await worker.fetch(key(token,own),sealed,{})).status,403);
    assert.equal((await run(send('/uploads',token))).status,403);
    const removed={...pair,members:pair.members.map((m,n)=>i===n?{...m,subject:'replacement'}:m)};
    assert.equal((await run(key(token,own),{...sealed,WORKSPACE_CONFIG:JSON.stringify(removed)})).status,401);
  }
  assert.ok(!keys[0].equals(keys[1]));
  assert.equal((await run(request(prefix+'/session'))).status,403);
  const ordinary={...sealed,WORKSPACE_CONFIG:env.WORKSPACE_CONFIG};
  assert.equal((await (await run(request(prefix+'/session'),ordinary)).json()).deviceHistory,false);
  for(const secret of [root,...keys]) assert.ok(!JSON.stringify(events).includes(secret.toString('hex')));
});
test('only the decision viewer script maps Next encoded brackets to the packaged Pages asset after login',async()=>{
 const root='/_next/static/chunks/app/search/decision/';
 const chunk='/page-1234567890abcdef.js';
 const seen=[];
 const pages=async r=>{seen.push(r.url);assert.ok(!r.headers.has('Cf-Access-Jwt-Assertion'));return new Response('fixture');};
 const encoded=root+'%5BdocumentId%5D'+chunk;
 assert.equal((await via(request(encoded,'GET',''),unexpected,pages)).status,401);
 assert.deepEqual(seen,[]);
 for(const path of [encoded,root+'%5bdocumentId%5d'+chunk,root+'[documentId]'+chunk]) {
  assert.equal((await via(request(path+'?v=2'),unexpected,pages)).status,200);
  assert.equal(seen.pop(),origin+root+'viewer'+chunk+'?v=2');
 }
 for(const path of [root+'%5Bother%5D'+chunk,root+'%255BdocumentId%255D'+chunk,encoded+'.map',root+'%5BdocumentId%5D%2F'+chunk]) {
  await via(request(path),unexpected,pages);
  assert.equal(seen.pop(),origin+path);
 }
 assert.equal((await via(request('/uploads/%5BdocumentId%5D'+chunk),unexpected,pages)).status,403);
 assert.deepEqual(seen,[]);
});

test('all 70 route policies equal the reviewed inventory, and unsigned callers reach no handler',async()=>{
 const doc=readFileSync(new URL('../../../docs/workspace-design/route-policy.md',import.meta.url),'utf8');
 const list=Array.from(doc.matchAll(/\| (GET|POST) \| `([^`]+)` \| (\S+) \| (\w+) \|/g),([,method,path,cost,policy])=>({method,path,cost,policy}));
 assert.equal(list.length,70);assert.deepEqual(routeInventory,list);
 assert.equal(new Set(list.map(r=>r.method+r.path)).size,list.length);
 let passed=0;
 for (const {method,path,policy} of list) {
  const url=prefix+path.replace(':kind','rule').replace(/:\w+/g,'example');
  const untrusted=request(url,method,null);
  assert.equal((await via(untrusted)).status,401,path);
  assert.equal((await worker.fetch(untrusted,env,{})).status,401,path);
  const signed=request(url,method);
  if (policy==='Member') {
    assert.ok(memberPath(signed),path);
    assert.equal((await via(signed,async()=>new Response('ok'))).status,200,path);
    passed++;
  } else {
    assert.equal((await via(signed)).status,403,path);
    assert.equal((await worker.fetch(signed,env,{})).status,403,path);
  }
 }
 assert.equal(passed,6);
});
test('every route rejects a missing, mismatched, revoked or machine identity at both human boundaries',async t=>{
  t.mock.method(console,'info',()=>{});
  const signed = overrides => new SignJWT({iss:issuer,aud:[audience],type:'app',
    sub:members[0].subject,email:members[0].email,...overrides})
    .setProtectedHeader({alg:'RS256',kid:'fixture'}).setIssuedAt().setExpirationTime('1h').sign(privateKey);
  const revoked={...env,WORKSPACE_CONFIG:JSON.stringify({...settings,members:members.slice(1)})};
  const subjects=[
    ['missing',null,env],
    ['uninvited',await signed({sub:'elsewhere',email:'third@example.org'}),env],
    ['email only',await signed({sub:'elsewhere'}),env],
    ['subject only',await signed({email:'third@example.org'}),env],
    ['removed from roster',member,revoked],
    ['machine',await signed({aud:['f'.repeat(64)],common_name:'c'.repeat(32)+'.access',sub:'',email:undefined}),env]
  ];
  const calls=routeInventory.map(({method,path})=>[method,prefix+path.replace(':kind','rule').replace(/:\w+/g,'example')]);
  calls.push(['GET',prefix+'/session'],['POST',prefix+'/history-key'],['GET',prefix+'/dashboard']);
  const pages=['/','/case-assistant','/case-assistant.rsc','/dashboard','/uploads','/search','/search/decision/abc',
    '/_next/static/test.js','/favicon.ico','/robots.txt','/admin/release-readiness','/ingest/upload'];
  async function denied(response,why) {
    assert.equal(response.status,401,why);
    assert.equal(response.headers.get('cache-control'),'private, no-store',why);
    assert.deepEqual(await response.json(),{error:'Sign in to Beedle again.'},why);
  }
  for (const [scenario,token,bindings] of subjects) {
    for(const [method,path] of calls) {
      const why=scenario+' '+method+' '+path;
      await denied(await gateway(request(path,method,token),bindings,unexpected,unexpected),why);
      await denied(await worker.fetch(request(path,method,token),bindings,{}),why);
    }
    for(const path of pages) await denied(await gateway(request(path,'GET',token),bindings,unexpected,unexpected),scenario+' '+path);
  }
});
test('only allowed pages and operators pass, every route including assets requires a token',async()=>{
 const render=async r=>Response.json([...r.headers.keys()]);
 for(const page of ['/','/search','/dashboard','/search/decision/doc-a','/case-assistant.rsc','/_next/static/a.js','/favicon.ico']) {
  assert.equal((await via(request(page,'GET',null),unexpected,render)).status,401);
  const result=await via(request(page,'GET',member,{cookie:'anything',authorization:'not-used'}),unexpected,render);
  assert.equal(result.status,200);assert.equal(result.headers.get('cache-control'),'private, no-store');
  assert.deepEqual(await result.json(),[]);
 }
 assert.equal((await via(request('/uploads'),unexpected,render)).status,403);
 assert.equal((await via(request('/uploads','GET',operator),unexpected,render)).status,200);
 for (const page of ['/admin/ingestion','/drafting','/admin/config','/ingest/upload','/unknown','/admin/retrieval.rsc'])
   assert.equal((await via(request(page,'GET',operator),unexpected,render)).status,403);
 const session=await (await via(request(prefix+'/session'))).json();
 assert.equal(session.name,'one');assert.ok(!session.email&&!session.subject);
 assert.equal((await gateway(request('/'),{},render,unexpected)).status,503);
});
test('a member gets a filtered dashboard through a second independent check, with distinct member and IP limits',async()=>{
 const {DB,sqlite}=memoryD1();
 try{
  const calls=[];
  const apiEnv={...env,DB,REVIEW_READ_RATE_LIMIT:{async limit({key}){calls.push(key);return {success:true}}}};
  const run=r=>worker.fetch(r,apiEnv,{waitUntil(){}});
  const response=await via(request(prefix+'/dashboard'),run);
  assert.equal(response.status,200);
  assert.deepEqual(await response.json(),{searchableDecisionCount:0});
  assert.equal(calls.length,2);assert.match(calls[1],/member:[0-9a-f]{64}$/);
  assert.equal((await via(request(prefix+'/dashboard'),r=>worker.fetch(r,{...env,WORKSPACE_CONFIG:JSON.stringify({...settings,members:members.slice(1)})},{}))).status,401);
  assert.equal((await worker.fetch(request(prefix+'/dashboard'),{...env,APP_ENV:'production'},{})).status,503);
 }finally{sqlite.close()}
});
test('gateway refuses invalid methods, query variants, cross-site posts, redirects and privilege-bearing headers',async()=>{
 for (const m of ['OPTIONS','HEAD','PUT','PATCH','DELETE']) assert.equal((await via(request(prefix+'/source/a',m))).status,403);
 for (const p of ['/search/','/search?other=1','/source/%2Fadmin','/source/file?x=1','/decisions/x/chunks?includeText=2','/references/rule/id?catalog=a&catalog=b'])
   assert.equal((await via(request(prefix+p))).status,403);
 for(const headers of [{'X-Beedle-Workspace':''},{'Sec-Fetch-Site':'cross-site'},{Origin:'https://example.org'},{'X-Beedle-Assistant':''},{'content-type':'text/plain'}])
   assert.equal((await via(request(prefix+'/api/assistant/chat','POST',member,headers))).status,403);
 const result=await via(request(prefix+'/search','POST',member,{Cookie:'private',Authorization:'private','cf-access-client-secret':'never'}),async r=>{
  assert.equal(r.headers.get('cookie'),null);assert.equal(r.headers.get('authorization'),null);
  assert.equal(r.headers.get('cf-access-client-secret'),null);assert.equal(await r.text(),'{}');
  return Response.json({ok:true});
 });
 assert.equal(result.status,200);
 assert.equal((await via(request(prefix+'/source/a'),async()=>Response.redirect('https://example.org/'))).status,502);
});
test('a cursor cannot move between members, roles or legacy sessions, for ranked and browse results',async()=>{
 const {DB,sqlite}=memoryD1();
 try {
  const owner={DB,WORKSPACE_SCOPE:'one:reader'}, input={query:'notice',limit:1,filters:{},corpusMode:'trusted_only'};
  const revision=await searchCorpusRevision(owner);
  for(const kind of ['search','browse']){
    const snap={results:[{documentId:'a'},{documentId:'b'}]};
    const row=await createSearchSession(owner,input,kind,snap,revision);
    const page=await searchSnapshotPage(owner,input,snap,0,revision,row);
    const next={...input,cursor:page.nextCursor};
    assert.equal((await readSearchSession(owner,next,kind)).position,1);
    for(const scope of ['two:reader','one:operator',undefined])
     await assert.rejects(readSearchSession({DB,WORKSPACE_SCOPE:scope},next,kind),/does not match/);
  }
 }finally{sqlite.close()}
});

test('audit records use a second opaque ID and fixed templates. Inputs and private data stay out',async t=>{
  const events=[];
  t.mock.method(console,'info',raw=>events.push(JSON.parse(raw)));
  const r=await via(request(prefix+'/source/never-log-this'),async()=>new Response('secret content'));
  await via(request(prefix+'/search','POST'),async()=>new Response('ok'));
  await via(request('/search/decision/never-log-this?terms=secret', 'GET',operator),unexpected,async()=>new Response('ok'));
  await via(request('/secret','GET',null));
  assert.equal(events.length,4);
  assert.deepEqual(events.map(x=>[x.route,x.role,x.outcome]),[
   ['original','member','allow'],['search','member','allow'],['reader','operator','allow'],['unknown','unknown','deny']]);
  assert.equal(events[0].trace,r.headers.get('x-beedle-request-id'));
  assert.equal(new Set(events.map(e=>e.trace)).size,4);
  assert.match(events[0].actor,/^[a-f0-9]{32}$/);
  assert.equal(events[0].actor,events[1].actor);assert.notEqual(events[0].actor,events[2].actor);
  assert.equal(events[3].actor,null);
  for(const sensitive of ['never-log-this','secret','@',account,member,operator,origin,'sub-one'])
    assert.ok(!JSON.stringify(events).includes(sensitive));
});

test('signed member Search, Browse, reader and cited Assistant share only published synthetic data across 32 partitions',async t=>{
 const {createPartitionFixture}=await import('./helpers/corpus-partitions.mjs');
 const fixture=await createPartitionFixture({firstDate:'2024-02-29'});t.after(()=>fixture.close());
 const limiter={async limit(){return {success:true}}};
 let calls=0;
 const apiEnv={...fixture.env,...env,REVIEW_READ_RATE_LIMIT:limiter,SEARCH_RATE_LIMIT:limiter,LLM_RATE_LIMIT:limiter,
  SOURCE_BUCKET:{get(){throw Error('unexpected original access');}},
  ASSISTANT_MODEL:{async completePublicAssistant(target,messages){
    assert.equal(target,'preview');
    for(const secret of [member,account,settings.members[0].email,'private-cookie'])assert.ok(!JSON.stringify(messages).includes(secret));
    const {text,quoteId}=JSON.parse(messages[1].content).evidence[0].quotes[0];
    calls++;return {ok:true,result:{model:'openai/gpt-5-mini',content:JSON.stringify({claims:[{text,evidence:[{quoteId}]}]})}};
  }}};
 async function through(path,data) {
   const r=request(prefix+path,data?'POST':'GET',member,{cookie:'private-cookie'});
   const res=await via(data?new Request(r.url,{method:'POST',headers:r.headers,body:JSON.stringify(data)}):r,
      signed=>worker.fetch(signed,apiEnv,{waitUntil(){}}));
   assert.match(res.headers.get('cache-control'),/no-store/);
   const body=await res.json();
   assert.equal(res.status,200,path+': '+body.error);
   return body;
 }
 const input={query:'possession',limit:25,filters:{approvedOnly:false},corpusMode:'trusted_plus_provisional'};
 for (const path of ['/search','/search/browse']) {
   const first=await through(path,input);
   assert.ok(first.nextCursor,path);
   const next=await through(path,{...input,cursor:first.nextCursor});
   const seen=new Set([...first.results,...next.results].map(r=>r.documentId));
   assert.deepEqual(seen,new Set(fixture.ids));
   assert.ok(!next.nextCursor);
   if(path==='/search')for(const row of first.results)assert.equal(row.sourceLink,origin+prefix+'/source/'+row.documentId);
 }
 const id=fixture.ids[0];
 const reader=await through('/decisions/'+id+'/chunks?includeText=1');
 assert.match(JSON.stringify(reader),/disputed notice/);
 const reply=await through('/api/assistant/chat',{messages:[{role:'user',content:'What notice was disputed?'}],filters:{documentIds:[id]},limit:1});
 assert.equal(calls,1);
 assert.equal(reply.citations[0].sourceLink,origin+prefix+'/source/'+id);
 assert.equal(reply.citations[0].decisionDate,'2024-02-29');
 assert.ok(JSON.stringify(reader).includes(reply.claims[0].evidence[0].quote));
 assert.equal(reply.claims[0].evidence[0].occurrenceVerified,true);
 assert.match(JSON.stringify(reader),/possession/);
});

test('only the matching authenticated browser can obtain its per-account device key',async t=>{
 const events=[];
 t.mock.method(console,'info',value=>events.push(value));
 const route=prefix+'/history-key';
 const root=crypto.getRandomValues(new Uint8Array(32));
 const sealed={...env,WORKSPACE_HISTORY_SECRET:Buffer.from(root).toString('hex')};
 const run=(r,settings=sealed)=>gateway(r,settings,unexpected,unexpected);
 const headers={'X-Beedle-History':'device-v1'};
 const post=(token=member,more={})=>request(route,'POST',token,{...headers,...more});
 assert.equal((await (await run(request(prefix+'/session'))).json()).deviceHistory,true);
 assert.equal((await (await run(request(prefix+'/session'),env)).json()).deviceHistory,false);
 for (const settings of [env,{...env,WORKSPACE_HISTORY_SECRET:'0'.repeat(64)}])
   assert.equal((await run(post(),settings)).status,503);
 assert.equal((await run(post(null))).status,401);
 for(const r of [request(route),request(route,'POST'),post(operator),post(member,{'X-Beedle-Workspace':'0'}),
    post(member,{'X-Beedle-Account':''}),post(member,{Origin:'https://example.com'}),
    post(member,{'Sec-Fetch-Site':'cross-site'}),request(route+'?a=1','POST',member,headers)]) {
   assert.equal((await run(r)).status,403);
 }
 const key=async r=>{
   const response=await run(r);
   assert.equal(response.status,200);
   assert.equal(response.headers.get('cache-control'),'private, no-store');
   assert.equal(response.headers.get('content-type'),'application/octet-stream');
   assert.equal(response.headers.get('cross-origin-resource-policy'),'same-origin');
   assert.equal(response.headers.get('access-control-allow-origin'),null);
   const bytes=Buffer.from(await response.arrayBuffer());
   assert.equal(bytes.length,32);
   assert.ok(!bytes.equals(Buffer.from(root)));
   return bytes;
 };
 const first=await key(post());
 assert.ok(first.equals(await key(post(await sign()))));
 const other=await (await run(request(prefix+'/session','GET',operator))).json();
 const second=await key(post(operator,{'X-Beedle-Account':other.account}));
 assert.ok(!first.equals(second));
 assert.equal((await worker.fetch(post(),env,{})).status,403);
 for(const value of [sealed.WORKSPACE_HISTORY_SECRET,first.toString('hex'),second.toString('hex'),account,other.account])
   assert.ok(!events.join('').includes(value));
});
