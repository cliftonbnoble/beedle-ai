import test from 'node:test';
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {generateKeyPair,SignJWT,exportJWK} from 'jose';
import {loadTs} from './helpers/load-ts.mjs';
import {previewTransport,anonymousDenial,machinePreviewSmoke,memberPreviewSmoke} from '../scripts/lib/workspace-smoke.mjs';
const {machineCheck}=loadTs('src/workspace/machine.ts');
const apiBase='https://beedle-api-preview.clifton23.workers.dev',origin='https://team.beedle-ai.pages.dev';
const issuer='https://test.cloudflareaccess.com',audience='a'.repeat(64),memberAudience='b'.repeat(64);
const credentials={clientId:'f'.repeat(32)+'.access',clientSecret:'x'.repeat(40)};
const config={issuer,audience,memberAudience,clientId:credentials.clientId};
const env={APP_ENV:'preview',WORKSPACE_MACHINE_CONFIG:JSON.stringify(config)};
const source='Synthetic original',documentId='doc-positive';
const plan={version:1,capability:'lexical_only',cases:['positive','negative','filtered'].map(category=>({
  category,id:category,query:category==='negative'?'not found':'notice',filters:category==='filtered'?{judgeNames:['Tester']}:{approvedOnly:true},
  expectedDocumentIds:category==='negative'?[]:[documentId]})),
  sources:[{documentId,sha256:createHash('sha256').update(source).digest('hex')}]};
const privateHeaders={'cache-control':'private, no-store'};

test('signed machine identity is confined to three preview probes',async t=>{
  const {privateKey,publicKey}=await generateKeyPair('RS256');
  t.mock.method(globalThis,'fetch',async url=>{
    assert.equal(String(url),issuer+'/cdn-cgi/access/certs');
    return Response.json({keys:[{...await exportJWK(publicKey),kid:'one',alg:'RS256',use:'sig'}]});
  });
  const sign=(overrides={},ttl='1h')=>new SignJWT({type:'app',iss:issuer,aud:[audience],common_name:config.clientId,sub:'',...overrides})
    .setProtectedHeader({alg:'RS256',kid:'one'}).setIssuedAt().setExpirationTime(ttl).sign(privateKey);
  const token=await sign();
  let hits=0;
  const run=async (header=token,path='/admin/release-readiness',method='GET',settings=env,extra={})=>{
    const r=new Request(apiBase+path,{method,headers:{'Cf-Access-Jwt-Assertion':header,
      'CF-Access-Client-Secret':'private','authorization':'private',cookie:'private','content-type':'application/json',...extra}});
    return (await machineCheck(r,settings,async clean=>{
      hits++;assert.deepEqual([...clean.headers.keys()],['content-type']);
      return Response.json({ok:true});
    })).status;
  };
  for(const value of ['',token+',bad',await sign({aud:[memberAudience]}),await sign({aud:[audience,memberAudience]}),
      await sign({sub:'member',email:'reader@example.org'}),await sign({common_name:'different'}),
      await sign({type:'org'}),await sign({},'2h'),await sign({},'-2s')])assert.equal(await run(value),401);
  assert.equal(await run(token,undefined,undefined,{...env,APP_ENV:'production'}),403);
  assert.equal(await run(token,undefined,undefined,{...env,WORKSPACE_MACHINE_CONFIG:'{}'}),503);
  assert.equal(await run(token,undefined,undefined,env,{origin}),403);
  for(const [path,method] of [['/search','GET'],['/source/x?debug=1','GET'],['/ingest/upload','POST'],
     ['/admin/release-readiness','HEAD'],['/api/assistant/chat','POST'],['/admin/dashboard/summary','GET']])
    assert.equal(await run(token,path,method),403);
  assert.equal(hits,0);
  const {routeInventory}=loadTs('src/index.ts');
  const probes=new Set(['GET /admin/release-readiness','GET /source/:documentId','POST /search']);
  const human=await sign({sub:'sub-reader',email:'reader@example.org',aud:[memberAudience],common_name:undefined});
  assert.equal(routeInventory.length,70);
  for(const {path,method} of routeInventory) {
    const url=path.replace(':kind','rule').replace(/:\w+/g,'example');
    const operation=method+' '+path;
    assert.equal(await run(human,url,method),401,operation);
    assert.equal(await run('',url,method),401,operation);
    assert.equal(await run(token,url,method),probes.has(operation)?200:403,operation);
  }
  assert.equal(hits,3);
});

const accessChallenge=url=>new Response(null,{status:302,headers:{location:url,...privateHeaders}});
test('anonymous login must be a team challenge or explicit denial, never an HTML, 404 or 5xx success',async()=>{
  const owner='https://owner.beedle-owner-pilot.pages.dev';
  assert.equal(await anonymousDenial(owner+'/search',issuer,async()=>accessChallenge(
    issuer+'/cdn-cgi/access/login/'+new URL(owner).hostname)),'challenge');
  let leaked=false;
  await assert.rejects(anonymousDenial(owner.replace('owner.','unapproved.')+'/search',issuer,async()=>{leaked=true;}));
  assert.equal(leaked,false);
  const endpoint=origin+'/search';
  const challenge=issuer+'/cdn-cgi/access/login/'+new URL(origin).hostname;
  await assert.rejects(anonymousDenial(endpoint,issuer,async()=>Response.redirect(challenge)));
  assert.equal(await anonymousDenial(endpoint,issuer,async()=>accessChallenge(challenge)),'challenge');
  for(const r of [Response.redirect('https://other.example'),new Response('Login'),new Response(null,{status:404}),new Response(null,{status:500})])
    await assert.rejects(anonymousDenial(endpoint,issuer,async()=>r));
  for(const r of [Response.redirect(challenge),new Response('Login',{headers:{...privateHeaders,'content-type':'text/html'}})]){
    await assert.rejects(previewTransport(credentials,async()=>r)(apiBase+'/source/x',{method:'GET'}));
  }
  for(const url of [origin+'/source/x',apiBase+'/admin/cost-budgets',apiBase+'/source/x?secret=1']){
    let sent=false;
    await assert.rejects(previewTransport(credentials,async()=>{sent=true;})(url,{method:'GET'}));
    assert.equal(sent,false);
  }
});

test('machine preview runs the original semantic checks and excludes credentials from anonymous checks and reports',async()=>{
  const revision='a'.repeat(40),configSha256='b'.repeat(64),contractSha256='c'.repeat(64),environment='preview';
  const options={apiBase,environment,revision,configSha256,contractSha256,plan};
  let count=0;
  const send=async (url,init)=>{
    assert.equal(init.redirect,'manual');assert.equal(init.credentials,'omit');
    if(!count++) {assert.equal(init.headers,undefined);return accessChallenge(issuer+'/cdn-cgi/access/login/'+new URL(apiBase).hostname);}
    assert.equal(init.headers['CF-Access-Client-Secret'],credentials.clientSecret);
    const json=data=>Response.json(data,{headers:privateHeaders});
    if(url.pathname.includes('readiness'))return json({ready:true,environment,codeRevision:revision,configSha256,contractSha256,
        corpusRevision:42,capability:'lexical_only'});
    if(url.pathname.startsWith('/source/'))return new Response(source,{headers:privateHeaders});
    return json({corpusRevision:'42',results:JSON.parse(init.body).query==='notice'?[{documentId}]:[]});
  };
  await assert.rejects(machinePreviewSmoke(options,credentials,issuer,async(_url,init)=>{
    assert.equal(init.headers,undefined);
    return Response.json({error:'Workspace access unavailable.'},{status:403,headers:privateHeaders});
  }),/Private preview check failed/);
  const report=await machinePreviewSmoke(options,credentials,issuer,send);
  assert.equal(count,7);assert.equal(report.proof.passed,true);
  assert.ok(!JSON.stringify(report).includes(credentials.clientSecret));
  await assert.rejects(machinePreviewSmoke({...options,environment:'production'},credentials,issuer,send));
});

test('signed-in check hashes the original before one answer, checks exact source and quotation, rejects identity loss',async t=>{
  const answer={answer:'Notice received',evidenceStatus:'unverified_claims',model:'openai/gpt-5-mini',fallbackReason:null,
   evidenceCorpusRevision:'42',citations:[{documentId,sourceLink:origin+'/gateway/v1/source/'+documentId,corpusTier:'provisional'}],
   claims:[{evidence:[{documentId,occurrenceVerified:true,quote:'Notice',excerpt:'Notice received'}]}]};
  const page={url:()=>origin+'/search',evaluate:async(fn,args)=>fn(args)};
  globalThis.location={origin}; t.after(()=>{delete globalThis.location;});
  let session=true,original=source,calls=0;
  t.mock.method(globalThis,'fetch',async(url,opts)=>{
    assert.equal(opts.credentials,'same-origin');assert.equal(opts.redirect,'error');
    if(url.endsWith('/session'))return session?Response.json({account:'f'.repeat(64),expiresAt:Date.now()+100000},{headers:privateHeaders}):new Response('Login');
    if(url.includes('/source/'))return new Response(original,{headers:privateHeaders});
    calls++;assert.equal(opts.headers['X-Beedle-Account'],'f'.repeat(64));
    return Response.json(answer,{headers:privateHeaders});
  });
  const run=()=>memberPreviewSmoke(page,origin,plan,42);
  assert.deepEqual(await run(),{passed:true});assert.equal(calls,1);
  session=false;await assert.rejects(run());session=true;original='wrong';await assert.rejects(run());assert.equal(calls,1);
  original=source;answer.claims[0].evidence[0].quote='different';await assert.rejects(run(),/claim_evidence/);
  answer.citations[0].sourceLink=apiBase+'/source/'+documentId;await assert.rejects(run(),/citation_link/);
});

test('anonymous proof refuses an error status carrying HTML, data or misleading cache directives',async()=>{
  const endpoint=origin+'/gateway/v1/session';
  for (const status of [401,403]) {
    const message=status===401?'Sign in to Beedle again.':'Workspace access unavailable.';
    const init={status,headers:privateHeaders};
    assert.equal(await anonymousDenial(endpoint,issuer,async()=>Response.json({error:message},init)),'denied');
    await assert.rejects(anonymousDenial(endpoint,issuer,async()=>new Response(null,init)),/Private preview check failed/);
    for (const response of [
      new Response('<html>Wrong denial layer</html>',{status,headers:{...privateHeaders,'content-type':'text/html'}}),
      Response.json({error:message,detail:'private fixture'},init),
      Response.json({error:'unknown error'},init),
      new Response('x'.repeat(2048),{status,headers:{...privateHeaders,'content-type':'application/json'}}),
      new Response(null,{status,headers:{'cache-control':'private, x-no-store'}}),
      new Response(null,{status,headers:{'cache-control':'public, no-store'}})
    ]) await assert.rejects(anonymousDenial(endpoint,issuer,async()=>response),/Private preview check failed/);
  }
  await assert.rejects(anonymousDenial(endpoint,issuer,async()=>{throw Error('private fixture');}),/^Error: Private preview check failed$/);
});
