import {rehearseFirstInstall} from './helpers/first-protected-install.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import {createRequire} from 'node:module';
import {createHash,randomBytes} from 'node:crypto';
import {connect} from 'node:tls';
import {once} from 'node:events';
import {chmodSync, linkSync, symlinkSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync, existsSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {Miniflare, Response as MFResponse} from 'miniflare';
import {generateKeyPair,SignJWT,exportJWK} from 'jose';
import {assemble,workspaceTarget,memberBudgets} from '../scripts/build-private-workspace.mjs';
import {protectedBindingsFixture,recoveryFixture,recoverySizes} from './helpers/protected-release-bindings-fixture.mjs';
import {writeClosedPackage} from '../scripts/deploy-private-workspace.mjs';
import {packPrivateArchive,restorePrivateArchive} from '../scripts/lib/private-workspace-archive.mjs';
import {fingerprint} from '../scripts/lib/private-workspace-release.mjs';

test('isolated preview refuses a caller-supplied ready flag or custom settings',()=>{
 const template=JSON.parse(readFileSync('wrangler.json','utf8'));
 const p=template.env.preview;
 p.vars.DEPLOYMENT_READY='true';
 p.d1_databases.forEach((d,i)=>{d.database_id='test-'+i;});
 p.r2_buckets[0].bucket_name='test-fixture';
 assert.throws(()=>workspaceTarget(template),/protected preview bindings/);
 p.ratelimits.push(p.ratelimits[0]);
 p.vars.WORKSPACE_HISTORY_SECRET='invalid-test-only';
 p.services[0].entrypoint='UnexpectedRpc';
 assert.throws(()=>workspaceTarget(template),/protected preview bindings/);
 assert.throws(()=>workspaceTarget(),/protected preview bindings/);
});

test('member budgets reject changed namespace, limit, period, missing or duplicate rules',()=>{
 const source=JSON.parse(readFileSync('wrangler.json','utf8')).env.preview.ratelimits;
 const selected=memberBudgets(source);
 assert.equal(selected.length,3);
 for (const row of selected) {
  for (const bad of [{namespace_id:'0'}, {simple:{...row.simple,limit:999999}},
      {simple:{...row.simple,period:1}}, {simple:null}]) {
    assert.throws(()=>memberBudgets(source.map(x=>x.name===row.name?{...x,...bad}:x)));
  }
  assert.throws(()=>memberBudgets([...source,row]));
  assert.throws(()=>memberBudgets(source.filter(x=>x.name!==row.name)));
 }
});

test('isolated preview loads both protected manifests and emits only member bindings',t=>{
 const template=JSON.parse(readFileSync('wrangler.json','utf8'));
 const inputs=protectedBindingsFixture(template);
 // The two real environments currently use different manifest formats.
 const live=inputs.production;
 const manifest=JSON.parse(live.partitionManifest);
 manifest.version=2;
 manifest.inheritedSeals=[];
 manifest.partitions=manifest.partitions.map((row,i)=>
   [row.documents,row.publishedDocuments,row.revision,live.databases[i].database_id,null]);
 live.partitionManifest=JSON.stringify(manifest);

 const dir=mkdtempSync(join(tmpdir(),'workspace-target-'));
 t.after(()=>rmSync(dir,{recursive:true,force:true}));
 const path=join(dir,'private.json');
 const digest=createHash('sha256').update(JSON.stringify(inputs.preview.databases.map(d=>[d.binding,d.database_id]))).digest('hex');
 const render=value=>{
   writeFileSync(path,JSON.stringify(value),{mode:0o600});
   return workspaceTarget(path,digest);
 };
 const target=render(inputs);
 assert.deepEqual(target.d1_databases,inputs.preview.databases);
 assert.deepEqual(target.r2_buckets,[{binding:'SOURCE_BUCKET',bucket_name:inputs.preview.sourceBucket}]);
 assert.deepEqual(target.services,[{binding:'ASSISTANT_MODEL',service:'beedle-upload-staging'}]);
 assert.equal(target.vars.CORPUS_PARTITIONS_JSON,inputs.preview.partitionManifest);
 assert.equal(target.vars.CORPUS_COLLECTION_INVENTORY,inputs.preview.collectionInventory);
 assert.equal(target.workers_dev,false);
 assert.equal(target.preview_urls,false);
 assert.equal(target.vars.APP_ENV,'preview');
 for(const key of ['routes','route','queues','triggers','env','vectorize'])assert.ok(!(key in target));
 assert.deepEqual(target.ratelimits.map(r=>r.name).sort(),['LLM_RATE_LIMIT','REVIEW_READ_RATE_LIMIT','SEARCH_RATE_LIMIT']);
 assert.ok(!JSON.stringify(target).includes(live.databases[0].database_id));
 for(const change of [
   (p,x)=>{delete x.production;},
   p=>{delete p.partitionManifest;},
   p=>{p.partitionManifest='malformed';},
   p=>{p.collectionInventory=live.collectionInventory;},
   p=>{p.databases[1].database_id=p.databases[0].database_id;},
   p=>{p.databases[1].binding='DB';},
   p=>{p.databases[0].database_id=live.databases[0].database_id;},
   p=>{p.sourceBucket=live.sourceBucket;},
   (p,x)=>{const db=x.production.databases;[db[0].database_id,db[1].database_id]=[db[1].database_id,db[0].database_id];},
   p=>{p.databases[0].remote=true;},
   p=>{p.vars={WORKSPACE_HISTORY_SECRET:'invalid-test-only'};},
   p=>{p.ratelimits=[...target.ratelimits,target.ratelimits[0]];},
   p=>{p.services=[{...target.services[0],entrypoint:'UnexpectedRpc'}];},
 ]){
   const value=structuredClone(inputs);
   change(value.preview,value);
   assert.throws(()=>render(value),{message:'Expected protected preview bindings'});
 }
 render(inputs);
 assert.throws(()=>workspaceTarget(path),/independent database check/);
 const swapped=structuredClone(inputs), db=swapped.preview.databases;
 [db[1].database_id,db[2].database_id]=[db[2].database_id,db[1].database_id];
 assert.throws(()=>render(swapped),/independent database check/);
 render(inputs);
 const link=join(dir,'link.json');
 symlinkSync(path,link);
 assert.throws(()=>workspaceTarget(link),{message:'Expected protected preview bindings'});
 const hard=join(dir,'hard');
 linkSync(path,hard);
 assert.throws(()=>workspaceTarget(hard),{message:'Expected protected preview bindings'});
 rmSync(hard);
 chmodSync(path,0o644);
 assert.throws(()=>workspaceTarget(path),{message:'Expected protected preview bindings'});
});

test('a waiting message cannot turn an operator or ordinary build into a member build',async t=>{
 const scratch=mkdtempSync(join(tmpdir(),'workspace-surface-'));
 t.after(()=>rmSync(scratch,{force:true,recursive:true}));
 const out=join(scratch,'private'), input=join(scratch,'index.html');
 for(const mode of ['','data-workspace-mode="operator"','data-workspace-mode="member" data-workspace-mode="operator"']){
   writeFileSync(input,'<main '+mode+'>Checking your session…</main>');
   await assert.rejects(assemble(out,scratch),/Choose a new/);
   const outside=mkdtempSync(join(tmpdir(),'workspace-output-'));
   t.after(()=>rmSync(outside,{force:true,recursive:true}));
   const dest=join(outside,'private');
   await assert.rejects(assemble(dest,scratch),/private preview configuration/);
   assert.equal(existsSync(dest),false);
 }
});

const productionStatic=process.env.BEEDLE_TEST_PRIVATE_PRODUCTION_STATIC;
for (const profile of ['preview','pilot-unpinned','pilot',...(productionStatic?['production']:[])]) test('real Pages adapter, service binding and bundled member Worker with local D1 and R2 '+profile,async t=>{
 const production=profile==='production',pilot=profile.startsWith('pilot');
 const scratch=mkdtempSync(join(tmpdir(),'workspace-preview-'));
 t.after(()=>rmSync(scratch,{force:true,recursive:true}));
 const output=join(scratch,'private');
 const origin=production?'https://beedle-ai.pages.dev':pilot?'https://owner.beedle-owner-pilot.pages.dev':'https://workspace.beedle-ai.pages.dev';
 const issuer='https://clifton23.cloudflareaccess.com',audience='c'.repeat(64);
 const {publicKey,privateKey}=await generateKeyPair('RS256');
 const keys=[{...await exportJWK(publicKey),use:'sig',kid:'test',alg:'RS256'}];
 const members=[{email:'member@example.org',subject:'one',name:'Reader'},
   {email:'other@example.org',subject:'two',name:'Second Reader'}];
 const roster=production?[...members,{email:'operator@example.org',subject:'three',name:'Operator',operator:true}]:members;
 const bindings={WORKSPACE_CONFIG:JSON.stringify({issuer,audience,origin,members:roster,...(pilot?{pilotMode:'two-readers'}:{})})};
 const target=production?'production':'preview';
 const fixture=(production?recoveryFixture:protectedBindingsFixture)(JSON.parse(readFileSync('wrangler.json','utf8')))[target];
 const digest=value=>createHash('sha256').update(value).digest('hex');
 const pins=profile==='preview'||profile==='pilot-unpinned'?undefined:{target,revision:'f'.repeat(40),roster:digest(bindings.WORKSPACE_CONFIG),audience:digest(audience),
   corpus:digest(JSON.stringify([fixture.partitionManifest,fixture.collectionInventory]))};
 const {dir,worker}=await assemble(output,production?productionStatic:undefined,pins);
 await assert.rejects(assemble(output));
 assert.deepEqual(JSON.parse(readFileSync(join(dir,'_routes.json'),'utf8')),{version:1,include:['/*'],exclude:[]});
 assert.doesNotMatch(readFileSync(join(dir,'_headers'),'utf8'),/public|immutable/);
 const token=await new SignJWT({type:'app',iss:issuer,aud:[audience],sub:'one',email:members[0].email})
   .setProtectedHeader({alg:'RS256',kid:'test'}).setIssuedAt().setExpirationTime('20m').sign(privateKey);
 const refused=[];
 const shared={compatibilityDate:'2026-03-01',compatibilityFlags:['nodejs_compat'],
   outboundService:async r=>{
    if (r.url===issuer+'/cdn-cgi/access/certs') return MFResponse.json({keys});
    refused.push('blocked');return new MFResponse('Denied',{status:403});
   }};
 const files=readdirSync(worker,{recursive:true}).filter(f=>f.endsWith('.js') && f!=='index.js');
 const local={ip:'127.0.0.1',d1Persist:join(scratch,'d1'),r2Persist:join(scratch,'r2'),workers:[
   {...shared,name:'pages',modulesRoot:worker,modules:['index.js',...files].map(f=>({type:'ESModule',path:join(worker,f)})),
      bindings:{...bindings,[production?'WORKSPACE_PRODUCTION_HISTORY_SECRET':pilot?'WORKSPACE_PILOT_HISTORY_SECRET':'WORKSPACE_HISTORY_SECRET']:randomBytes(32).toString('hex')},
      assets:{directory:dir, binding:'ASSETS',routerConfig:{invoke_user_worker_ahead_of_assets:true,has_user_worker:true}},
      serviceBindings:{WORKSPACE_API:'member'}},
   {...shared,name:'member',modulesRoot:output,modules:true,scriptPath:join(output,'member.mjs'),
     bindings:{...bindings,APP_ENV:target,DEPLOYMENT_READY:'true',VECTOR_NAMESPACE:production?'beedle-docs':'beedle-docs-preview',
       ...(pins?{RELEASE_REVISION:pins.revision,CORPUS_PARTITIONS_JSON:fixture.partitionManifest,CORPUS_COLLECTION_INVENTORY:fixture.collectionInventory}:{})},
     d1Databases:pins?fixture.databases.map(d=>d.binding):['DB'],r2Buckets:['SOURCE_BUCKET'],ratelimits:{REVIEW_READ_RATE_LIMIT:{simple:{limit:180,period:60}}}}
 ]};
 const mf=new Miniflare(local);
 t.after(()=>mf.dispose());
 const bucket=await mf.getR2Bucket('SOURCE_BUCKET','member');
 const rows=new Map();
 for(let i=0;rows.size<32;i++){
   const key=i===0?'one':'case-'+i;
   const shard=createHash('sha256').update(key).digest().readUInt32BE(0)%32;
   if(!rows.has(shard))rows.set(shard,key);
 }
 // Generate only invented documents. Their routing and per-shard totals
 // match the real production layout. The separate hidden row stays private.
 const extras=Array.from({length:32},()=>[]);
 if(production){
   assert.equal(recoverySizes.length,32);
   assert.equal(recoverySizes.reduce((a,b)=>a+b),14031);
   let remaining=14031-32;
   for(let i=0;remaining>0;i++){
     assert.ok(i<100000);
     const id='recovery-'+i;
     const shard=createHash('sha256').update(id).digest().readUInt32BE(0)%32;
     if(extras[shard].length<recoverySizes[shard]-1){extras[shard].push(id);remaining--;}
   }
 }
 for(const [index,{binding}] of (pins?fixture.databases:[{binding:'DB'}]).entries()){
 const document=pins?rows.get(index):'one';
 const db=await mf.getD1Database(binding,'member');
 await db.exec([
  'CREATE TABLE vector_lifecycle_epoch(singleton INTEGER,revision INTEGER);',
  'INSERT INTO vector_lifecycle_epoch VALUES(1,1);',
  'CREATE TABLE documents (id TEXT PRIMARY KEY,title TEXT,citation TEXT,file_type TEXT,source_r2_key TEXT,ingestion_state TEXT,ingestion_completed_at INTEGER,expected_chunk_count INTEGER,rejected_at INTEGER,searchable_at INTEGER,document_revision INTEGER,published_revision INTEGER);',
  'CREATE TABLE document_source_revisions (document_id TEXT,record_id TEXT,source_revision INTEGER);',
  'CREATE TABLE source_records (record_id TEXT,published_source_revision INTEGER);',
  "INSERT INTO documents VALUES ('"+document+"','One','A1','decision_docx','source/test.md','ready',1,1,NULL,1,1,1);",
  "INSERT INTO documents VALUES ('hidden','Two','B2','decision_docx','source/secret.md','ready',1,1,NULL,NULL,1,1);"
 ].join('\n'));
 for(let i=0;i<extras[index].length;i+=100){
   const values=extras[index].slice(i,i+100).map(id=>
     "('"+id+"','Recovery','B1','decision_docx','source/test.md','ready',1,1,NULL,1,1,1)");
   await db.exec('INSERT INTO documents VALUES '+values.join(',')+';');
 }
 }
 const text='# Test only\n\nA synthetic decision.\n';
 await bucket.put('source/test.md',text,{customMetadata:{contentValidation:'1',sourceFormat:'markdown'}});
 await bucket.put('source/secret.md','Private draft');
 const request=(path,signed=true)=>mf.dispatchFetch(origin+path,{headers:signed?{'Cf-Access-Jwt-Assertion':token}:{},redirect:'manual'});
 const asset='/_next/static/'+readdirSync(join(dir,'_next/static'),{recursive:true}).find(f=>f.endsWith('.js'));
 const folder='_next/static/chunks/app/search/decision/viewer';
 const viewer=readdirSync(join(dir,folder)).find(file=>/^page-[a-f0-9]+\.js$/.test(file));
 assert.ok(viewer);
 const viewerUrl='/'+folder.replace('viewer','%5BdocumentId%5D')+'/'+viewer;
 assert.equal((await request(viewerUrl,false)).status,401);
 const script=await request(viewerUrl);
 assert.equal(script.status,200);
 assert.match(script.headers.get('content-type'),/javascript/);
 assert.match(script.headers.get('cache-control'),/no-store/);
 assert.deepEqual(Buffer.from(await script.arrayBuffer()),readFileSync(join(dir,folder,viewer)));
 for(const path of ['/search','/case-assistant','/dashboard','/search/decision/one',asset,'/favicon.ico','/gateway/v1/source/one','/gateway/v1/session','/uploads','/admin/ingestion']){
   const denied=await request(path,false);
   assert.equal(denied.status,401,path);assert.match(denied.headers.get('cache-control'),/no-store/);await denied.text();
 }
 for(const path of ['/search','/case-assistant','/dashboard','/search/decision/one',asset,'/favicon.ico']){
   const response=await request(path);
   assert.equal(response.status,200,path);assert.match(response.headers.get('cache-control'),/no-store/);
   if(path!==asset && path!=='/favicon.ico') assert.match(await response.text(),/Checking your session/);
   else assert.ok((await response.arrayBuffer()).byteLength>0);
 }
 for(const path of ['/admin/ingestion','/uploads','/uploads.rsc','/gateway/v1/admin/dashboard/summary','/gateway/v1/ingest/upload']){
   const res=await request(path);assert.equal(res.status,403,path);await res.text();
 }
 const session=await (await request('/gateway/v1/session')).json();
 assert.equal(session.name,'Reader');assert.equal(session.deviceHistory,true);
 const summary=await request('/gateway/v1/dashboard');
 assert.equal(summary.status,200);
 const published=production?14031:32;
 assert.deepEqual(await summary.json(),pins?{searchableDecisionCount:published,
   collectionCoverage:{environment:target,searchableDocuments:published,inventoryDocuments:production?14071:64}}:{searchableDecisionCount:1});
 if(pins){
   assert.equal(summary.headers.get('x-beedle-private-revision'),pins.revision);
   const wrong=await mf.dispatchFetch('https://untrusted.invalid/gateway/v1/session',{headers:{'Cf-Access-Jwt-Assertion':token}});
   assert.equal(wrong.status,403);
   const operator=await new SignJWT({type:'app',iss:issuer,aud:[audience],sub:'three',email:'operator@example.org'})
     .setProtectedHeader({alg:'RS256',kid:'test'}).setIssuedAt().setExpirationTime('20m').sign(privateKey);
   const asOperator=path=>mf.dispatchFetch(origin+path,{headers:{'Cf-Access-Jwt-Assertion':operator}});
   assert.equal((await asOperator('/uploads')).status,production?200:401);
   assert.equal((await asOperator('/gateway/v1/ingest/upload')).status,production?403:401);
   const long=await new SignJWT({type:'app',iss:issuer,aud:[audience],sub:'one',email:members[0].email})
     .setProtectedHeader({alg:'RS256',kid:'test'}).setIssuedAt().setExpirationTime('31m').sign(privateKey);
   assert.equal((await mf.dispatchFetch(origin+'/gateway/v1/session',{headers:{'Cf-Access-Jwt-Assertion':long}})).status,401);
 }
 const source=await request('/gateway/v1/source/one');
 assert.equal(source.status,200);assert.match(source.headers.get('content-type'),/text\/markdown/);
 assert.match(source.headers.get('content-disposition'),/attachment.*test\.md/);
 const hash=bytes=>createHash('sha256').update(bytes).digest('hex');
 assert.equal(hash(new Uint8Array(await source.arrayBuffer())),hash(text));
 const hidden=await request('/gateway/v1/source/hidden');
 assert.equal(hidden.status,404);assert.doesNotMatch(await hidden.text(),/Private draft/);
 await t.test('optimized app navigation and identity replacement through the actual Pages gateway',async browserTest=>{
   const {chromium}=createRequire(new URL('../../web/package.json',import.meta.url))('@playwright/test');
   // Playwright interception happens before Chrome adds Fetch Metadata.
   // Route fixture traffic to a loopback TLS listener so the browser sends
   // its real Origin and Sec-Fetch-Site. Inject only a test Access assertion.
   const errors=[], external=[], failed=[];
   let current, keyReads=0, removed;
   const challenged=[];
   const edge=new Miniflare({ip:'127.0.0.1',https:true,modules:true,compatibilityDate:'2026-03-01',
     script:'export default {fetch(r,e){return e.FIXTURE.fetch(r);}}',
     outboundService:()=>new MFResponse(null,{status:403}),
     serviceBindings:{FIXTURE:async r=>{
       const u=new URL(r.url);
       if(u.origin!==origin)return new MFResponse(null,{status:403});
       // Model an Access edge challenge before Pages, with an otherwise valid
       // assertion. Never send the browser to a real identity provider.
       if(removed && current===removed){
         challenged.push([r.method,u.pathname]);
         return new MFResponse(null,{status:302,headers:{
           location:'https://sign-in.invalid/login', 'cache-control':'private, no-store'
         }});
       }
       const headers=new Headers(r.headers);
       if(u.pathname==='/gateway/v1/history-key') {
         keyReads++;
         if(headers.get('origin')!==origin || headers.get('sec-fetch-site')!=='same-origin')
           return new MFResponse(null,{status:403});
       }
       headers.delete('accept-encoding');
       headers.delete('cf-access-jwt-assertion');
       if(current)headers.set('cf-access-jwt-assertion',current);
       const result=await mf.dispatchFetch(r.url,{headers,method:r.method,
         body:r.body ? await r.arrayBuffer():undefined,redirect:'manual'});
       if(current && result.status>=400)failed.push([u.pathname,result.status]);
       const out=Object.fromEntries(result.headers);
       delete out['content-encoding'];delete out['content-length'];
       return new MFResponse([204,304].includes(result.status)?null:await result.arrayBuffer(),
         {status:result.status,headers:out});
     }}});
   browserTest.after(()=>edge.dispose());
   const listener=await edge.ready;
   assert.equal(listener.hostname,'127.0.0.1');
   assert.equal(listener.protocol,'https:');
   // Trust only this local fixture's self-signed certificate in this process.
   const local=connect({host:'127.0.0.1',port:Number(listener.port),rejectUnauthorized:false});
   let fingerprint;
   try {
     await once(local,'secureConnect',{signal:AbortSignal.timeout(5000)});
     const key=local.getPeerX509Certificate().publicKey.export({type:'spki',format:'der'});
     fingerprint=createHash('sha256').update(key).digest('base64');
   } finally {local.destroy();}
   const browser=await chromium.launch({channel:process.env.BEEDLE_TEST_CHROME_CHANNEL,
     args:['--no-proxy-server','--ignore-certificate-errors-spki-list='+fingerprint,
       '--host-resolver-rules=MAP '+new URL(origin).hostname+':443 '+listener.host+', MAP * ~NOTFOUND']});
   try {
     const context=await browser.newContext({serviceWorkers:'block'});
     const page=await context.newPage();
     page.setDefaultTimeout(10000);
     page.on('pageerror',error=>errors.push(error.name));
     await context.route('**/*',async route=>{
       if(new URL(route.request().url()).origin===origin) return route.continue();
       external.push(route.request().resourceType());
       return route.abort();
     });
     const denied=await page.goto(origin+'/search');
     assert.equal(denied.status(),401);
     assert.equal((await denied.serverAddr()).ipAddress,'127.0.0.1');
     assert.equal(await page.locator('nav').count(),0);
     current=token;
     await page.goto(origin+'/');
     const account=page.locator('.workspace-account summary');
     await account.waitFor();
     assert.match(await account.innerText(),/^Reader · Researcher/);
     await page.waitForURL(origin+'/search');
     await page.locator('nav a[href="/case-assistant"]').click();
     await page.locator('textarea').waitFor();
     assert.equal(keyReads,0);
     await account.click();
     page.once('dialog',dialog=>dialog.accept());
     await page.getByText('Remember future chats').click();
     const saved=page.getByText('Chats saved on this browser');
     await saved.waitFor();
     assert.equal(keyReads,1);
     await page.getByRole('button',{name:/Rename conversation/}).first().click();
     await page.getByLabel('Conversation name').fill('Private fixture notebook');
     await page.getByText('Save name').click();
     await saved.waitFor();
     await page.reload();
     await page.getByText('Private fixture notebook',{exact:true}).waitFor();
     assert.equal(keyReads,2);
     await page.locator('textarea').fill('Unsent private draft from first account');
     assert.equal(await page.locator('nav a[href="/uploads"]').count(),0);
     const digest=await page.evaluate(async()=>{
       const source=await fetch('/gateway/v1/source/one');
       const bytes=await source.arrayBuffer();
       return Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',bytes)));
     });
     assert.equal(Buffer.from(digest).toString('hex'),hash(text));
     current=await new SignJWT({type:'app',iss:issuer,aud:[audience],sub:'two',email:members[1].email})
       .setProtectedHeader({alg:'RS256',kid:'test'}).setIssuedAt().setExpirationTime('20m').sign(privateKey);
     await page.evaluate(()=>window.dispatchEvent(new PageTransitionEvent('pageshow',{persisted:true})));
     await page.getByText(/workspace is locked/i).waitFor();
     assert.equal(await page.locator('textarea').count(),0);
     await page.reload();
     await page.locator('textarea').waitFor();
     assert.equal(await page.locator('textarea').inputValue(),'');
     assert.match(await account.innerText(),/^Second Reader · Researcher/);
     assert.equal(await page.getByText('Private fixture notebook',{exact:true}).count(),0);
     assert.equal(keyReads,2);
     await account.click();
     page.once('dialog',dialog=>dialog.accept());
     await page.getByText('Remember future chats').click();
     await saved.waitFor();
     assert.equal(keyReads,3);
     assert.equal(await page.getByText('Private fixture notebook',{exact:true}).count(),0);
     assert.equal(await page.evaluate(async()=> (await indexedDB.databases()).filter(x=>x.name?.startsWith('beedle-assistant-sealed-v1:')).length),2);
     const secondToken=current;
     await page.getByRole('button',{name:/Rename conversation/}).first().click();
     await page.getByLabel('Conversation name').fill('Second reader notebook');
     await page.getByText('Save name').click();
     await saved.waitFor();
     for (const [login,own,other] of [
       [token,'Private fixture notebook','Second reader notebook'],
       [secondToken,'Second reader notebook','Private fixture notebook']
     ]) {
       current=login;
       await page.goto(origin+'/case-assistant');
       await saved.waitFor();
       await page.getByText(own,{exact:true}).waitFor();
       assert.equal(await page.getByText(other,{exact:true}).count(),0);
       assert.equal(await page.locator('textarea').inputValue(),'');
     }
     assert.equal(keyReads,5);
     // Change the actual Chromium network state. The original page is still open.
     await page.locator('textarea').fill('Unsent offline fixture');
     await context.setOffline(true);
     await page.evaluate(()=>window.dispatchEvent(new Event('beedle:check-session')));
     const retry=page.getByRole('button',{name:'Check connection'});
     await retry.waitFor();
     assert.equal(await page.locator('textarea').isVisible(),false);
     assert.equal(await page.getByText('Second reader notebook',{exact:true}).isVisible(),false);
     current=token;
     await context.setOffline(false);
     await retry.click();
     await page.getByText(/workspace is locked/i).waitFor();
     assert.equal(await page.locator('textarea').count(),0);
     assert.equal(keyReads,5);
     await page.reload();
     await page.getByText('Private fixture notebook',{exact:true}).waitFor();
     assert.equal(await page.locator('textarea').inputValue(),'');
     assert.equal(await page.getByText('Second reader notebook',{exact:true}).count(),0);
     assert.equal(keyReads,6);
     // Exercise a fresh Access challenge on both saved tabs. Use this exact
     // browser context while both encrypted notebooks are still present.
     if(profile==='pilot'){
       assert.ok(browser.isConnected() && !page.isClosed());
       const copy=await context.newPage();
       copy.setDefaultTimeout(10000);
       copy.on('pageerror',error=>errors.push(error.name));
       await copy.goto(origin+'/case-assistant');
       await copy.getByText('Private fixture notebook',{exact:true}).waitFor();
       await copy.locator('textarea').fill('Unsent removal fixture');
       const before=keyReads;
       assert.ok(before>6);
       removed=token;
       for(const tab of [page,copy]){
         await tab.evaluate(()=>window.dispatchEvent(new Event('beedle:check-session')));
         await tab.getByText(/workspace is locked/i).waitFor();
         assert.equal(await tab.locator('textarea').count(),0);
         assert.doesNotMatch(await tab.locator('body').innerText(),/Private fixture notebook|Unsent removal fixture/);
       }
       assert.ok(challenged.filter(([,p])=>p==='/gateway/v1/session').length>=2);
       for(const [path,method] of [['/case-assistant','GET'],['/gateway/v1/source/one','GET'],['/gateway/v1/history-key','POST']]){
         const response=await page.evaluate(async ([path,method])=>{
           const r=await fetch(path,{method,redirect:'manual',cache:'no-store'});
           return [r.type,r.status,(await r.arrayBuffer()).byteLength];
         },[path,method]);
         assert.deepEqual(response,['opaqueredirect',0,0]);
         assert.ok(challenged.some(([m,p])=>m===method&&p===path));
       }
       assert.equal(keyReads,before);
       current=secondToken;
       await page.reload();
       await page.getByText('Second reader notebook',{exact:true}).waitFor();
       assert.equal(await page.locator('textarea').inputValue(),'');
       assert.equal(await page.getByText('Private fixture notebook',{exact:true}).count(),0);
       assert.equal(keyReads,before+1);
       assert.equal(await copy.locator('textarea').count(),0);
       await copy.close();
       browserTest.diagnostic('Access redirect locked both tabs. Direct reads and key POST denied. Retained reader recovered.');
     }
     assert.deepEqual(failed,[]);
     assert.deepEqual(errors,[]);
     assert.deepEqual(external,[]);
   } finally {await browser.close();}
 });
 if(pins)await t.test('switching and restoring a synthetic history root preserves the original derivation only on restore',async()=>{
   const [pages,member]=local.workers;
   async function checkKey(){
     const r=await mf.dispatchFetch(origin+'/gateway/v1/history-key',{method:'POST',headers:{
       'Cf-Access-Jwt-Assertion':token,Origin:origin,'Sec-Fetch-Site':'same-origin','X-Beedle-Workspace':'1',
       'X-Beedle-History':'device-v1','X-Beedle-Account':session.account,'Content-Type':'application/json'}});
     assert.equal(r.status,200);
     assert.match(r.headers.get('cache-control'),/no-store/);
     assert.equal(r.headers.get('cross-origin-resource-policy'),'same-origin');
     const bytes=new Uint8Array(await r.arrayBuffer());
     assert.equal(bytes.length,32);
     try{return hash(bytes);}finally{bytes.fill(0);}
   }
   const original=await checkKey();
   const replacement={...pages,bindings:{...pages.bindings,
     [production?'WORKSPACE_PRODUCTION_HISTORY_SECRET':'WORKSPACE_PILOT_HISTORY_SECRET']:randomBytes(32).toString('hex')}};
   await mf.setOptions({...local,workers:[replacement,member]});
   assert.notEqual(await checkKey(),original);
   await mf.setOptions(local);
   assert.equal(await checkKey(),original);
 });
 if(pins)await t.test('a mixed deployment fails closed before returning a private result',async()=>{
   const [pages,member]=local.workers;
   for(const override of [{RELEASE_REVISION:'a'.repeat(40)},{WORKSPACE_CONFIG:bindings.WORKSPACE_CONFIG+' '},
     {CORPUS_PARTITIONS_JSON:'{}'},{APP_ENV:production?'preview':'production'}]){
     await mf.setOptions({...local,workers:[pages,{...member,bindings:{...member.bindings,...override}}]});
     const res=await request('/gateway/v1/dashboard');
     assert.equal(res.status,503);assert.match(res.headers.get('cache-control'),/no-store/);
     assert.doesNotMatch(await res.text(),/searchableDecisionCount/);
   }
   const old={...pages,serviceBindings:{WORKSPACE_API:()=>MFResponse.json({unexpected:true})}};
   await mf.setOptions({...local,workers:[old,member]});
   const denied=await request('/gateway/v1/dashboard');
   assert.equal(denied.status,503);assert.doesNotMatch(await denied.text(),/unexpected/);
   for(const override of [{WORKSPACE_CONFIG:bindings.WORKSPACE_CONFIG+' '},
     {WORKSPACE_HISTORY_SECRET:randomBytes(32).toString('hex')},
     {[production?'WORKSPACE_PRODUCTION_HISTORY_SECRET':'WORKSPACE_PILOT_HISTORY_SECRET']:''}]){
     await mf.setOptions({...local,workers:[{...pages,bindings:{...pages.bindings,...override}},member]});
     assert.equal((await request('/gateway/v1/session')).status,503);
   }
 });
 if(pins)await t.test('remove a reader, close and restore the protected pair without restoring the revoked grant',async recoveryTest=>{
   const [pages,member]=local.workers;
   const retained=await new SignJWT({type:'app',iss:issuer,aud:[audience],sub:'two',email:members[1].email})
     .setProtectedHeader({alg:'RS256',kid:'test'}).setIssuedAt().setExpirationTime('20m').sign(privateKey);
   const read=path=>mf.dispatchFetch(origin+path,{headers:{'Cf-Access-Jwt-Assertion':retained}});
   const closedDir=mkdtempSync(join(scratch,'maintenance-'));
   writeClosedPackage(closedDir);
   const closed={...shared,name:'pages',modules:true,modulesRoot:closedDir,scriptPath:join(closedDir,'_worker.js')};
   // Model an offboarding change in both independent configurations. The
   // pilot always has exactly two synthetic readers. Production can shrink.
   const config=JSON.parse(bindings.WORKSPACE_CONFIG);
   config.members.shift();
   if(pilot)config.members.push({name:'Fresh',subject:'new',email:'fresh@example.org'});
   const raw=JSON.stringify(config);
   function fromDisk(base,rev){
     const built={dir:join(base,'pages'),worker:join(base,'pages/_worker.js')};
     return [{...pages,modulesRoot:built.worker,modules:pages.modules.map(m=>({...m,path:join(built.worker,m.path.slice(worker.length+1))})),
       assets:{...pages.assets,directory:built.dir},bindings:{...pages.bindings,WORKSPACE_CONFIG:raw}},
       {...member,modulesRoot:base,scriptPath:join(base,'member.mjs'),
         bindings:{...member.bindings,WORKSPACE_CONFIG:raw,RELEASE_REVISION:rev}}];
   }
   async function pair(rev){
     const base=join(scratch,'pair-'+rev[0]);
     const built=await assemble(base,production?productionStatic:undefined,{...pins,revision:rev,roster:digest(raw)});
     return {base,rev,digest:fingerprint(built.hashes),workers:fromDisk(base,rev)};
   }
   const prior=await pair('b'.repeat(40)),next=await pair('c'.repeat(40));
   const fallback=prior.workers,candidate=next.workers;
   const restored=join(scratch,'restored');
   assert.equal(existsSync(join(prior.base,'pages/_worker.js/nop-build-log.json')),false);
   const archive=packPrivateArchive(prior.base,prior.digest);
   const claim={bytes:archive.length,sha256:hash(archive),artifact:prior.digest};
   assert.throws(()=>restorePrivateArchive(archive,restored,{...claim,artifact:next.digest}));
   assert.equal(existsSync(restored),false);
   const apply=workers=>mf.setOptions({...local,workers});
   const verify=async rev=>{
     for(const path of ['/','/gateway/v1/session','/gateway/v1/dashboard','/gateway/v1/source/one',asset,'/uploads']){
       const denied=await request(path);
       assert.equal(denied.status,401,path);
       assert.match(denied.headers.get('cache-control'),/no-store/);
     }
     const staleKey=await mf.dispatchFetch(origin+'/gateway/v1/history-key',{method:'POST',headers:{
       'Cf-Access-Jwt-Assertion':token,Origin:origin,'Sec-Fetch-Site':'same-origin','X-Beedle-Workspace':'1',
       'X-Beedle-History':'device-v1','X-Beedle-Account':session.account,'Content-Type':'application/json'}});
     assert.equal(staleKey.status,401);
     const res=await read('/gateway/v1/dashboard');
     assert.equal(res.status,200);
     assert.equal(res.headers.get('x-beedle-private-revision'),rev);
     assert.equal((await res.json()).searchableDecisionCount,published);
     assert.equal((await read('/uploads')).status,403);
     assert.equal((await read('/gateway/v1/source/hidden')).status,404);
     assert.equal(hash(new Uint8Array(await (await read('/gateway/v1/source/one')).arrayBuffer())),hash(text));
   };
   if(production)await recoveryTest.test('first private installation starts without an API and closes on any interrupted transition', async first=>{
     const {ip,d1Persist,r2Persist}=local;
     const bindings=fallback[1].bindings;
     const corpus=fingerprint([fixture.databases.map(d=>d.binding),fixture.partitionManifest,fixture.collectionInventory]);
     const plan={
       mf, options:{ip,d1Persist,r2Persist}, closed, pair:fallback,
       expected:{target:'local-staging',revision:prior.rev,documents:published,archive:claim.sha256,
         artifact:prior.digest,size:archive.length,roster:digest(raw),corpus,
         history:digest(pages.bindings.WORKSPACE_PRODUCTION_HISTORY_SECRET)},
       recover:async()=>{
         const folder=join(mkdtempSync(join(scratch,'first-')),'restored');
         restorePrivateArchive(archive,folder,claim);
         return folder;
       },
       checkData:async()=>{
         let documents=0,sources=0;
         // Every synthetic row deliberately references the same fixture body.
         const copies=await mf.getR2Bucket('SOURCE_BUCKET','member');
         assert.equal(await (await copies.get('source/test.md')).text(),text);
         for(const [i,name] of fallback[1].d1Databases.entries()){
           const db=await mf.getD1Database(name,'member');
           const counted=await db.prepare("SELECT count(*) n,sum(source_r2_key='source/test.md') matches FROM documents WHERE searchable_at IS NOT NULL").first();
           assert.equal(counted.n,recoverySizes[i]);
           documents+=counted.n;
           sources+=counted.matches;
         }
         return {documents,sources,shards:fallback[1].d1Databases.length,
           matches:fingerprint([fallback[1].d1Databases,bindings.CORPUS_PARTITIONS_JSON,bindings.CORPUS_COLLECTION_INVENTORY])};
       },
       checkPair:async()=>{
         const path='/gateway/v1/dashboard', response=await read(path);
         assert.equal(response.status,200);
         return {documents:(await response.json()).searchableDecisionCount,
           revision:response.headers.get('x-beedle-private-revision'),
           unsigned:(await request(path,false)).status,revoked:(await request(path)).status,
           researcherUpload:(await read('/uploads')).status};
       }
     };
     await assert.rejects(rehearseFirstInstall({...plan,options:{...plan.options,ip:'0.0.0.0'}}), /local target/);
     await assert.rejects(rehearseFirstInstall({...plan,expected:{...plan.expected,target:'production'}}), /local target/);
     const stops=[
       ['modified package',{expected:{...plan.expected,archive:'0'.repeat(64)}},/retained bytes/],
       ['wrong history root',{expected:{...plan.expected,history:'0'.repeat(64)}},/identity pins/],
       ['original reused as backup',{recover:async()=>prior.base},/independent readback/],
       ['API interrupted',{checkData:async()=>{throw Error('fixture interruption');}},/fixture interruption/],
       ['partial storage',{checkData:async()=>({...await plan.checkData(),sources:published-1})},/corpus readback/],
       ['revoked user unexpectedly admitted',{checkPair:async()=>({...await plan.checkPair(),revoked:200})},/served pair/],
       ['lost Pages acknowledgement',{checkPair:async()=>{throw Error('fixture lost acknowledgement');}},/fixture lost acknowledgement/]
     ];
     for(const [name,overrides,pattern] of stops)await first.test(name,async()=>{
       await assert.rejects(rehearseFirstInstall({...plan,...overrides}),e=>
         e.message==='First installation held in maintenance' && pattern.test(e.cause?.message));
       const denial=await read('/gateway/v1/session');
       assert.equal(denial.status,403);
       assert.equal(await denial.text(),'Workspace temporarily closed.');
     });
     const result=await rehearseFirstInstall(plan);
     assert.deepEqual(result,{localOnly:true,maintenanceChecks:22,
       steps:['closed-without-member','restored-package','member-behind-maintenance','verified-data','verified-protected-baseline']});
     await verify(prior.rev);
   });
   await apply([closed,member]);
   assert.equal((await read('/gateway/v1/session')).status,403);
   await apply(fallback);
   await verify('b'.repeat(40));
   await apply(candidate);
   await verify('c'.repeat(40));
   await apply([candidate[0],fallback[1]]);
   assert.equal((await read('/gateway/v1/dashboard')).status,503);
   await apply([closed,candidate[1]]);
   for(const path of ['/','/gateway/v1/session','/gateway/v1/source/one','/uploads']){
     const denied=await read(path);
     assert.equal(denied.status,403);assert.match(denied.headers.get('cache-control'),/no-store/);
   }
   // Restore from an independently checked copy after the original build is gone.
   rmSync(prior.base,{recursive:true});
   restorePrivateArchive(archive,restored,claim);
   const recovered=fromDisk(restored,prior.rev);
   await apply([closed,recovered[1]]);
   assert.equal((await read('/gateway/v1/dashboard')).status,403);
   await apply(recovered);
   await verify(prior.rev);
 });
 assert.deepEqual(refused,[]);
});

test('the private API keeps the operator research RPC separate from machine HTTP',async t=>{
  const dir=mkdtempSync(join(tmpdir(),'workspace-rpc-'));
  t.after(()=>rmSync(dir,{force:true,recursive:true}));
  const output=join(dir,'workspace');
  await assemble(output);
  const {createPartitionFixture}=await import('./helpers/corpus-partitions.mjs');
  const fixture=await createPartitionFixture();
  t.after(()=>fixture.close());
  const manifest=JSON.parse(fixture.env.CORPUS_PARTITIONS_JSON);
  const doc=fixture.ids[16];
  const shared={modules:true,compatibilityDate:'2026-03-01',compatibilityFlags:['nodejs_compat'],
    outboundService:()=>new MFResponse('Denied',{status:403})};
  const apiOrigin='https://beedle-api-preview.clifton23.workers.dev';
  const mf=new Miniflare({ip:'127.0.0.1',workers:[
    {...shared,name:'portal',serviceBindings:{ASSISTANT_RESEARCH:{name:'probe',entrypoint:'AssistantResearch'},DIRECT:'probe'},
      script:`export default {fetch(r,e){
        if (r.url.endsWith('/direct')) return e.DIRECT.fetch('${apiOrigin}/source/${doc}');
        if (r.url.endsWith('/chat')) return e.ASSISTANT_RESEARCH.chat('production',{},()=>{throw Error('unexpected model');});
        return e.ASSISTANT_RESEARCH.decision(r.url.endsWith('/wrong')?'production':'preview','${doc}',true);
      }}`},
    {...shared,name:'probe',script:readFileSync(join(output,'machine.mjs'),'utf8'),
      bindings:{APP_ENV:'preview',DEPLOYMENT_READY:'true',VECTOR_NAMESPACE:'beedle-docs-preview',
        SOURCE_PROXY_BASE_URL:apiOrigin,CORPUS_PARTITIONS_JSON:fixture.env.CORPUS_PARTITIONS_JSON},
      d1Databases:manifest.partitions.map(part=>part.binding),r2Buckets:['SOURCE_BUCKET']}
  ]});
  t.after(()=>mf.dispose());
  const source=await mf.getR2Bucket('SOURCE_BUCKET','probe');
  await source.put('source/test.md','The verified preview original.');
  let selected;
  for(const part of manifest.partitions){
    const db=await mf.getD1Database(part.binding,'probe');
    await db.exec('CREATE TABLE vector_lifecycle_epoch(singleton INTEGER,revision INTEGER);\nINSERT INTO vector_lifecycle_epoch VALUES(1,'+part.revision+');');
    if(part.index===16) selected=db;
  }
  await selected.exec([
    'CREATE TABLE documents (id TEXT PRIMARY KEY,title TEXT,citation TEXT,file_type TEXT,source_r2_key TEXT,ingestion_state TEXT,ingestion_completed_at INTEGER,expected_chunk_count INTEGER,rejected_at INTEGER,searchable_at INTEGER,document_revision INTEGER,published_revision INTEGER);',
    'CREATE TABLE document_source_revisions (document_id TEXT,record_id TEXT,source_revision INTEGER);',
    'CREATE TABLE source_records (record_id TEXT,published_source_revision INTEGER);'
  ].join('\n'));
  await selected.prepare("INSERT INTO documents VALUES (?,'One','A1','decision_docx','source/test.md','ready',1,1,NULL,1,1,1)").bind(doc).run();
  const request=path=>mf.dispatchFetch('https://portal.example.org/'+path);
  for(const [path,status] of [['direct',401],['wrong',403],['chat',403],['preview',200]]){
    const r=await request(path);
    assert.equal(r.status,status,path);
    const body=await r.text();
    if(status===200)assert.equal(body,'The verified preview original.');
    else assert.ok(!body.includes('verified preview original'));
  }
  await selected.exec('UPDATE documents SET searchable_at=NULL;');
  const held=await request('preview');
  assert.equal(held.status,404);
  assert.ok(!(await held.text()).includes('verified preview original'));
});
