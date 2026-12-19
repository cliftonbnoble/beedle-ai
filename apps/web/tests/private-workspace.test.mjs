import test from 'node:test';
import assert from 'node:assert/strict';
import {loadTs} from './support/load-ts.mjs';

process.env.NEXT_PUBLIC_PRIVATE_WORKSPACE='enabled';
process.env.NEXT_PUBLIC_APP_ENV='preview';
process.env.NEXT_PUBLIC_API_BASE_URL='https://beedle-api-preview.clifton23.workers.dev';
process.env.NEXT_PUBLIC_CORPUS_POLICY='unreviewed-provisional-v1';
const {resolvePrivateWorkspace}=loadTs('src/lib/deployment.ts');
const {originalHref,workspaceFetch,setWorkspaceUser,withSessionConfirmation,expiredEvent}=loadTs('src/lib/workspace-session.ts');
test('the workspace flag cannot point at a public, write-enabled, or portal build',()=>{
 const valid=['enabled','preview',process.env.NEXT_PUBLIC_API_BASE_URL,process.env.NEXT_PUBLIC_CORPUS_POLICY,false];
 assert.equal(resolvePrivateWorkspace(...valid),true);
 for(const [i,value] of ['yes','production','https://other.invalid','',true].entries()) {
   const args=valid.slice();args[i]=value;
   assert.throws(()=>resolvePrivateWorkspace(...args));
 }
 assert.equal(resolvePrivateWorkspace(),false);
});
test('only the explicit private production flag and exact same-origin target work together',()=>{
 const valid=['protected-v1','production','https://beedle-ai.pages.dev','unreviewed-provisional-v1',false];
 assert.equal(resolvePrivateWorkspace(...valid),true);
 for(const [i,value] of ['enabled','preview','https://beedle-api.clifton23.workers.dev','',true].entries()){
   const args=valid.slice();args[i]=value;
   assert.throws(()=>resolvePrivateWorkspace(...args));
 }
});
test('private original links depend on document ID, never on a persisted host',()=>{
 assert.equal(originalHref('doc-2','https://stale.invalid/source/other'),'/gateway/v1/source/doc-2');
 assert.equal(originalHref('../escape','https://stale.invalid'),undefined);
 assert.equal(originalHref('doc-2'),undefined);
});
test('a reply resolving after account switch cannot reach its caller',async t=>{
 const member={account:'a'.repeat(64),operator:false,expiresAt:Date.now()+60000,name:'A'};
 setWorkspaceUser(member);
 let resolve;
 const mocked=t.mock.method(globalThis,'fetch',()=>new Promise(r=>{resolve=r;}));
 const pending=workspaceFetch('/api/assistant/chat',{method:'POST'});
 setWorkspaceUser({...member,account:'b'.repeat(64)});
 resolve(Response.json({}));
 await assert.rejects(pending,/Session changed/);
 assert.equal(mocked.mock.calls[0].arguments[1].signal.aborted,true);
 setWorkspaceUser();
 await assert.rejects(workspaceFetch('/search',{}),/session ended/i);
 assert.equal(mocked.mock.callCount(),1);
});

function sessionCheck(t) {
 const reader={account:'a'.repeat(64),operator:false,name:'Reader',expiresAt:Date.now()+60000,deviceHistory:false};
 const prior=globalThis.window;
 const locks=[];
 globalThis.window=new EventTarget();
 window.addEventListener(expiredEvent,()=>locks.push(true));
 t.after(()=>{
   setWorkspaceUser();
   if(prior===undefined)delete globalThis.window;
   else globalThis.window=prior;
 });
 setWorkspaceUser(reader);
 return {reader,locks};
}

test('confirmation reads only the session, after the payload, without replay or sensitive headers',async t=>{
 const {reader,locks}=sessionCheck(t);
 const order=[];
 t.mock.method(globalThis,'fetch',async(url,init)=>{
   order.push('session');
   assert.equal(url,'/gateway/v1/session');
   assert.equal(init.headers,undefined);
   assert.equal(init.body,undefined);
   assert.equal(init.cache,'no-store');
   assert.equal(init.redirect,'manual');
   return Response.json(reader);
 });
 const payload=await withSessionConfirmation(async()=>{order.push('read');return 'fixture';});
 assert.equal(payload,'fixture');
 assert.deepEqual(order,['read','session']);
 assert.deepEqual(locks,[]);
});

test('a changed account, role, redirect or unavailable session withholds a completed reply',async t=>{
 const {reader,locks}=sessionCheck(t);
 const replies=[Response.json({...reader,account:'b'.repeat(64)}),Response.json({...reader,operator:true}),
   new Response(null,{status:302}),new Response(null,{status:503})];
 t.mock.method(globalThis,'fetch',async()=>replies.shift());
 let reads=0;
 for(let i=0;i<4;i++){
   await assert.rejects(withSessionConfirmation(async()=>{reads++;return 'private';}),/confirm access/i);
   assert.equal(locks.length,i+1);
 }
 assert.equal(reads,4);
 assert.equal(replies.length,0);
});

test('a stale confirmation cannot lock a successor session or return the old result',async t=>{
 const {reader,locks}=sessionCheck(t);
 const started=Promise.withResolvers(), reply=Promise.withResolvers();
 t.mock.method(globalThis,'fetch',async()=>{started.resolve();return reply.promise;});
 const pending=withSessionConfirmation(async()=>'old');
 await started.promise;
 setWorkspaceUser({...reader,account:'b'.repeat(64)});
 reply.resolve(Response.json(reader));
 await assert.rejects(pending,/confirm access/i);
 assert.deepEqual(locks,[]);
});
