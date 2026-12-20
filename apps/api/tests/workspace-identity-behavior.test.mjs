import test from 'node:test';
import assert from 'node:assert/strict';
import { SignJWT, generateKeyPair } from 'jose';
import { loadTs } from './helpers/load-ts.mjs';
const { resolveMember, readWorkspaceConfig, assertionHeader } = loadTs('src/workspace/identity.ts');
const {privateKey,publicKey} = await generateKeyPair('RS256');
const now = Math.floor(Date.now()/1000);
const settings = {issuer:'https://test-team.cloudflareaccess.com',origin:'https://private.beedle-ai.pages.dev',audience:'a'.repeat(64),
  members:[{name:'A',subject:'sub-a',email:'a@example.org',operator:false},{name:'B',subject:'sub-b',email:'b@example.org',operator:true}]};
const base = {iss:settings.issuer,aud:[settings.audience],type:'app',sub:'sub-a',email:'a@example.org',iat:now,exp:now+1800};
const cfg = readWorkspaceConfig(JSON.stringify(settings));
async function identify(changes={},key=publicKey,config=cfg) {
  const jwt = await new SignJWT({...base,...changes}).setProtectedHeader({alg:'RS256',kid:'test'}).sign(privateKey);
  return resolveMember(new Request(config.origin,{headers:{[assertionHeader]:jwt}}),config,async()=>key);
}
test('approved issuer, subject and email yield a stable opaque profile per preview',async()=>{
  const a=await identify(),b=await identify({email:'B@example.org',sub:'sub-b'});
  assert.match(a.account,/^[0-9a-f]{64}$/);assert.equal(a.name,'A');assert.equal(b.operator,true);
  assert.equal((await identify({operator:true})).operator,false);
  assert.equal((await identify()).account,a.account);
  assert.notEqual(a.account,b.account);
  assert.notEqual(a.account,(await identify({},publicKey,{...cfg,origin:'https://other.beedle-ai.pages.dev'})).account);
  assert.deepEqual(Object.keys(a).sort(),['account','expiresAt','name','operator']);
});
test('invalid, stale, machine, revoked and misdirected assertions fail closed',async()=>{
  for (const patch of [{sub:'sub-b'},{email:'not-invited@example.org'},{sub:''},{email:undefined},{iat:undefined},
    {iss:'https://other.cloudflareaccess.com'},{aud:['b'.repeat(64)]},{exp:now-10},{exp:undefined},{nbf:now+30},
    {exp:now+28801},{type:'service_token'},{common_name:'service'}]) assert.equal(await identify(patch),null);
  assert.equal(await identify({},(await generateKeyPair('RS256')).publicKey),null);
  assert.equal(await identify({},publicKey,{...cfg,members:cfg.members.slice(1)}),null);
  for(const headers of [{},{cookie:'CF_Authorization=ignored','Cf-Access-Authenticated-User-Email':base.email},{[assertionHeader]:'x,y'}])
    assert.equal(await resolveMember(new Request(settings.origin,{headers}),cfg),null);
});
test('config refuses production origins, arbitrary key sources, duplicate grants and empty rosters',()=>{
  for(const patch of [{issuer:'https://example.org'},{origin:'https://beedle-ai.pages.dev'},{members:[]},
    {members:[...settings.members,settings.members[0]]},{audience:''},{allowEveryone:true}]){
    assert.throws(()=>readWorkspaceConfig(JSON.stringify({...settings,...patch})),/^Error: Invalid workspace configuration$/);
  }
});

test('dedicated owner alias defaults to one researcher and refuses operators and neighboring hosts',async()=>{
  const local={...settings,origin:'https://owner.beedle-owner-pilot.pages.dev',members:[settings.members[0]]};
  const validated=readWorkspaceConfig(JSON.stringify(local));
  assert.equal((await identify({},publicKey,validated)).name,'A');
  assert.equal(await identify({sub:'sub-b',email:'b@example.org'},publicKey,validated),null);
  for (const change of [{members:[settings.members[1]]},{members:settings.members},
     {members:settings.members.map(m=>({...m,operator:false}))},
     {origin:'https://other.beedle-owner-pilot.pages.dev'},{origin:'https://beedle-owner-pilot.pages.dev'},
     {origin:local.origin+'.example.org'}])
    assert.throws(()=>readWorkspaceConfig(JSON.stringify({...local,...change})));
});

test('two-reader mode requires exactly two distinct researchers on the isolated pilot',async()=>{
  const members=settings.members.map(m=>({...m,operator:false}));
  const pair={...settings,origin:'https://owner.beedle-owner-pilot.pages.dev',pilotMode:'two-readers',members};
  const read=change=>readWorkspaceConfig(JSON.stringify({...pair,...change}));
  for (const change of [
    {origin:settings.origin},{pilotMode:'other'},{members:[members[0]]},
    {members:settings.members},{members:[{...members[0],operator:true},members[1]]},
    {members:[...members,{name:'C',subject:'sub-c',email:'c@example.org'}]},
    {members:[members[0],{...members[1],subject:' sub-a '}]},
    {members:[members[0],{...members[1],email:'A@example.org'}]}
  ]) assert.throws(()=>read(change),/Invalid workspace configuration/);
  const both=read({});
  const owner=read({pilotMode:undefined,members:[members[0]]});
  const a=await identify({},publicKey,both);
  const b=await identify({email:'B@example.org',sub:'sub-b',operator:true},publicKey,both);
  assert.equal(a.account,(await identify({},publicKey,owner)).account);
  assert.notEqual(a.account,b.account);
  assert.equal(a.operator,false);
  assert.equal(b.operator,false);
  for(const swapped of [{email:'b@example.org'},{sub:'sub-b'}])
    assert.equal(await identify(swapped,publicKey,both),null);
  assert.equal(await identify({email:'b@example.org',sub:'sub-b'},publicKey,owner),null);
});
