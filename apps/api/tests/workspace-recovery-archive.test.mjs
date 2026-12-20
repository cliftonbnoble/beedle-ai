import test from 'node:test';
import assert from 'node:assert/strict';
import {existsSync, linkSync, lstatSync, readdirSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync,
  symlinkSync, writeFileSync} from 'node:fs';
import {join,dirname} from 'node:path';
import {tmpdir} from 'node:os';
import {fingerprint,sha} from '../scripts/lib/private-workspace-release.mjs';
import {generateKeyPairSync,randomBytes,sign} from 'node:crypto';
import {EventEmitter} from 'node:events';
import {spawnSync} from 'node:child_process';
import {createRequire} from 'node:module';
import {copyPrivatePackage,packPrivateArchive,restorePrivateArchive,maxArchiveBytes} from '../scripts/lib/private-workspace-archive.mjs';
import {authorization,custody,exchange,grantMessage,inspectDeposit,recoverRetained,recoveryGate,
  recoveryScope,signingBytes} from '../scripts/lib/private-workspace-recovery.mjs';
import {privateLogSink} from '../scripts/deploy-private-workspace.mjs';

function fixture(t) {
  const root=mkdtempSync(join(tmpdir(),'beedle-recovery-'));
  t.after(()=>rmSync(root,{recursive:true,force:true}));
  const source=join(root,'source'),target=join(root,'archive');
  const hashes={};
  for(const name of ['member.mjs','pages/_headers','pages/_routes.json','pages/_worker.js/index.js',
    'pages/_worker.js/adapter.js','pages/_worker.js/access.js','pages/index.html','pages/search.html',
    'pages/case-assistant.html','pages/_next/static/chunks/app/decision/[documentId]/page.js']){
    mkdirSync(dirname(join(source,name)),{recursive:true});
    writeFileSync(join(source,name),name);
    hashes[name]=sha(name);
  }
  const index=join(source,'local-build.json');
  const save=()=>writeFileSync(index,JSON.stringify({version:1,hostedVerified:false,hashes}));
  save();
  return {source,target,hashes,save,expected:fingerprint(hashes),member:join(source,'member.mjs')};
}

test('a private archive round trips without carrying deployment settings or old input paths',t=>{
  const {source,target,expected,hashes}=fixture(t);
  assert.deepEqual(copyPrivatePackage(source,target,expected),{files:10,digest:expected});
  assert.equal(statSync(target).mode&0o077,0);
  for(const name of Object.keys(hashes)) {
    assert.equal(statSync(join(target,name)).mode&0o077,0);
    assert.equal(readFileSync(join(target,name),'utf8'),name);
  }
  assert.throws(()=>copyPrivatePackage(source,target,expected));
  assert.throws(()=>copyPrivatePackage(source,join(source,'nested'),expected));
});

for (const fault of ['missing','changed','new index','unlisted','symlink','hardlink','settings','outside','wrong receipt']) {
  test('archive rejects '+fault+' before creating a restore directory',t=>{
    const {source,target,hashes,member,save,expected}=fixture(t);
    let pin=expected;
    if(fault==='missing')rmSync(member);
    if(fault==='changed')writeFileSync(member,'different');
    if(fault==='new index'){
      writeFileSync(member,'replaced');hashes['member.mjs']=sha('replaced');save();
    }
    if(fault==='unlisted')writeFileSync(join(source,'pages/unexpected.js'),'extra');
    if(fault==='symlink'){
      const ext=join(dirname(source),'external');
      writeFileSync(ext,'member.mjs');rmSync(member);symlinkSync(ext,member);
    }
    if(fault==='hardlink')linkSync(member,join(dirname(source),'extra'));
    if(fault==='settings'){
      writeFileSync(join(source,'pages/wrangler.json'),'settings');
      hashes['pages/wrangler.json']=sha('settings');save();pin=fingerprint(hashes);
    }
    if(fault==='outside'){
      hashes['../untrusted']=sha('external');save();pin=fingerprint(hashes);
    }
    if(fault==='wrong receipt')pin=sha('unrelated');
    assert.throws(()=>copyPrivatePackage(source,target,pin));
    assert.equal(existsSync(target),false);
  });
}

function grantFixture(t) {
  const {source,target,expected}=fixture(t);
  const {privateKey,publicKey}=generateKeyPairSync('ed25519');
  const key=publicKey.export({type:'spki',format:'der'}).toString('base64');
  const signature=claim=>sign(null,signingBytes(claim),privateKey).toString('base64');
  const review={target:'preview',revision:sha('test').slice(0,40),roster:sha('users'),documents:68,
    rollbackEvidence:sha('old-pair'),baselineWorker:'old'};
  const input={source,destination:target,artifact:expected,review,key,account:sha('example').slice(0,32),
    run:'512',bucket:'synthetic-archive'};
  const scope=recoveryScope(input);
  const date=new Date(Date.now()-10000).toISOString().replace(/[-:]|\.\d{3}/g,'');
  const url=op=>{
    const fields=new URLSearchParams({
      'X-Amz-Algorithm':'AWS4-HMAC-SHA256',
      'X-Amz-Credential':sha('id').slice(0,32)+'/'+date.slice(0,8)+'/auto/s3/aws4_request',
      'X-Amz-Date':date,'X-Amz-Expires':'900','X-Amz-Signature':sha(op),
      'X-Amz-SignedHeaders':op==='put'?'host;if-none-match':'host'
    });
    return 'https://'+scope.account+'.r2.cloudflarestorage.com/'+scope.bucket+'/'+scope.object+
      (op==='receipt'?'.receipt':'')+'?'+fields;
  };
  const grant={get:url('get'),put:url('put'),receipt:url('receipt')};
  grant.signature=signature(grantMessage(scope,grant).claim);
  return {input:{...input,grant},scope,signature};
}

test('an independent read, restore and signature allow offline recovery without a live grant',async t=>{
  const {input,signature}=grantFixture(t);
  const {artifact,source,destination,grant}=input;
  const body=packPrivateArchive(source,artifact);
  const expected={artifact,bytes:body.length,sha256:sha(body)};
  const claim=inspectDeposit(input,body,destination+'-review',expected);
  const proof={claim,signature:signature(claim),digest:fingerprint(claim)};
  const requests=[];
  const deposit=recoveryGate(input,async(url,data,limit)=>{
    requests.push([url,limit]);
    if(data){assert.ok(data.equals(body));return {status:200};}
    if(url===grant.get)return {status:200,data:Buffer.from(body)};
    return {status:200,data:Buffer.from(proof.signature)};
  });
  const result=await deposit();
  assert.deepEqual(requests,[[grant.put,0],[grant.get,maxArchiveBytes],[grant.receipt,88]]);
  assert.equal(result.digest,proof.digest);
  result.verify();
  await assert.rejects(deposit(),/repeated/);
  assert.equal(requests.length,3);
  writeFileSync(join(destination,'member.mjs'),'changed');
  assert.throws(result.verify);
  rmSync(source,{recursive:true});
  delete input.grant;
  for(const fault of [{digest:sha('other')},{signature:signature({...claim,bytes:0})},{claim:{...claim,extra:true}}])
    assert.throws(()=>recoverRetained(input,body,source,{...proof,...fault}));
  assert.throws(()=>recoverRetained({...input,run:'999'},body,source,proof));
  assert.throws(()=>recoverRetained(input,body.subarray(1),source,proof));
  assert.throws(()=>inspectDeposit(input,body,source,{...expected,sha256:sha('wrong')}));
  assert.equal(existsSync(source),false);
  assert.equal(recoverRetained(input,body,source,proof).digest,artifact);
  assert.ok(packPrivateArchive(source,artifact).equals(body));
  assert.throws(()=>recoverRetained(input,body,source,proof));
});

test('ambiguous acknowledgement permits one read and bounded polling of a separate receipt only',async t=>{
  const {input,signature,scope}=grantFixture(t);
  let stored,puts=0,gets=0,polls=0,waits=0;
  const original={...input.grant};
  const save=recoveryGate(input,async(url,data)=>{
    if(url===original.put){puts++;stored=Buffer.from(data);return {status:'unknown'};}
    if(url===original.get){gets++;return {status:200,data:stored};}
    assert.equal(url,original.receipt);
    if(++polls===1)return {status:404};
    return {status:200,data:Buffer.from(signature(custody(scope,input.artifact,stored)))};
  },async ms=>{assert.equal(ms,15000);waits++;});
  input.grant.get='changed';
  (await save()).verify();
  assert.deepEqual([puts,gets,polls,waits],[1,1,2,1]);
});

test('the independent grant binds storage, headers, method grants, entire review, target and run',t=>{
  const {input,scope,signature}=grantFixture(t);
  for(const alter of [
    x=>x.review.target='production',x=>x.review.roster=sha('different'),x=>x.review.documents++,
    x=>x.review.rollbackEvidence=sha('other'),x=>x.review.baselineWorker='different',
    x=>x.run='513',x=>x.key='bad',x=>x.grant.signature='bad',x=>x.grant.extra='not allowed',
    x=>x.grant.get=x.grant.get.replace(sha('get'),sha('new'))
  ]){
    const args=structuredClone(input);alter(args);assert.throws(()=>recoveryGate(args));
  }
  for(const [op,from,to] of [
    ['get','https:','http:'],['put',scope.account,sha('other').slice(0,32)],['get',scope.bucket,'other'],
    ['receipt','.receipt?','?'],['get','/pair?','/other?'],['put','%3Bif-none-match',''],
    ['receipt','Expires=900','Expires=3601'],['get','Expires=900','Expires=1'],
    ['get','?','?param=x&'],['get','?','?X-Amz-Expires=1&'],['put','?','#'],
    ['get','/pair?','/../pair?'],['receipt','auto','wrong']
  ]){
    const grant={...input.grant};
    grant[op]=grant[op].replace(from,to);
    grant.signature=signature(authorization(scope,grant));
    assert.throws(()=>recoveryGate({...input,grant}),/recovery/);
  }
});

for(const fault of ['conflict','server error','redirect','missing','truncated','overwritten','invalid receipt',
  'different signer','wrong receipt','no receipt','stale','transport','moved review']) {
  test('no second write or usable recovery directory on '+fault,async t=>{
    const {input,scope,signature}=grantFixture(t);
    let body,puts=0,gets=0,polls=0;
    const save=recoveryGate(input,async(url,data)=>{
      if(data){
        puts++;body=Buffer.from(data);
        if(fault==='conflict')return {status:412};
        if(fault==='server error')return {status:500};
        if(fault==='redirect')return {status:307};
        if(fault==='moved review')input.review.documents++;
        if(fault==='transport')throw Error(url);
        return {status:'unknown'};
      }
      if(url===input.grant.get){
        gets++;
        if(fault==='missing')return {status:404};
        if(fault==='truncated')return {status:200,data:body.subarray(2)};
        if(fault==='overwritten')body[body.length-1]^=1;
        return {status:200,data:body};
      }
      polls++;
      if(fault==='no receipt')return {status:404};
      if(fault==='invalid receipt')return {status:200,data:Buffer.alloc(89)};
      const claim=custody(scope,input.artifact,body);
      if(fault==='wrong receipt')claim.artifact=sha('changed');
      if(fault==='stale')claim.scope={...scope,object:'other'};
      const signer=fault==='different signer'?grantFixture(t).signature:signature;
      return {status:200,data:Buffer.from(signer(claim))};
    },async()=>{});
    await assert.rejects(save(),{message:'Private workspace hold at recovery deposit or verification'});
    await assert.rejects(save(),/repeated/);
    assert.equal(puts,1);
    assert.equal(gets,['conflict','server error','redirect','transport','moved review'].includes(fault)?0:1);
    assert.equal(polls,fault==='no receipt'?24:['invalid receipt','different signer','wrong receipt','stale'].includes(fault)?1:0);
    assert.equal(existsSync(input.destination),false);
  });
}

test('a new archive rejects extra diagnostics, settings, unsafe paths, duplicate entries and noncanonical frames',t=>{
  const {source,target,expected,hashes,save}=fixture(t);
  const bytes=packPrivateArchive(source,expected);
  for(const name of ['pages/_worker.js/nop-build-log.json','pages/roster.html','pages/_worker.js/config.js',
    'pages/_next/static/chunks/credentials.js','pages/settings.json','machine.mjs']){
    const file=join(source,name);
    writeFileSync(file,'extra');hashes[name]=sha('extra');save();
    assert.throws(()=>packPrivateArchive(source,fingerprint(hashes)));
    rmSync(file);delete hashes[name];save();
  }
  const offset=4+bytes.readUInt32BE();
  for(const edit of [h=>h.files.reverse(),h=>h.files.push(h.files[0]),h=>h.files[0][0]='../outside',
    h=>h.files[1][0]='pages/../../outside',h=>h.files[0][1]=-1,h=>h.files[0][1]++,h=>h.unknown=true]){
    const header=JSON.parse(bytes.subarray(4,offset));edit(header);
    const encoded=Buffer.from(JSON.stringify(header)),size=Buffer.alloc(4);size.writeUInt32BE(encoded.length);
    const data=Buffer.concat([size,encoded,bytes.subarray(offset)]);
    assert.throws(()=>restorePrivateArchive(data,target,{bytes:data.length,sha256:sha(data),artifact:expected}));
    assert.equal(existsSync(target),false);
  }
});

test('HTTPS transport sends a create-only body and separates lost acknowledgements from HTTP failures',async()=>{
  const data=Buffer.from('test');
  function client(reply){
    return (url,options,respond)=>{
      assert.equal(options.method,'PUT');
      assert.deepEqual(options.headers,{'If-None-Match':'*','Content-Length':data.length});
      const req=new EventEmitter();
      req.end=buf=>{
        assert.equal(buf,data);
        req.writableFinished=reply!=='partial';
        if(typeof reply==='number')respond(Object.assign(new EventEmitter(),{statusCode:reply,destroy(){}}));
        req.emit('error',Error('sensitive connection detail'));
      };
      return req;
    };
  }
  for(const status of [200,412,500])assert.deepEqual(await exchange('fake',data,0,client(status)),{status});
  assert.deepEqual(await exchange('fake',data,0,client(null)),{status:'unknown'});
  await assert.rejects(exchange('fake',data,0,client('partial')),{message:'Private workspace hold at recovery transport'});
});

test('private Wrangler diagnostics leave no synthetic credential on disk',t=>{
  const cwd=mkdtempSync(join(tmpdir(),'beedle-cli-test-'));
  t.after(()=>rmSync(cwd,{recursive:true,force:true}));
  const sentinel=randomBytes(35).toString('hex');
  const sink=privateLogSink(cwd);
  assert.throws(()=>privateLogSink(cwd));
  const cli=createRequire(import.meta.url).resolve('wrangler');
  const result=spawnSync(process.execPath,[cli,'auth','token','--json'],{cwd,timeout:25000,stdio:['ignore','pipe','pipe'],
    env:{PATH:process.env.PATH,HOME:cwd,TMPDIR:cwd,WRANGLER_LOG_PATH:sink,WRANGLER_LOG_SANITIZE:'true',
      WRANGLER_SEND_METRICS:'false',CLOUDFLARE_API_TOKEN:sentinel,CLOUDFLARE_LOAD_DEV_VARS_FROM_DOT_ENV:'false',CI:'true'}});
  assert.equal(result.status,0);
  assert.ok(JSON.parse(result.stdout).token===sentinel && !result.stderr.includes(sentinel));
  for(const name of readdirSync(cwd,{recursive:true})){
    const path=join(cwd,name);
    if(lstatSync(path).isFile())assert.ok(!readFileSync(path).includes(sentinel));
  }
});

test('GET takes only a complete, bounded, unencoded whole object',async()=>{
  for(const fault of ['partial','aborted','oversize','range','encoded','absent','ok']){
    const client=(url,options,respond)=>{
      assert.equal(options.method,'GET');
      const req=new EventEmitter();
      req.end=()=>{
        const headers={'content-length':fault==='oversize'?'1024':'4'};
        if(fault==='range')headers['content-range']='bytes 0-3/8';
        if(fault==='encoded')headers['content-encoding']='gzip';
        if(fault==='absent')delete headers['content-length'];
        const res=Object.assign(new EventEmitter(),{statusCode:200,headers,complete:fault!=='aborted',destroy(){}});
        respond(res);
        res.emit('data',Buffer.from(fault==='partial'?'tes':'test'));
        res.emit(fault==='aborted'?'aborted':'end');
      };
      return req;
    };
    const response=exchange('fake',null,4,client);
    if(fault==='ok')assert.deepEqual((await response).data,Buffer.from('test'));
    else await assert.rejects(response,/recovery transport/);
  }
});
