import test from 'node:test';
import assert from 'node:assert/strict';
import {existsSync, linkSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync,
  symlinkSync, writeFileSync} from 'node:fs';
import {join,dirname} from 'node:path';
import {tmpdir} from 'node:os';
import {fingerprint,sha} from '../scripts/lib/private-workspace-release.mjs';
import {copyPrivatePackage} from '../scripts/lib/private-workspace-archive.mjs';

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
