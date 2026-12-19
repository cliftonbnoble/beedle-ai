import assert from 'node:assert/strict';
import {test} from 'node:test';
import {spawnSync} from 'node:child_process';
import {mkdtempSync,rmSync,symlinkSync,writeFileSync,chmodSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
const program=fileURLToPath(new URL('../scripts/check-workspace-pilot.mjs',import.meta.url));

const issuer='https://fixture.cloudflareaccess.com';
const audience='d'.repeat(64), origin='https://pilot.beedle-ai.pages.dev';
const staff={name:'Staff',email:'staff@example.org',subject:'member-one',operator:true};
const roster={issuer,audience,origin,members:[staff,{name:'Member',email:'user@example.org',subject:'member-two'}]};
const portal={issuer,memberOrigin:origin,audience:'a'.repeat(64),memberAudience:audience,operator:{...staff,subject:'portal-one'}};
const machine={issuer,audience:'b'.repeat(64),memberAudience:audience,clientId:'c'.repeat(32)+'.access'};

function files(t) {
  const dir=mkdtempSync(join(tmpdir(),'synthetic-workspace-'));
  t.after(()=>rmSync(dir,{recursive:true,force:true}));
  return [roster,roster,portal,machine].map((row,i)=>{
    const file=join(dir,String(i));
    writeFileSync(file,JSON.stringify(row),{mode:0o600});
    return file;
  });
}
function run(input) {
  return spawnSync(process.execPath,['--experimental-strip-types',program,...input],{encoding:'utf8'});
}
function refused(input) {
  const result=run(input);
  assert.equal(result.status,1);
  assert.equal(result.stdout,'');
  assert.match(result.stderr,/Check private file permissions/);
  for(const text of [...input,issuer,origin,audience,machine.clientId,staff.email,staff.subject,'distinctive-secret'])
    assert.ok(!result.stderr.includes(text));
}

test('preflight uses the active schemas and discloses counts only',t=>{
  const r=run(files(t));
  assert.equal(r.status,0);
  assert.deepEqual(JSON.parse(r.stdout),{settingsAgree:true,members:2,hostedVerified:false});
});
test('preflight declines mismatched preview settings, grants, audiences and unexpected secrets',t=>{
  for(const [index,row] of [
    [1,{...roster,members:roster.members.slice(1)}],
    [2,{...portal,memberOrigin:'https://other.beedle-ai.pages.dev'}],
    [2,{...portal,operator:{...staff,email:'other@example.org'}}],
    [2,{...portal,audience:machine.audience}],
    [3,{...machine,issuer:'https://other.cloudflareaccess.com'}],
    [3,{...machine,memberAudience:'9'.repeat(64)}],
    [3,{...machine,clientSecret:'distinctive-secret'}]
  ]){
    const input=files(t);
    writeFileSync(input[index],JSON.stringify(row));
    refused(input);
  }
});
test('preflight requires private, regular settings files',t=>{
  const paths=files(t);
  refused(paths.slice(1));
  refused([paths[0],paths[0],...paths.slice(2)]);
  symlinkSync(paths[0],paths[0]+'.link');
  refused([paths[0]+'.link',...paths.slice(1)]);
  chmodSync(paths[0],0o644);
  refused(paths);
});

test('two-reader preflight compares both deployments to two separate signed-in identities',t=>{
  const [pages,bound,first,second]=files(t);
  const one={...roster,origin:'https://owner.beedle-owner-pilot.pages.dev',members:[roster.members[1]]};
  const two={...one,members:[{...staff,operator:false}]};
  const pair={...one,pilotMode:'two-readers',members:[...one.members,...two.members]};
  const args=['--two-readers',pages,bound,first,second];
  const write=(path,value)=>writeFileSync(path,JSON.stringify(value));
  for (const p of [pages,bound]) write(p,pair);
  write(first,one);write(second,two);
  const ok=run(args);
  assert.equal(ok.status,0);
  assert.deepEqual(JSON.parse(ok.stdout),{settingsAgree:true,members:2,mode:'two-readers',fullPilot:false,hostedVerified:false});
  refused(['--single-reader',pages,bound,first]);
  refused(args.slice(1));
  refused(args.slice(0,-1));
  refused([...args.slice(0,-1),first]);
  refused(['--two-readers',pages,bound,second,first]);
  for(const [path,value,restore] of [
    [first,two,one],[second,one,two],[second,pair,two],
    [second,{...two,audience:machine.audience},two],
    [second,{...two,members:[{...two.members[0],subject:'wrong'}]},two],
    [bound,{...pair,members:pair.members.toReversed()},pair],
    [pages,{...pair,members:[one.members[0],staff]},pair]
  ]) {
    write(path,value);refused(args);write(path,restore);
  }
  for (const p of [pages,bound]) write(p,{...pair,origin,pilotMode:undefined});
  write(first,{...one,origin});write(second,{...two,origin});
  refused(args);
});

test('single-reader preflight is distinct from the complete pilot and grants no upload or machine role',t=>{
  const [pages,bound,invitation]=files(t);
  const one={...roster,members:[roster.members[1]]};
  const write=(path,value)=>writeFileSync(path,JSON.stringify(value));
  for(const p of [pages,bound,invitation]) write(p,one);
  const args=['--single-reader',pages,bound,invitation];
  const ok=run(args);
  assert.equal(ok.status,0);
  assert.deepEqual(JSON.parse(ok.stdout),{settingsAgree:true,members:1,mode:'reader-only',fullPilot:false,hostedVerified:false});
  refused([pages,bound,invitation]);
  refused([...args,pages]);
  refused(['--single-reader',pages,pages,pages]);
  for(const other of [
    {...one,audience:machine.audience},{...one,issuer:'https://other.cloudflareaccess.com'},
    {...one,origin:'https://another.beedle-ai.pages.dev'},
    {...one,members:[{...one.members[0],email:'other@example.org'}]},
    {...one,members:[{...one.members[0],subject:'other'}]},
    {...one,clientSecret:'distinctive-secret'}
  ]) {
    write(invitation,other);refused(args);write(invitation,one);
    write(bound,other);refused(args);write(bound,one);
  }
  for(const other of [roster,{...one,members:[staff]},{...one,members:[]},
      {...one,origin:'https://beedle-ai.pages.dev'}]) {
    for(const p of [pages,bound,invitation]) write(p,other);
    refused(args);
  }
});
