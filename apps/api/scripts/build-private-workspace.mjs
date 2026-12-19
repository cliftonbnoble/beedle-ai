// Local build only. Default builds and workspaceTarget remain preview-only.
import { build } from 'esbuild';
import { cpSync, existsSync, lstatSync, mkdirSync, readFileSync, readdirSync, renameSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { createHash } from 'node:crypto';
import { readProtectedReleaseConfig } from './lib/protected-release-files.mjs';

const root=resolve(dirname(fileURLToPath(import.meta.url)),'..');
const staticDir=resolve(root,'../web/.vercel/output/static');
const read=p=>readFileSync(p,'utf8');
// Read the protected file directly. Never trust a caller-mutated Wrangler
// object, an environment default or a manually toggled readiness flag.
export function memberBudgets(rules, target='preview') {
  if(!['preview','production'].includes(target))throw Error('Unknown workspace budget');
  const base=target==='production'?'712903':'712904';
  const expected = new Map([
    ['SEARCH_RATE_LIMIT', [base+'001', 60]],
    ['LLM_RATE_LIMIT', [base+'003', 6]],
    ['REVIEW_READ_RATE_LIMIT', [base+'005', 180]]
  ]);
  const output = [];
  for (const {name, namespace_id, simple} of rules) {
    if (!expected.has(name)) continue;
    const [namespace, limit] = expected.get(name);
    if (namespace_id !== namespace || simple?.limit !== limit || simple?.period !== 60 ||
        output.some(r => r.name === name)) throw Error('Invalid preview member budget');
    output.push({name, namespace_id, simple:{limit, period:60}});
  }
  if (output.length !== expected.size) throw Error('Expected all member budgets');
  return output;
}

export function workspaceTarget(bindingsFile, verifiedPreviewMapSha256) {
  let config;
  try {
    if (typeof bindingsFile !== 'string' || !bindingsFile) throw Error();
    config = readProtectedReleaseConfig(bindingsFile);
  } catch {
    // Avoid including private file paths, JSON fragments or resource IDs.
    throw Error('Expected protected preview bindings');
  }
  const p=config.env.preview;
  if(p.name!=='beedle-api-preview' || p.vars.APP_ENV!=='preview' || p.vars.DEPLOYMENT_READY!=='true' ||
      p.d1_databases.length!==32 || p.r2_buckets.length!==1 ||
      p.services.length!==1 || p.services[0].binding!=='ASSISTANT_MODEL' || p.services[0].service!=='beedle-upload-staging')
    throw Error('A validated preview release configuration is required');
  const live=config.env.production;
  const ids=new Set(live.d1_databases.map(d=>d.database_id));
  if(p.d1_databases.some((d,i)=>!d.database_id || ids.has(d.database_id) ||
       d.binding!==(i===0?'DB':'CORPUS_DB_'+String(i).padStart(2,'0'))) ||
     new Set(p.d1_databases.map(d=>d.database_id)).size!==32 ||
     p.r2_buckets[0].binding!=='SOURCE_BUCKET' || !p.r2_buckets[0].bucket_name ||
     live.r2_buckets.some(b=>b.bucket_name===p.r2_buckets[0].bucket_name)) throw Error('Preview must have isolated storage');
  // Explicit allowlist. The live target, routes, public URLs, crons, queues,
  // dashboard secrets and all administrative bindings stay out of this Worker.
  // A v1 manifest does not embed D1 identities. Require the independent,
  // ordered physical-claim measurement, never a digest from the input file.
  if (JSON.parse(p.vars.CORPUS_PARTITIONS_JSON).version === 1) {
    const rows = p.d1_databases.map(d=>[d.binding,d.database_id]);
    if (createHash('sha256').update(JSON.stringify(rows)).digest('hex') !== verifiedPreviewMapSha256)
      throw Error('Preview does not match the independent database check');
  }
  const ratelimits=memberBudgets(p.ratelimits);
  return {name:'beedle-workspace-preview',main:'./member.mjs',workers_dev:false,preview_urls:false,
    compatibility_date:config.compatibility_date,compatibility_flags:config.compatibility_flags,
    vars:p.vars,services:p.services.map(({binding,service})=>({binding,service})),ratelimits,d1_databases:p.d1_databases.map(({database_id,database_name,binding})=>
      ({database_id,database_name,binding})),r2_buckets:p.r2_buckets.map(({binding,bucket_name})=>({binding,bucket_name})),observability:{enabled:false}};
}

function releaseDefines(pins){
  if(pins===undefined)return {};
  if(!pins||!['production','preview'].includes(pins.target)||!/^[0-9a-f]{40}$/.test(pins.revision)||
    ![pins.roster,pins.corpus,pins.audience].every(v=>typeof v==='string'&&/^[0-9a-f]{64}$/.test(v))||
    Object.keys(pins).sort().join(',')!=='audience,corpus,revision,roster,target') throw Error('Invalid private release pins');
  return {__BEEDLE_PRIVATE_RELEASE__:JSON.stringify(pins)};
}

export async function compileMember(entry = "worker", pins) {
  const result=await build({absWorkingDir:root,entryPoints:['src/workspace/'+entry+'.ts'],format:'esm',
    platform:'browser',target:'es2022',minify:true,external:['node:*','cloudflare:*'],bundle:true,write:false,define:releaseDefines(pins)});
  return result.outputFiles[0].text;
}

export async function assemble(output, input=staticDir, pins) {
  // Never patch the normal release directory, never reuse an older workspace build.
  const out=resolve(output);
  const define=releaseDefines(pins);
  const production=pins?.target==='production';
  const operator=production?'beedle-upload-operator':'beedle-upload-staging';
  const other=production?'beedle-upload-staging':'beedle-upload-operator';
  if (existsSync(out) || out.startsWith(input+'/')) throw Error('Choose a new, separate output directory');
  for(const page of ['index','search','case-assistant','dashboard','uploads','add-decision']) {
    const html=read(join(input,page+'.html'));
    if(!html.includes('data-workspace-mode="member"') || html.includes('data-workspace-mode="operator"') ||
        !html.includes('Checking your session') || html.includes('beedle-api.clifton23.workers.dev') ||
        html.includes(other+'.clifton23.workers.dev') ||
        (page==='uploads' && !html.includes(operator+'.clifton23.workers.dev/ingest/upload')))
      throw Error('Build the private preview configuration first');
  }
  for(const file of readdirSync(input,{recursive:true})) {
    const stat=lstatSync(join(input,file));
    if (stat.isFile() && file.endsWith('.js') && read(join(input,file)).includes('nop-build-log.json'))
      throw Error('Adapter depends on excluded diagnostics');
    if (!stat.isDirectory() && !stat.isFile()) throw Error('Unexpected entry in adapter build');
  }
  const dir=join(out,'pages'),worker=join(dir,'_worker.js');
  mkdirSync(out,{mode:0o700});
  // The adapter emits diagnostics with timestamps and build paths. Exclude only
  // this file before hashing, archiving or deploying a new workspace.
  const log=join(input,'_worker.js','nop-build-log.json');
  cpSync(input,dir,{recursive:true,filter:file=>file!==log});
  // Keep Next's encoded dynamic-segment URL out of the asset store. Pages
  // and the local asset emulator canonicalize square brackets differently.
  const viewer=join(dir,'_next/static/chunks/app/search/decision');
  const scripts=readdirSync(join(viewer,'[documentId]'));
  if(!scripts.length || scripts.some(name=>!/^page-[a-f0-9]+\.js$/.test(name)) || existsSync(join(viewer,'viewer')))
    throw Error('Unexpected decision viewer assets');
  renameSync(join(viewer,'[documentId]'),join(viewer,'viewer'));
  renameSync(join(worker,'index.js'),join(worker,'adapter.js'));
  await build({absWorkingDir:root,entryPoints:['src/workspace/gateway.ts'],bundle:true,
    format:'esm',platform:'browser',target:'es2022',minify:true,define,outfile:join(worker,'access.js')});
  const wrapper=`import adapter from './adapter.js';
import {gateway,closed} from './access.js';
const viewerAssets=new Set(${JSON.stringify(scripts.map(file=>'/_next/static/chunks/app/search/decision/viewer/'+file))});
export default {
  async fetch(request,env,ctx) {
    if (!env.WORKSPACE_API?.fetch || !env.ASSETS?.fetch) return closed(503);
    try {
      return await gateway(request,env,
        clean=>viewerAssets.has(new URL(clean.url).pathname) ? env.ASSETS.fetch(clean) : adapter.fetch(clean,{ASSETS:env.ASSETS},ctx),
        clean=>env.WORKSPACE_API.fetch(clean));
    } catch { return closed(503); }
  }
};`;
  writeFileSync(join(worker,'index.js'),wrapper,{flag:'wx'});
  writeFileSync(join(dir,'_routes.json'),JSON.stringify({version:1,include:['/*'],exclude:[]}));
  writeFileSync(join(dir,'_headers'),'/*\n  Cache-Control: private, no-store\n  Referrer-Policy: no-referrer\n  X-Robots-Tag: noindex, nofollow\n');
  writeFileSync(join(out,'member.mjs'),await compileMember('worker',pins),{flag:'wx'});
  if(!pins)writeFileSync(join(out,'machine.mjs'),await compileMember('preview-api'),{flag:'wx'});
  const hashes={};
  for(const name of readdirSync(out,{recursive:true}).sort()){
    const file=join(out,name);
    if (lstatSync(file).isFile()) hashes[name]=createHash('sha256').update(readFileSync(file)).digest('hex');
  }
  writeFileSync(join(out,'local-build.json'),JSON.stringify({version:1,hostedVerified:false,hashes},null,2),{flag:'wx'});
  return {dir,worker,hashes};
}

if(process.argv[1] && import.meta.url===pathToFileURL(process.argv[1]).href){
  if(process.argv.length!==3)throw Error('Provide a new private build directory');
  const {hashes}=await assemble(process.argv[2]);
  console.log('Built',Object.keys(hashes).length,'local files. No upload or deployment.');
}
