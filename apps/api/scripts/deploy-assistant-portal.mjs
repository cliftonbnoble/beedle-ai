import { releaseTransport } from './lib/preview-release-transport.mjs';
import { readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { createHash } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { setTimeout as delay } from 'node:timers/promises';
import { parseCorpusPartitionManifest } from './lib/corpus-partition-contract.mjs';
import { parseCorpusUploadTargets } from './lib/corpus-upload-targets.mjs';
import { assertAssistantPreview, publicAssistantSmoke, readPublicAssistantCanary } from './lib/public-assistant-smoke.mjs';

function requireState(ok,message) { if(!ok) throw new Error(message); }
const env=process.env;
const target=env.TARGET;
const sha=env.GITHUB_SHA;
requireState(['preview','production'].includes(target) && env.GITHUB_REF==='refs/heads/main' && /^[a-f0-9]{40}$/.test(sha),'Protected main release required');
const production=target==='production';
const api=production?'beedle-api':'beedle-api-preview';
const operator=production?'beedle-upload-operator':'beedle-upload-staging';
const origin='https://'+operator+'.clifton23.workers.dev';
const intake='beedle-corpus-upload-intake';
const tmp=env.RUNNER_TEMP;
const bundle=readFileSync(join(tmp,'assistant-portal.mjs'));
const canary=readPublicAssistantCanary(join(tmp,'release-plan.json'));
const { vars }=JSON.parse(readFileSync(new URL('../wrangler.json',import.meta.url))).env[target];
const transport=await releaseTransport(target,vars.SOURCE_PROXY_BASE_URL);
const requiredCount=production?14031:68;
const readReport=name=>JSON.parse(readFileSync(join(tmp,name),'utf8'));
const apiReport=readReport('release-report.json');
requireState(apiReport.passed && apiReport.codeRevision===sha && apiReport.environment===target && apiReport.corpusReadOnly && apiReport.partitionCount===32,'Matching API smoke required');
if(production){
  assertAssistantPreview(readReport('preview-evidence/assistant-portal.json'),sha);
  requireState(/^sk-or-[a-zA-Z0-9_-]{16,}$/.test(env.ASSISTANT_OPENROUTER_KEY??''),'Configure the protected production Assistant key');
}
requireState(/^[a-f0-9]{32}$/.test(env.CLOUDFLARE_ACCOUNT_ID) && env.CLOUDFLARE_API_TOKEN,'Missing release account');
const account='https://api.cloudflare.com/client/v4/accounts/'+env.CLOUDFLARE_ACCOUNT_ID;
async function cf(path,init={}) {
  const response=await fetch(account+path,{...init,redirect:'error',signal:AbortSignal.timeout(60_000),
    headers:{...init.headers,Authorization:'Bearer '+env.CLOUDFLARE_API_TOKEN}});
  // Cloudflare error text may quote submitted settings. Only the status is logged.
  if(!response.ok) throw new Error('Cloudflare '+(init.method??'GET')+' returned HTTP '+response.status);
  const body=await response.json();
  requireState(body.success===true && body.result,'Cloudflare release request was not acknowledged');
  return body.result;
}
const script=name=>'/workers/scripts/'+name;
async function active(name) {
  const result=await cf(script(name)+'/deployments');
  const list=Array.isArray(result)?result:result.deployments;
  const latest=list.toSorted((a,b)=>Date.parse(b.created_on)-Date.parse(a.created_on))[0];
  requireState(latest?.versions?.length===1 && latest.versions[0].percentage===100,'Expected one active Worker version');
  return {deployment:latest.id,version:latest.versions[0].version_id};
}
const resources=async(name,version)=>(await cf(script(name)+'/versions/'+version)).resources;
const byName=bindings=>new Map(bindings.map(b=>[b.name,b]));
const physical=b=>b?.id??b?.database_id;
async function accessBoundary(){
  const domain=await cf(script(operator)+'/subdomain');
  requireState(domain.enabled===true && domain.previews_enabled===false,'Unexpected operator subdomain configuration');
  for(const path of ['/case-assistant','/ingest/upload','/ingest/assistant/chat']){
    const response=await fetch(origin+path,{redirect:'manual',credentials:'omit',signal:AbortSignal.timeout(15_000),
      headers:{'User-Agent':'Beedle-Release-Smoke/1.0'}});
    const location=new URL(response.headers.get('location')??'',origin);
    await response.body?.cancel();
    requireState([302,303,307].includes(response.status) && location.origin==='https://clifton23.cloudflareaccess.com','Operator Access protection required');
  }
}
function canonical(binding){
  const {type,name}=binding;
  if(type==='secret_text') return {type,name};
  if(type==='d1') return {type,name,id:physical(binding)};
  if(type==='r2_bucket') return {type,name,bucket_name:binding.bucket_name,...(binding.jurisdiction?{jurisdiction:binding.jurisdiction}:{})};
  if(type==='service') return {type,name,service:binding.service,...(binding.environment?{environment:binding.environment}:{}),...(binding.entrypoint?{entrypoint:binding.entrypoint}:{})};
  if(type==='plain_text') return {type,name,text:binding.text};
  throw new Error('Unrecognized existing operator binding');
}
const ordered=values=>[...values].sort((a,b)=>a.name.localeCompare(b.name));
await accessBoundary();
const before=await active(operator);
const apiActive=await active(api);
const old=await resources(operator,before.version);
const current=byName(old.bindings.map(canonical));
const researchBindings=byName((await resources(api,apiActive.version)).bindings);
requireState(researchBindings.get('RELEASE_REVISION')?.text===sha &&
  researchBindings.get('RELEASE_CONFIG_SHA256')?.text===apiReport.configSha256 && researchBindings.get('APP_ENV')?.text===target &&
  researchBindings.get('SOURCE_PROXY_BASE_URL')?.text===vars.SOURCE_PROXY_BASE_URL &&
  researchBindings.get('CORS_ALLOWED_ORIGINS')?.text===vars.CORS_ALLOWED_ORIGINS,'Unexpected API release configuration');
const model=researchBindings.get('ASSISTANT_MODEL');
requireState(model?.type==='service' && model.service===operator && (!model.environment || model.environment==='production') &&
  (!model.entrypoint || model.entrypoint==='default'),'Unexpected public Assistant model binding');
const manifest=parseCorpusPartitionManifest(researchBindings.get('CORPUS_PARTITIONS_JSON')?.text);
requireState(manifest.documents===requiredCount && manifest.publishedDocuments===requiredCount && manifest.partitionCount===32,'Unexpected corpus membership');
requireState(current.get('UPLOAD_ORIGIN')?.text===origin && current.get('UPLOAD_ACCESS_AUD')?.text && current.get('UPLOAD_OPERATOR_EMAIL')?.text,'Unexpected operator identity');
const intakeService=current.get('CORPUS_UPLOAD_INTAKE');
requireState(production?(intakeService?.service===intake && intakeService.entrypoint==='CorpusUploadIntake'):!intakeService,'Unexpected intake routing');
const uploadBindings=production?byName((await resources(intake,(await active(intake)).version)).bindings):current;
// Intake's resource claims and the research corpus have separate manifests.
const intakeManifest=parseCorpusPartitionManifest(uploadBindings.get('CORPUS_PARTITIONS_JSON')?.text);
const budget=parseCorpusUploadTargets(uploadBindings.get('CORPUS_UPLOAD_TARGETS_JSON')?.text,intakeManifest,target).get(17);
requireState(budget && physical(uploadBindings.get(budget.binding))===budget.resourceId &&
  ![...researchBindings.values()].some(b=>b.type==='d1' && physical(b)===budget.resourceId),'Expected isolated intake budget database');
// Each API is a distinct Worker script. Cloudflare returns its default service
// environment as 'production' for both script names, including beedle-api-preview.
const desired=new Map(current);
for(const b of [
  {type:'service',name:'ASSISTANT_RESEARCH',service:api,environment:'production',entrypoint:'AssistantResearch'},
  {type:'d1',name:'ASSISTANT_BUDGET_DB',id:budget.resourceId},
  {type:'plain_text',name:'ASSISTANT_BUDGET_ID',text:budget.resourceId},
]){
  requireState(!current.has(b.name) || isDeepStrictEqual(current.get(b.name),b),'Assistant binding differs from its reviewed target');
  desired.set(b.name,b);
}
const secretName='ASSISTANT_OPENROUTER_KEY';
if(!production) requireState(current.get(secretName)?.type==='secret_text','Private preview model key missing');
desired.set(secretName,{type:'secret_text',name:secretName});
const bindings=[...desired.values()].filter(b=>b.type!=='secret_text');
if(production) bindings.push({name:secretName,type:'secret_text',text:env.ASSISTANT_OPENROUTER_KEY});
const runtime=old.script_runtime;
const metadata={main_module:'entry.mjs',bindings,keep_bindings:['secret_text'],observability:{enabled:false},
  compatibility_date:runtime.compatibility_date,compatibility_flags:runtime.compatibility_flags,limits:runtime.limits,
  annotations:{'workers/message':'Release protected Assistant '+sha}};
const form=new FormData();
form.set('metadata',new Blob([JSON.stringify(metadata)],{type:'application/json'}),'metadata.json');
form.set('entry.mjs',new Blob([bundle],{type:'application/javascript+module'}),'entry.mjs');
const record={revision:sha,environment:target,documents:manifest.documents,priorVersion:before.version,apiVersion:apiActive.version,
  bundleSha256:createHash('sha256').update(bundle).digest('hex'),passed:false};
const receipt=join(tmp,'assistant-portal.json');
writeFileSync(receipt,JSON.stringify(record),{mode:0o600,flag:'wx'});
const candidate=await cf(script(operator)+'/versions',{method:'POST',body:form});
const next=await resources(operator,candidate.id);
requireState(isDeepStrictEqual(ordered(next.bindings.map(canonical)),ordered(desired.values())) &&
  isDeepStrictEqual(next.script_runtime,runtime),'Inactive operator configuration changed');
await transport.confirm();
await accessBoundary();
requireState(isDeepStrictEqual(await active(operator),before) && isDeepStrictEqual(await active(api),apiActive),'A release moved during preparation');
record.version=candidate.id;
writeFileSync(receipt,JSON.stringify(record));
const activation=await cf(script(operator)+'/deployments',{method:'POST',headers:{'Content-Type':'application/json'},
  body:JSON.stringify({strategy:'percentage',versions:[{version_id:candidate.id,percentage:100}]})});
async function requireActiveRelease(message) {
  const [operatorDeployment, apiDeployment] = await Promise.all([active(operator), active(api)]);
  requireState(isDeepStrictEqual(operatorDeployment,{deployment:activation.id,version:candidate.id}) &&
    isDeepStrictEqual(apiDeployment,apiActive),message);
}
await requireActiveRelease('The expected API and operator activation could not be confirmed');
await accessBoundary();
const publicAssistant=await publicAssistantSmoke({apiOrigin:vars.SOURCE_PROXY_BASE_URL,pageOrigin:vars.CORS_ALLOWED_ORIGINS,
  corpusRevision:apiReport.corpusRevision,canary,fetchImpl:transport.fetchImpl,recheckDeployment:async()=>{
    await delay(10_000);
    await requireActiveRelease('A release moved while the Assistant model was unavailable');
    console.log('Rechecking the cited Assistant response after an unavailable model call.');
  }});
await transport.confirm();
await requireActiveRelease('A release moved during public Assistant verification');
writeFileSync(receipt,JSON.stringify({...record,publicAssistant,passed:true})+'\n');
console.log('Verified protected '+target+' operator and public cited chat across the release of '+manifest.documents+' published documents.');
