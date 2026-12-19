// Only use the short-lived read-only job token. Never print a review, actor or API response.
import {pathToFileURL} from 'node:url';

const repository='cliftonbnoble/beedle-ai';
export function approvedFor(reviews,target,action){
  if(!Array.isArray(reviews)||!['preview','production'].includes(target)||!['close','release'].includes(action))return false;
  function explicit(name){
    const matches=reviews.filter(r=>r?.environments?.some(e=>e.name===name));
    return matches.length===1&&matches[0].environments.length===1&&matches[0].state==='approved'&&
      matches[0].user?.login==='cliftonbnoble'&&matches[0].user?.type==='User';
  }
  return explicit('api-'+target)&&(target!=='production'||action==='close'||explicit('api-preview'));
}

export async function checkApproval(env,send=fetch){
  const {GITHUB_REPOSITORY,GITHUB_REF,GITHUB_RUN_ATTEMPT,GITHUB_RUN_ID,GITHUB_SHA,GITHUB_EVENT_NAME,
    GH_TOKEN,TARGET,PRIVATE_ACTION}=env;
  if(GITHUB_REPOSITORY!==repository||GITHUB_REF!=='refs/heads/main'||GITHUB_EVENT_NAME!=='workflow_dispatch'||
     GITHUB_RUN_ATTEMPT!=='1'||!/^\d+$/.test(GITHUB_RUN_ID)||!/^[0-9a-f]{40}$/.test(GITHUB_SHA)||!GH_TOKEN)return false;
  async function get(path){
    const res=await send('https://api.github.com/repos/'+repository+path,{redirect:'error',signal:AbortSignal.timeout(15000),
      headers:{Accept:'application/vnd.github+json',Authorization:'Bearer '+GH_TOKEN,'User-Agent':'Beedle-private-release'}});
    if(!res.ok||res.headers.has('link'))throw Error('GitHub check unavailable');
    return res.json();
  }
  const approvals=await get('/actions/runs/'+GITHUB_RUN_ID+'/approvals');
  if(!approvedFor(approvals,TARGET,PRIVATE_ACTION))return false;
  const current=await get('/git/ref/heads/main');
  return current.ref===GITHUB_REF&&current.object?.type==='commit'&&current.object.sha===GITHUB_SHA;
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
  if(!await checkApproval(process.env).catch(()=>false)){
    console.error('Release held. Check the exact main revision and required owner approvals for this run.');
    process.exitCode=1;
  }
}
