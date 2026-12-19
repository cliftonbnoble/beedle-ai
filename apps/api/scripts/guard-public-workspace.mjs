import {pathToFileURL} from 'node:url';
import {cloudReader} from './deploy-private-workspace.mjs';
import {requireCheck} from './lib/private-workspace-release.mjs';

export function assertPublicRelease(project){
  const settings=project?.deployment_configs?.production;
  requireCheck(project?.name==='beedle-ai'&&project.production_branch==='main'&&settings?.fail_open===true&&
    settings.env_vars&&typeof settings.env_vars==='object'&&!Array.isArray(settings.env_vars)&&
    (settings.services===undefined||(settings.services&&typeof settings.services==='object'&&
      !Array.isArray(settings.services)&&Object.keys(settings.services).length===0))&&
    !Object.keys(settings.env_vars).some(k=>k.startsWith('WORKSPACE_')),'public deployment disabled');
}

if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
  const get=cloudReader(process.env.CLOUDFLARE_ACCOUNT_ID,process.env.CLOUDFLARE_API_TOKEN);
  try {assertPublicRelease(await get('/pages/projects/beedle-ai'));}
  catch {console.error('Public release held. Verify Pages bindings and use the protected private release if provisioned.');process.exitCode=1;}
}
