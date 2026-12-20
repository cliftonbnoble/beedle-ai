// Bind the operator's existing ASSISTANT_RESEARCH to this named RPC only.
// The HTTP default remains the three-operation service-token gateway.
export {default} from './machine';
import {AssistantResearch as Research} from '../assistant-research-worker';
import type {AssistantModelCompletion} from '../services/assistant-openrouter';
import {closed} from './gateway';

export class AssistantResearch extends Research {
  override async chat(target:string,input:unknown,complete:AssistantModelCompletion) {
    if(target!=='preview' || this.env.APP_ENV!=='preview') return closed(403);
    return super.chat(target,input,complete);
  }
  override async decision(target:string,id:string,original:boolean) {
    if(target!=='preview' || this.env.APP_ENV!=='preview') return closed(403);
    return super.decision(target,id,original);
  }
}
