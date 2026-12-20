// Offline comparison only. Never submit a policy, upload a version or return binding values.
import {destination, fingerprint, requireCheck} from './private-workspace-release.mjs';

const live = destination('production').operator;
const staging = destination('preview').operator;
const rollback = 'beedle-api-rollback-rehearsal';
const emailKey = 'UPLOAD_OPERATOR_EMAIL';
const targetRule = 'Beedle production uploads - operator PIN only';
const stagingRule = 'Beedle staging uploads - operator PIN only';
const oldRule = 'Beedle rollback rehearsal owner';
const same = (left, right) => fingerprint(left) === fingerprint(right);
const mailbox = value => typeof value === 'string' && /^[^@*\s,;]+@[^@*\s,;]+\.[^@*\s,;]+$/.test(value);
const digest = value => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);

// An explicit transcription of the dashboard observations, not an Access API request.
export function uploadAccessBaseline(previous, operator) {
  return {
    [live]: {pinOnly:true, session:'24h', rules:[oldRule]},
    [rollback]: {pinOnly:true, session:'1h', rules:[oldRule]},
    [staging]: {pinOnly:true, session:'24h', rules:[stagingRule]},
    policies: {
      [oldRule]: {allow:[previous], require:[], session:'inherit', applications:[live,rollback]},
      [stagingRule]: {allow:[operator], require:['One-time PIN'], session:'30m', applications:[staging]}
    }
  };
}

function checkTarget(state, expected, role) {
  const bindings = state.bindings;
  const origin = 'https://'+role+'.clifton23.workers.dev';
  const text = name => bindings[name]?.type === 'plain_text' ? bindings[name].text : undefined;
  requireCheck(state.name === role && state.percentage === 100 && state.versions === 1 &&
    state.settingsMatchActive === true && state.previewUrls === false && state.publicSubdomain === true &&
    state.customDomains === 0 && state.schedules === 0 && digest(state.module) && digest(state.runtime) &&
    digest(state.scriptSettings) && Object.entries(bindings).every(([k,v])=>k===v.name) &&
    text('UPLOAD_ORIGIN') === origin && text(emailKey) === expected && digest(text('UPLOAD_ACCESS_AUD')) &&
    text('UPLOADS_ENABLED') === 'true' && text('CORPUS_DRAFT_APPROVALS') === 'true', 'operator snapshot');
  if (role === staging) {
    requireCheck(text('APP_ENV') === 'preview' && !bindings.CORPUS_UPLOAD_INTAKE, 'staging intake');
  } else {
    const intake = bindings.CORPUS_UPLOAD_INTAKE;
    const research = bindings.ASSISTANT_RESEARCH;
    requireCheck(Object.keys(bindings).length === 10 && intake?.type === 'service' &&
      intake.service === 'beedle-corpus-upload-intake' && intake.entrypoint === 'CorpusUploadIntake' &&
      intake.environment === 'production' && research?.type === 'service' &&
      research.service === 'beedle-api' && research.entrypoint === 'AssistantResearch' &&
      research.environment === 'production' && bindings.ASSISTANT_BUDGET_DB?.type === 'd1' &&
      !!text('ASSISTANT_BUDGET_ID') && bindings.ASSISTANT_BUDGET_DB.id === text('ASSISTANT_BUDGET_ID') &&
      same(bindings.ASSISTANT_OPENROUTER_KEY,{name:'ASSISTANT_OPENROUTER_KEY',type:'secret_text'}),
      'production service boundary');
  }
  return text('UPLOAD_ACCESS_AUD');
}

export function prepareUploadPolicy({readers, previous, operator, memberAudience, access, production, pilot, dependencies}) {
  requireCheck(Array.isArray(readers) && readers.length === 2 && [previous,operator,...readers].every(mailbox) &&
    new Set([...readers,operator].map(x=>x.toLowerCase())).size === 3 && readers.includes(previous),
    'distinct operator mailbox');
  requireCheck(same(access, uploadAccessBaseline(previous,operator)), 'shared policy or rollback changed');
  const currentAudience = checkTarget(production,previous,live);
  const pilotAudience = checkTarget(pilot,operator,staging);
  requireCheck(digest(memberAudience) && new Set([memberAudience,currentAudience,pilotAudience]).size === 3,
    'distinct Access audiences');
  requireCheck(dependencies.intakePrivate === true && dependencies.rollbackReadOnly === true &&
    dependencies.productionReadOnly === true &&
    dependencies.productionDocuments === 14031 && dependencies.rollbackDocuments === 12563 &&
    digest(dependencies.snapshot), 'production dependencies');

  const next = structuredClone(access);
  next[live].rules = [targetRule];
  next.policies[oldRule].applications = [rollback];
  next.policies[targetRule] = {...structuredClone(access.policies[stagingRule]), applications:[live]};
  const projected = structuredClone(production);
  projected.bindings[emailKey].text = operator;
  checkTarget(projected,operator,live);
  return {
    mode:'plan-only', approved:false, applied:false, worker:live, change:[emailKey],
    createRule:targetRule, session:'30m', require:['One-time PIN'], detachOn:live,
    preserveRuleOn:rollback, unchangedBindings:Object.keys(production.bindings).length-1,
    before:fingerprint(production), after:fingerprint(projected),
    beforeAccess:fingerprint(access), afterAccess:fingerprint(next),
    pilot:fingerprint(pilot), dependencies:fingerprint(dependencies),
    operator:fingerprint(operator), readers:fingerprint(readers.map(x=>x.toLowerCase()).sort())
  };
}

// Only compare projected states. Deployment/version identifiers are independently
// recorded in the private evidence, outside the projection that changes on activation.
export function compareUploadProjection(plan, {production, access, pilot, dependencies}) {
  requireCheck(plan.mode === 'plan-only' && plan.approved === false && plan.applied === false &&
    plan.after === fingerprint(production) && plan.afterAccess === fingerprint(access) &&
    plan.pilot === fingerprint(pilot) && plan.dependencies === fingerprint(dependencies),
    'unreviewed upload or rollback difference');
}
