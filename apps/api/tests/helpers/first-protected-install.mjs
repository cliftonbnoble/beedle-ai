// Test-only driver. There is deliberately no Cloudflare client or release receipt.
import {join} from 'node:path';
import {readFileSync} from 'node:fs';
import {fingerprint, sha} from '../../scripts/lib/private-workspace-release.mjs';
import {packPrivateArchive} from '../../scripts/lib/private-workspace-archive.mjs';

export function ensure(condition, stage) {
  if (!condition) throw Error('Installation rehearsal stopped at ' + stage);
}

const closedPaths = ['/', '/search', '/case-assistant', '/uploads', '/favicon.ico',
  '/gateway/v1/session', '/gateway/v1/dashboard', '/gateway/v1/source/one',
  '/gateway/v1/history-key', '/gateway/v1/ingest/upload', '/gateway/v1/admin/publish'];

// Never enable the application on an empty target before the closed build,
// both retained copies and the complete local corpus have passed inspection.
export async function rehearseFirstInstall({mf, options, closed, pair, expected, recover, checkData, checkPair}) {
  const [site, member] = pair;
  const pin = structuredClone(expected);
  ensure(options.ip === '127.0.0.1' && Object.keys(options).every(k =>
    ['ip','d1Persist','r2Persist'].includes(k)) && pin.target === 'local-staging', 'local target');
  ensure(closed.name === 'pages' && !closed.assets && !closed.bindings && !closed.serviceBindings &&
    !closed.d1Databases && !closed.r2Buckets && typeof closed.outboundService === 'function', 'closed build');
  const install = workers => mf.setOptions({...options, workers});
  const steps = [];
  async function confirmClosed() {
    for (const path of closedPaths) {
      const post = /history-key|upload$|publish$/.test(path);
      const r = await mf.dispatchFetch('https://staging.invalid' + path,
        {method:post ? 'POST' : 'GET', redirect:'manual'});
      ensure(r.status === 403 && r.headers.get('cache-control') === 'private, no-store' &&
        !r.headers.has('set-cookie') && !r.headers.has('location') &&
        await r.text() === 'Workspace temporarily closed.', 'maintenance');
    }
  }
  const close = async () => {
    await install([closed]);
    await confirmClosed();
  };
  function verifyLocalPair() {
    ensure(site.name === 'pages' && member.name === 'member' &&
      site.serviceBindings?.WORKSPACE_API === 'member' && Object.keys(site.serviceBindings).length === 1 &&
      !site.d1Databases && !site.r2Buckets && !member.serviceBindings &&
      typeof site.outboundService === 'function' && typeof member.outboundService === 'function',
      'isolated pair');
    const root = member.modulesRoot;
    ensure(member.scriptPath === join(root,'member.mjs') && site.modulesRoot === join(root,'pages/_worker.js') &&
      site.assets?.directory === join(root,'pages') &&
      site.assets.routerConfig?.invoke_user_worker_ahead_of_assets === true &&
      site.modules?.[0]?.path === join(site.modulesRoot,'index.js') &&
      site.modules.every(m => m.type === 'ESModule' && m.contents === undefined &&
        m.path.startsWith(site.modulesRoot + '/') && !m.path.split('/').includes('..')), 'package paths');
    const vars = member.bindings;
    ensure(/^[a-f0-9]{40}$/.test(pin.revision) && vars.RELEASE_REVISION === pin.revision &&
      sha(vars.WORKSPACE_CONFIG) === pin.roster && site.bindings.WORKSPACE_CONFIG === vars.WORKSPACE_CONFIG &&
      sha(site.bindings.WORKSPACE_PRODUCTION_HISTORY_SECRET) === pin.history, 'identity pins');
    const manifest = JSON.parse(vars.CORPUS_PARTITIONS_JSON);
    ensure(pin.documents === 14031 && manifest.documents === pin.documents &&
      manifest.publishedDocuments === pin.documents && manifest.partitions.length === 32 &&
      Array.isArray(member.d1Databases) && member.d1Databases.length === 32 &&
      member.d1Databases.every(x => typeof x === 'string') && new Set(member.d1Databases).size === 32 &&
      member.r2Buckets?.length === 1 && member.r2Buckets[0] === 'SOURCE_BUCKET' &&
      fingerprint([member.d1Databases, vars.CORPUS_PARTITIONS_JSON, vars.CORPUS_COLLECTION_INVENTORY]) === pin.corpus,
      'isolated corpus');
    const archive = packPrivateArchive(root, pin.artifact);
    ensure(sha(archive) === pin.archive && archive.length === pin.size &&
      ['member.mjs','pages/_worker.js/access.js'].every(f => readFileSync(join(root,f),'utf8').includes(pin.revision)),
      'retained bytes');
  }
  await close();
  steps.push('closed-without-member');
  try {
    verifyLocalPair();
    // Recovery has to read from storage and unpack into a new empty path.
    const copy = await recover();
    ensure(copy !== member.modulesRoot && sha(packPrivateArchive(copy,pin.artifact)) === pin.archive,
      'independent readback');
    steps.push('restored-package');
    verifyLocalPair();
    await install([closed,member]);
    await confirmClosed();
    steps.push('member-behind-maintenance');
    const data = await checkData();
    ensure(data.shards === 32 && data.documents === pin.documents && data.sources === pin.documents &&
      data.matches === pin.corpus, 'corpus readback');
    steps.push('verified-data');
    verifyLocalPair();
    await install([site,member]);
    // A successful setOptions alone cannot establish a valid pair.
    const readback = await checkPair();
    ensure(readback.revision === pin.revision && readback.documents === pin.documents &&
      readback.unsigned === 401 && readback.revoked === 401 && readback.researcherUpload === 403,
      'served pair');
    verifyLocalPair();
    steps.push('verified-protected-baseline');
    return {localOnly:true, steps, maintenanceChecks:2*closedPaths.length};
  } catch (cause) {
    try { await close(); }
    catch (e) { throw new AggregateError([cause,e], 'Maintenance could not be verified'); }
    throw new Error('First installation held in maintenance', {cause});
  }
}
