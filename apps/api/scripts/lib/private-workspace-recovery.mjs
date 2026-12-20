// A custodian outside Actions signs the scoped upload permission, then a
// separate receipt after downloading, restoring and retaining the exact pair.
import {createPublicKey, verify} from 'node:crypto';
import {request} from 'node:https';
import {setTimeout as delay} from 'node:timers/promises';
import {fingerprint, requireCheck as check, sha} from './private-workspace-release.mjs';
import {packPrivateArchive, restorePrivateArchive, maxArchiveBytes} from './private-workspace-archive.mjs';

export function recoveryScope({review, run, account, bucket}) {
  check(typeof run === 'string' && typeof account === 'string' && /^[1-9]\d{0,19}$/.test(run) && /^[0-9a-f]{32}$/.test(account) &&
    typeof bucket === 'string' && /^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$/.test(bucket) &&
    ['preview','production'].includes(review.target) && /^[0-9a-f]{40}$/.test(review.revision), 'recovery scope');
  return {version:1, review:fingerprint(review), account, bucket,
    object:['recovery','v1',review.target,review.revision,run,'pair'].join('/')};
}

// These helpers are also used by the independent custodian. Only digests
// enter signed messages. Do not log the grant or return any of its URLs.
export function authorization(scope, grant) {
  return {purpose:'authorize-private-archive-v1', scope,
    put:sha(grant.put), get:sha(grant.get), receipt:sha(grant.receipt)};
}
export function custody(scope, artifact, bytes) {
  return {purpose:'restored-and-retained-private-archive-v1',scope,artifact,bytes:bytes.length,sha256:sha(bytes)};
}
export const signingBytes = claim => Buffer.from(fingerprint(claim), 'hex');

export function verifyCustody(key, claim, signature) {
  try {
    const publicKey = createPublicKey({key:Buffer.from(key,'base64'), format:'der',type:'spki'});
    const raw = Buffer.from(signature, 'base64');
    if (raw.length === 64 && raw.toString('base64') === signature &&
        publicKey.asymmetricKeyType === 'ed25519' && publicKey.export({type:'spki',format:'der'}).toString('base64') === key &&
        verify(null,signingBytes(claim),publicKey,raw)) return;
  } catch { /* Never expose inputs in a crypto/parser error. */ }
  check(false,'independent recovery signature');
}

function expiry(value, scope, op) {
  const deny = 'recovery capability';
  const path = '/' + scope.bucket + '/' + scope.object + (op === 'receipt' ? '.receipt' : '');
  const endpoint = 'https://' + scope.account + '.r2.cloudflarestorage.com' + path;
  check(typeof value === 'string' && value.length <= 4096 && value.startsWith(endpoint + '?') &&
    !/[#\s\\]/.test(value), deny);
  const url = new URL(value), q = url.searchParams;
  const fields = ['Algorithm','Credential','Date','Expires','SignedHeaders','Signature'];
  check(url.origin + url.pathname === endpoint && q.size === fields.length &&
    fields.every(n => q.has('X-Amz-'+n)) && q.get('X-Amz-Algorithm') === 'AWS4-HMAC-SHA256' &&
    q.get('X-Amz-SignedHeaders') === (op === 'put' ? 'host;if-none-match' : 'host') &&
    /^[0-9a-f]{64}$/.test(q.get('X-Amz-Signature')), deny);
  const date = q.get('X-Amz-Date'), ttl = q.get('X-Amz-Expires');
  check(/^\d{8}T\d{6}Z$/.test(date) && /^[1-9]\d{0,3}$/.test(ttl) && +ttl <= 3600 &&
    new RegExp('^[0-9a-f]{32}/'+date.slice(0,8)+'/auto/s3/aws4_request$').test(q.get('X-Amz-Credential')), deny);
  const start = Date.parse(date.replace(/(....)(..)(..)T(..)(..)(..)Z/,'$1-$2-$3T$4:$5:$6Z'));
  check(Number.isFinite(start) && new Date(start).toISOString().replace(/[-:]|\.000/g,'') === date &&
    start <= Date.now(), deny);
  return start + 1000 * Number(ttl);
}

// One HTTPS exchange. No redirect, proxy forwarding, automatic retry or
// credential-bearing exceptions. Never classify an HTTP error as a lost PUT.
export function exchange(url, body, limit, startRequest=request) {
  return new Promise((resolve,reject) => {
    const fail = () => reject(Error('Private workspace hold at recovery transport'));
    const options = {agent:false, signal:AbortSignal.timeout(30000), method:body ? 'PUT' : 'GET',
      headers:body ? {'If-None-Match':'*','Content-Length':body.length} : {}};
    let acknowledged = false;
    const req = startRequest(url,options,res => {
      acknowledged = true;
      const status = res.statusCode;
      res.on('error',fail);
      if (status !== 200 || body) {
        res.destroy();
        resolve({status});
        return;
      }
      const length = Number(res.headers['content-length']);
      if (!Number.isSafeInteger(length) || length < 1 || length > limit ||
          res.headers['content-encoding'] || res.headers['content-range']) {
        res.destroy(); fail(); return;
      }
      const chunks = [];
      let total = 0;
      res.on('aborted',fail);
      res.on('data',chunk => {
        total += chunk.length;
        if (total > length) { res.destroy(); fail(); }
        else chunks.push(chunk);
      });
      res.on('end',() => {
        if (res.complete && total === length) resolve({status,data:Buffer.concat(chunks)});
        else fail();
      });
    });
    req.on('error',() => {
      if (body && !acknowledged && req.writableFinished) resolve({status:'unknown'});
      else fail();
    });
    req.end(body);
  });
}

// Offline custodian entry points. The signer lives outside the release job.
// No storage credentials, signing keys or network access are required here.
export function grantMessage(scope,grant) {
  check(grant && Object.keys(grant).filter(k => k !== 'signature').sort().join() === 'get,put,receipt','recovery grant');
  const expires = Math.min(...['put','get','receipt'].map(op => expiry(grant[op],scope,op)));
  check(grant.get !== grant.put && Date.now() < expires,'stale recovery grant');
  return {expires,claim:authorization(scope,grant)};
}

export function inspectDeposit(settings,bytes,destination,expected) {
  const scope = recoveryScope(settings);
  const claim = custody(scope,expected.artifact,bytes);
  check(claim.bytes === expected.bytes && claim.sha256 === expected.sha256,'deposit commitment');
  restorePrivateArchive(bytes,destination,claim);
  check(packPrivateArchive(destination,expected.artifact).equals(bytes),'independent restoration');
  return claim;
}

// Recover later using pinned records, never expired network capabilities.
export function recoverRetained(settings,bytes,destination,{claim,signature,digest}) {
  const expected = custody(recoveryScope(settings),claim.artifact,bytes);
  check(fingerprint(expected) === digest && fingerprint(claim) === digest,'retained package');
  verifyCustody(settings.key,expected,signature);
  return restorePrivateArchive(bytes,destination,expected);
}

export function recoveryGate({review,run,account,bucket,key,grant,artifact,source,destination},
    send=exchange,wait=delay) {
  const scope = recoveryScope({review,run,account,bucket});
  check(grant && Object.keys(grant).sort().join() === 'get,put,receipt,signature','recovery grant');
  grant = Object.freeze({...grant});
  const {expires,claim:permission} = grantMessage(scope,grant);
  verifyCustody(key,permission,grant.signature);
  let started = false;
  const current = () => check(Date.now() < expires && fingerprint(review) === scope.review,'stale recovery grant');
  current();
  return async () => {
    check(!started,'repeated recovery deposit');
    started = true;
    const body = packPrivateArchive(source,artifact);
    const claim = custody(scope,artifact,body);
    current();
    try {
      const put = await send(grant.put,body,0);
      check(put.status === 200 || put.status === 'unknown','recovery deposit');
      current();
      const copy = await send(grant.get,null,maxArchiveBytes);
      check(copy.status === 200 && Buffer.isBuffer(copy.data) && copy.data.equals(body) &&
        sha(copy.data) === claim.sha256,'recovery readback');
      // The only polling is a distinct detached signature. A missing data
      // object, malformed receipt, or failed request always stops this run.
      console.log('Waiting for independent recovery verification. Package SHA-256',claim.sha256,
        'inventory',artifact,'bytes',claim.bytes);
      for (let attempt=0; attempt<24; attempt++) {
        current();
        const response = await send(grant.receipt,null,88);
        if (response.status === 404 && attempt < 23) { await wait(15000); continue; }
        check(response.status === 200 && response.data?.length === 88,'recovery custody');
        verifyCustody(key,claim,response.data.toString('utf8'));
        current();
        restorePrivateArchive(copy.data,destination,claim);
        return {
          digest:fingerprint(claim),
          verify() {
            current();
            check(sha(packPrivateArchive(destination,artifact)) === claim.sha256,'restored package drift');
          }
        };
      }
    } catch {
      // Never pass through remote errors (including a signed request URL).
      check(false,'recovery deposit or verification');
    }
  };
}
