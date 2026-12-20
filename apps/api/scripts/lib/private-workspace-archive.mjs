// Copy the output of assemble() before adding Wrangler settings.
// The expected digest comes from the separate release receipt, never the archive.
import {closeSync, constants, fstatSync, lstatSync, mkdirSync, openSync, readdirSync,
  readFileSync, realpathSync, writeFileSync} from 'node:fs';
import {dirname, join, resolve, sep} from 'node:path';
import {fingerprint, sha} from './private-workspace-release.mjs';

const required = ['member.mjs', 'pages/_headers', 'pages/_routes.json',
  'pages/_worker.js/index.js', 'pages/_worker.js/access.js', 'pages/_worker.js/adapter.js',
  'pages/index.html', 'pages/search.html', 'pages/case-assistant.html'];
const indexName = 'local-build.json';
function check(ok) {
  if (!ok) throw Error('Private workspace archive rejected');
}

function readFile(path, limit) {
  const fd = openSync(path, constants.O_RDONLY | constants.O_NONBLOCK | constants.O_NOFOLLOW);
  try {
    const before = fstatSync(fd, {bigint:true});
    check(before.isFile() && before.nlink === 1n && before.size <= BigInt(limit));
    const data = readFileSync(fd);
    const after = fstatSync(fd, {bigint:true});
    check(after.ctimeNs === before.ctimeNs && BigInt(data.length) === before.size);
    return data;
  } finally { closeSync(fd); }
}

function readPackage(source, expected) {
  check(typeof expected === 'string' && /^[a-f0-9]{64}$/.test(expected));
  check(lstatSync(source).isDirectory());
  const root = realpathSync(source);
  const {version, hostedVerified, hashes} = JSON.parse(readFile(join(root,indexName), 1024*1024));
  check(version === 1 && hostedVerified === false && hashes && !Array.isArray(hashes) &&
    fingerprint(hashes) === expected && required.every(name => Object.hasOwn(hashes, name)));
  const files = new Map();
  let left = 96 * 1024 * 1024;
  // Walk the actual tree. A manifest entry must never become a filesystem path.
  function walk(folder, prefix) {
    for (const entry of readdirSync(folder, {withFileTypes:true})) {
      const name = prefix + entry.name;
      if (name === indexName) continue;
      check(/^[a-zA-Z0-9_\[\]-][a-zA-Z0-9_.\[\]-]*$/.test(entry.name));
      const path = join(folder, entry.name);
      if (entry.isDirectory()) {
        check(name === 'pages' || name.startsWith('pages/'));
        walk(path, name + '/');
        continue;
      }
      check(entry.isFile() && (name === 'member.mjs' || name.startsWith('pages/')) &&
        !/^wrangler\.(?:jsonc?|toml)$/i.test(entry.name) && Object.hasOwn(hashes, name));
      const bytes = readFile(path, left);
      check(sha(bytes) === hashes[name]);
      left -= bytes.length;
      files.set(name, bytes);
    }
  }
  walk(root, '');
  check(files.size === Object.keys(hashes).length);
  // Only regenerate the index's defined fields. No deployment metadata or secrets.
  files.set(indexName, Buffer.from(JSON.stringify({version,hostedVerified,hashes},null,2)));
  return files;
}

export function copyPrivatePackage(source, destination, expected) {
  const files = readPackage(source, expected);
  const out = resolve(destination);
  const parent = realpathSync(dirname(out));
  const root = realpathSync(source);
  check(parent !== root && !parent.startsWith(root + sep));
  return writePackage(out, files, expected);
}

function writePackage(out, files, expected) {
  // Never overwrite a baseline or merge a partial copy into an existing tree.
  mkdirSync(out, {mode:0o700});
  for (const [name, bytes] of files) {
    const path = join(out,name);
    mkdirSync(dirname(path), {recursive:true,mode:0o700});
    writeFileSync(path,bytes,{mode:0o600,flag:'wx'});
  }
  readPackage(out, expected);
  return {files:files.size-1, digest:expected};
}

// A flat, deterministic frame. No executable unpackers, compression or link entries.
// Preserve the historical copy format above. Apply the narrower rules only to new deposits.
export const maxArchiveBytes = 16 * 1024 * 1024;
const maxIndexBytes = 256 * 1024;
function allowed(name) {
  return typeof name === 'string' && name.length <= 512 &&
    name.split('/').every(part => /^[a-zA-Z0-9_\[\]-][a-zA-Z0-9_.\[\]-]*$/.test(part)) &&
    (name === 'member.mjs' || /^pages\/(?:_headers|_routes\.json|favicon\.ico|_next\/static\/not-found\.txt)$/.test(name) ||
      /^pages\/_next\/static\/(?:chunks\/.+\.js|css\/[a-f0-9]+\.css|[\w-]+\/_(?:build|ssg)Manifest\.js)$/.test(name) ||
      /^pages\/_worker\.js\/(?:index|access|adapter|__next-on-pages-dist__\/(?:cache\/(?:adaptor|cache-api|kv)|functions\/search\/decision\/\[documentId\]\.func))\.js$/.test(name) ||
      /^pages\/(?:404|500|_app|_document|_error|_not-found|add-decision|case-assistant|dashboard|drafting|index|search|uploads|admin\/(?:config|ingestion|references|retrieval)|cdn-cgi\/errors\/no-nodejs_compat)\.(?:html|rsc|rsc\.json)$/.test(name)) &&
    !/(^|\/)(?:wrangler|secrets?|credentials|bindings|roster|config\.json|history-key)(?:\.|\/|$)/i.test(name);
}

function encode(files) {
  const names = [...files.keys()].filter(n => n !== indexName).sort();
  check(names.length <= 1024 && names.every(allowed));
  const header = Buffer.from(JSON.stringify({version:1, files:names.map(n => [n, files.get(n).length])}));
  const size = Buffer.alloc(4);
  size.writeUInt32BE(header.length);
  check(header.length <= maxIndexBytes &&
    names.reduce((total,n) => total + files.get(n).length, 4 + header.length) <= maxArchiveBytes);
  return Buffer.concat([size, header, ...names.map(n => files.get(n))]);
}

export function packPrivateArchive(source, artifact) {
  return encode(readPackage(source, artifact));
}

// Only materialize names after the whole frame, path grammar, inventory and
// separately expected digest have passed. Regenerate the non-deployable index.
export function restorePrivateArchive(bytes, destination, expected) {
  check(Buffer.isBuffer(bytes) && bytes.length >= 4 && bytes.length <= maxArchiveBytes &&
    bytes.length === expected.bytes && sha(bytes) === expected.sha256);
  const length = bytes.readUInt32BE();
  check(length <= maxIndexBytes && length + 4 < bytes.length);
  const header = JSON.parse(bytes.subarray(4, 4 + length).toString('utf8'));
  check(header?.version === 1 && Array.isArray(header.files) && header.files.length <= 1024);
  let offset = 4 + length;
  const files = new Map();
  for (const item of header.files) {
    check(Array.isArray(item) && item.length === 2);
    const [name, size] = item;
    check(allowed(name) && !files.has(name) && Number.isSafeInteger(size) && size >= 0 && size <= bytes.length - offset);
    files.set(name, bytes.subarray(offset, offset + size));
    offset += size;
  }
  const hashes = Object.fromEntries([...files].map(([name,data]) => [name, sha(data)]));
  check(offset === bytes.length && encode(files).equals(bytes) && required.every(n => files.has(n)) &&
    fingerprint(hashes) === expected.artifact);
  files.set(indexName, Buffer.from(JSON.stringify({version:1, hostedVerified:false, hashes}, null, 2)));
  return writePackage(resolve(destination), files, expected.artifact);
}
