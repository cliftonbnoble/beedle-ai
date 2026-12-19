// Offline only. Copy the output of assemble() before adding Wrangler settings.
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
