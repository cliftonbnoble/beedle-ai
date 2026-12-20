import {closeSync, constants, fstatSync, openSync, readSync} from 'node:fs';

// Validate and read the very same handle. Never log the filename or contents.
export function readPrivateInput(path, limit, seen = new Set()) {
  if (!constants.O_NOFOLLOW || !constants.O_NONBLOCK || typeof process.getuid !== 'function' ||
      typeof path !== 'string' || !path) throw Error();
  const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const info = fstatSync(fd, {bigint:true});
    if (!info.isFile() || info.uid !== BigInt(process.getuid()) || (info.mode & 0o077n) ||
        info.nlink !== 1n || info.size < 2n || info.size > BigInt(limit)) throw Error();
    const key=info.dev+':'+info.ino;
    if (seen.has(key)) throw Error();
    seen.add(key);
    const size=Number(info.size);
    const bytes=Buffer.alloc(size+1);
    if (readSync(fd, bytes) !== size) throw Error();
    const end=fstatSync(fd, {bigint:true});
    if (end.ctimeNs !== info.ctimeNs || end.size !== info.size || end.nlink !== 1n) throw Error();
    return new TextDecoder('utf-8',{fatal:true}).decode(bytes.subarray(0,size));
  } finally { closeSync(fd); }
}
