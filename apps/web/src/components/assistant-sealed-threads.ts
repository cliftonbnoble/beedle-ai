import { abortAfter, activeWorkspace, rememberHistory, withSessionConfirmation, workspaceFetch, workspaceLifetime } from '../lib/workspace-session';
import { ThreadStorage, receiptLimit, type ThreadRepository } from './assistant-thread-database';
import {
  assistantDataEqual, assistantPersistenceLimits, planThreadCommit, readThreadRecord,
  type ThreadRecord, type ThreadOperation, type ThreadCommit
} from './assistant-thread-records';

// Separate namespace. Never read or convert a legacy, unencrypted database.
export const sealedDatabaseName = 'beedle-assistant-sealed-v1';
type Sealed = {id:string; iv:Uint8Array<ArrayBuffer>; ciphertext:ArrayBuffer};
type Usage = {bytes:number;count:number;records:number};
const encoder = new TextEncoder();
const unavailable = () => new Error('Encrypted history is unavailable. Retry or switch to temporary chats.');
const damaged = () => new Error('Saved history could not be verified. Existing records were kept.');

async function historyKey() {
  const response = await workspaceFetch('/history-key',{
    method:'POST',headers:{'Content-Type':'application/json','X-Beedle-History':'device-v1'},
    signal:abortAfter(10000)
  });
  const directives=(response.headers.get('cache-control')??'').toLowerCase().split(',').map(token=>token.trim());
  if (response.status!==200 || response.headers.get('content-type')!=='application/octet-stream' ||
      response.headers.get('cross-origin-resource-policy')!=='same-origin' ||
      !directives.includes('private') || !directives.includes('no-store') || directives.includes('public') || !response.body) {
    void response.body?.cancel().catch(()=>{});
    throw unavailable();
  }
  const reader=response.body.getReader();
  const raw=new Uint8Array(32);
  try {
    let offset=0;
    for (;;) {
      const {done,value}=await reader.read();
      if (done) break;
      try {
        if(offset+value.byteLength>32) throw unavailable();
        raw.set(value,offset);
        offset+=value.byteLength;
      } finally { value.fill(0); }
    }
    if(offset!==32) throw unavailable();
    return await crypto.subtle.importKey('raw',raw,'AES-GCM',false,['encrypt','decrypt']);
  } finally {
    raw.fill(0);
    void reader.cancel().catch(()=>{});
  }
}

function get<T>(db:IDBDatabase,store:string,id?:string):Promise<T> {
  return new Promise((resolve,reject)=>{
    const tx=db.transaction(store,'readonly');
    const table=tx.objectStore(store);
    const request=id===undefined ? table.getAll() : table.get(id);
    tx.oncomplete=()=>resolve(request.result as T);
    tx.onabort=tx.onerror=()=>reject(unavailable());
  });
}

export class SealedThreads extends ThreadStorage implements ThreadRepository {
  private readonly lifetime=workspaceLifetime();
  private pendingKey?:Promise<CryptoKey>;
  private readonly storageName:string;
  constructor(private readonly account:string) {
    super(sealedDatabaseName+':'+account);
    this.storageName=sealedDatabaseName+':'+account;
  }
  override close() {
    this.pendingKey=undefined;
    super.close();
  }
  private check() {
    if(this.closed || this.lifetime.aborted || activeWorkspace().account!==this.account || !rememberHistory()) throw unavailable();
  }
  private async key() {
    this.check();
    this.pendingKey ??= withSessionConfirmation(historyKey).catch(()=>{this.pendingKey=undefined;throw unavailable();});
    const key=await this.pendingKey;
    this.check();
    return key;
  }
  private params(id:string,iv:Uint8Array<ArrayBuffer>) {
    return {name:'AES-GCM',iv,additionalData:encoder.encode(JSON.stringify([this.storageName,id])),tagLength:128};
  }
  private async seal(record:ThreadRecord):Promise<Sealed> {
    const iv=crypto.getRandomValues(new Uint8Array(12));
    const ciphertext=await crypto.subtle.encrypt(this.params(record.id,iv),await this.key(),encoder.encode(JSON.stringify(record)));
    this.check();
    return {id:record.id,iv,ciphertext};
  }
  private async unseal(input:Sealed) {
    const key=await this.key();
    try {
      if(!input || typeof input.id!=='string' || !(input.iv instanceof Uint8Array) || input.iv.length!==12 ||
        !(input.ciphertext instanceof ArrayBuffer) || input.ciphertext.byteLength>assistantPersistenceLimits.threadBytes+2048)
        throw damaged();
      const bytes=await crypto.subtle.decrypt(this.params(input.id,input.iv),key,input.ciphertext);
      const raw:unknown=JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(bytes));
      const {record,issues}=readThreadRecord(raw);
      if (!record || issues || input.id!==record.id) throw damaged();
      this.check();
      return record;
    } catch { throw damaged(); }
  }
  async readAll() {
    await this.key();
    const rows=await get<Sealed[]>(await this.open(),'threads');
    if(rows.length>10000) throw damaged();
    const records:ThreadRecord[]=[];
    for (let i=0;i<rows.length;i+=8)
      records.push(...await Promise.all(rows.slice(i,i+8).map(row=>this.unseal(row))));
    this.check();
    return records;
  }
  async read(id:string) {
    await this.key();
    const row=await get<Sealed|undefined>(await this.open(),'threads',id);
    return row===undefined ? undefined : this.unseal(row);
  }
  async commit(op:ThreadOperation):Promise<ThreadCommit> {
    await this.key();
    // Web Crypto cannot be awaited inside a live IDB transaction. Serialize
    // read/merge/seal across tabs, then atomically store record, quota and receipt.
    return navigator.locks.request(this.storageName,{mode:'exclusive',signal:this.lifetime},async()=>{
      this.check();
      const db=await this.open();
      const saved=await get<{targetId:string;forkedFrom?:string}|undefined>(db,'receipts',op.id);
      if(saved) {
        if (saved.targetId!==op.threadId && saved.targetId!==op.forkId) throw damaged();
        const record=await this.read(saved.targetId);
        if (!record) throw damaged();
        return {record,...(saved.forkedFrom?{forkedFrom:saved.forkedFrom}:{})};
      }
      const current=await this.read(op.threadId);
      let result=planThreadCommit(current??null,op);
      const before=result.forkedFrom ? await this.read(result.record.id) : current;
      if(result.forkedFrom && before) {
        if(!assistantDataEqual(before.thread,result.record.thread)) throw damaged();
        result={...result,record:before};
      }
      // Account for exactly the canonical payload decoded on the next read.
      const {record,issues}=readThreadRecord(result.record);
      if(!record || issues || record.bytes>assistantPersistenceLimits.threadBytes) throw new Error('This chat cannot be saved. Check its size and content.');
      const prior=await get<Usage|undefined>(db,'capacity','usage') ?? {bytes:0,count:0,records:0};
      const usage={
        bytes:prior.bytes-(before?.bytes??0)+record.bytes,
        records:prior.records+(before?0:1),
        count:prior.count-Number(Boolean(before?.thread))+Number(Boolean(record.thread))
      };
      if(!Object.values(usage).every(n=>Number.isSafeInteger(n)&&n>=0)) throw damaged();
      if(usage.records>10000 || usage.bytes>assistantPersistenceLimits.totalBytes || usage.count>assistantPersistenceLimits.threads)
        throw new Error('This browser has reached its chat storage limit.');
      result={...result,record};
      const sealed=await this.seal(record);
      this.check();
      return new Promise<ThreadCommit>((resolve,reject)=>{
        const tx=db.transaction(['threads','capacity','receipts'],'readwrite');
        tx.onabort=tx.onerror=()=>reject(unavailable());
        tx.oncomplete=()=>resolve(result);
        tx.objectStore('threads').put(sealed);
        tx.objectStore('capacity').put(usage,'usage');
        const receipts=tx.objectStore('receipts');
        receipts.add({id:op.id,time:Date.now(),targetId:record.id,forkedFrom:result.forkedFrom});
        const count=receipts.count();
        count.onsuccess=()=>{
          let remaining=Math.min(25,count.result-receiptLimit);
          if(remaining<=0) return;
          const oldest=receipts.index('time').openCursor();
          oldest.onsuccess=()=>{
            if(oldest.result && remaining-->0) {
              oldest.result.delete();
              oldest.result.continue();
            }
          };
        };
      });
    });
  }
}
