import {test,expect, type BrowserContext,type Page} from '@playwright/test';
const first='a'.repeat(64), second='b'.repeat(64);
async function fixture(context:BrowserContext,twoReaders=false) {
  const state={account:first, denied:false, requests:0, seconds:3600, outage:false, failChat:false, rejectChat:false, deviceHistory:!twoReaders, keyReads:0, wrongKey:false, keyDown:false, keySize:32, keyPolicy:'same-origin', keyCache:'private, no-store'};
  await context.route('**/*',async route=>{
    const url=new URL(route.request().url());
    if (url.hostname!=='127.0.0.1') return route.abort();
    if(url.pathname==='/cdn-cgi/access/logout')return route.fulfill({body:'Signed out'});
    if(!url.pathname.startsWith('/gateway/'))return route.continue();
    if (state.outage && url.pathname==='/gateway/v1/session') return route.fulfill({status:503,json:{}});
    if (state.denied) return route.fulfill({status:401,json:{}});
    if (url.pathname==='/gateway/v1/session') return route.fulfill({json:{account:state.account,
      deviceHistory:state.deviceHistory,name:state.account===first?'Alice':'Bruno',operator:!twoReaders && state.account===second,expiresAt:Date.now()+state.seconds*1000}});
    if(url.pathname==='/gateway/v1/history-key'){
      state.keyReads++;
      const h=route.request().headers();
      if(route.request().method()!=='POST'||h['x-beedle-account']!==state.account||
          h['x-beedle-history']!=='device-v1'||h['x-beedle-workspace']!=='1')
        return route.fulfill({status:403,json:{}});
      if (state.keyDown) return route.fulfill({status:503,json:{}});
      return route.fulfill({contentType:'application/octet-stream',headers:{'cache-control':state.keyCache,'cross-origin-resource-policy':state.keyPolicy},
        body:Buffer.alloc(state.keySize,state.wrongKey?9:state.account===first?1:2)});
    }
    if(url.pathname==='/gateway/v1/api/assistant/chat'){
      state.requests++;
      if(state.failChat) return route.fulfill({status:500,json:{}});
      const h=route.request().headers();
      if (state.rejectChat || h['x-beedle-account']!==state.account || h['x-beedle-assistant']!=='1' ||
          h['x-beedle-workspace']!=='1')return route.fulfill({status:403,json:{}});
      return route.fulfill({json:{answer:'Checked the question.',scopeLabel:'Test',model:'fixture',retrievedCount:0,citations:[]}});
    }
    return route.abort();
  });
  return state;
}
async function ask(page:Page,question:string) {
  await page.locator('textarea').fill(question);
  await page.getByRole('button',{name:'Send',exact:true}).click();
}
const databases=(page:Page)=>page.evaluate(async()=> (await indexedDB.databases()).map(x=>x.name));
const locked=(page:Page)=>expect(page.getByText(/workspace is locked/i)).toBeVisible();
test('two researchers on one browser cannot inherit each other’s temporary chats, drafts or outbound context',async({page,context})=>{
 const state=await fixture(context,true);
 const sent:string[]=[];
 context.on('request',request=>{
   if(new URL(request.url()).pathname==='/gateway/v1/api/assistant/chat') sent.push(request.postData()??'');
 });
 const openReader=async(tab:Page,name:string)=>{
   await tab.goto('/case-assistant');
   await expect(tab.locator('.workspace-account summary')).toHaveText(name+' · Researcher');
   await expect(tab.getByText('Temporary chat · this tab only')).toBeVisible();
   await expect(tab.getByRole('link',{name:'Uploads'})).toHaveCount(0);
   await expect(tab.getByText('Remember future chats')).toHaveCount(0);
   await expect(tab.locator('body')).not.toContainText(/ALPHA17|BRAVO83|Checked the question/);
   await expect(tab.locator('textarea')).toHaveValue('');
 };
 const noTrace=async(tab:Page)=>{
   expect(await databases(tab)).toEqual([]);
   expect(await tab.evaluate(()=>JSON.stringify([localStorage,sessionStorage,history.state])))
     .not.toMatch(/ALPHA17|BRAVO83|Checked the question/);
 };
 await openReader(page,'Alice');
 await ask(page,'ALPHA17 temporary question');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await page.locator('textarea').fill('ALPHA17 unsent draft');
 await noTrace(page);
 state.account=second;
 const other=await context.newPage();
 await openReader(other,'Bruno');
 await locked(page);
 await expect(page.locator('textarea')).toHaveCount(0);
 await expect(page.locator('body')).not.toContainText(/ALPHA17|Checked the question/);
 await ask(other,'BRAVO83 temporary question');
 await expect(other.getByText('Checked the question.')).toBeVisible();
 await other.locator('textarea').fill('BRAVO83 unsent draft');
 await noTrace(other);
 state.account=first;
 await openReader(page,'Alice');
 await locked(other);
 await expect(other.locator('textarea')).toHaveCount(0);
 await expect(other.locator('body')).not.toContainText(/BRAVO83|Checked the question/);
 await noTrace(page);
 expect(sent).toHaveLength(2);
 expect(sent[0]).toContain('ALPHA17');
 expect(sent[1]).toContain('BRAVO83');
 expect(sent[1]).not.toContain('ALPHA17');
 expect(state.keyReads).toBe(0);
});
test('a pending reply cannot follow a researcher switch when cross-tab broadcasts are unavailable',async({page,context})=>{
 const state=await fixture(context,true);
 await context.addInitScript(()=>Object.defineProperty(window,'BroadcastChannel',{value:undefined}));
 const sent:{account:string|undefined,body:string|null}[]=[];
 let release!:()=>void;
 const pending=new Promise<void>(resolve=>{release=resolve;});
 await page.route('**/gateway/v1/api/assistant/chat',async route=>{
   const req=route.request();
   const account=req.headers()['x-beedle-account'];
   sent.push({account,body:req.postData()});
   if(account!==first) return route.fallback();
   await pending;
   await route.fulfill({json:{answer:'Late reply for ALPHA17',scopeLabel:'Fixture',model:'fixture',retrievedCount:0,citations:[]}});
 });
 await page.goto('/case-assistant');
 await expect(page.getByText('Alice · Researcher')).toBeVisible();
 await ask(page,'ALPHA17 pending question');
 try {
   await expect.poll(()=>sent.length).toBe(1);
   expect(sent[0]?.account).toBe(first);
   state.account=second;
   await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
   await locked(page);
 } finally { release(); }
 await expect(page.locator('textarea')).toHaveCount(0);
 await expect(page.locator('body')).not.toContainText('ALPHA17');
 await page.reload();
 await expect(page.getByText('Bruno · Researcher')).toBeVisible();
 await expect(page.locator('textarea')).toHaveValue('');
 await ask(page,'BRAVO83 independent question');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await expect(page.locator('body')).not.toContainText('ALPHA17');
 expect(sent).toHaveLength(2);
 expect(sent[1]?.account).toBe(second);
 expect(sent[1]?.body).toContain('BRAVO83');
 expect(sent[1]?.body).not.toContain('ALPHA17');
 expect(state.keyReads).toBe(0);
 expect(await databases(page)).toEqual([]);
});
test('no history before login, temporary chats never enter browser storage, role switch locks',async({page,context})=>{
 const state=await fixture(context);
 state.denied=true;
 await page.goto('/case-assistant');await locked(page);
 await expect(page.locator('textarea')).toHaveCount(0);
 state.denied=false;
 await page.reload();
 await expect(page.getByText(/Alice · Researcher/)).toBeVisible();
 await expect(page.getByRole('link',{name:'Uploads'})).toHaveCount(0);
 await ask(page,'Private question about repairs');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 expect(await databases(page)).toEqual([]);
 expect(await page.evaluate(()=>JSON.stringify(localStorage))).not.toContain('Private question');
 state.account=second;
 await page.evaluate(()=>window.dispatchEvent(new PageTransitionEvent('pageshow',{persisted:true})));
 await locked(page);await expect(page.locator('body')).not.toContainText('Private question');
 await page.reload();
 await expect(page.getByRole('link',{name:'Uploads'})).toBeVisible();
 await expect(page.locator('body')).not.toContainText('Private question');
 expect(state.requests).toBe(1);
});
test('explicit history is isolated, legacy chats are quarantined, logout removes both tabs',async({page,context})=>{
 const state=await fixture(context);
 await page.addInitScript(()=>{
  localStorage.setItem('beedle-assistant-threads-v1',JSON.stringify([{id:'legacy',title:'Previous owner',indexCodes:[],messages:[],updatedAt:5}]));
 });
 await page.goto('/case-assistant');
 await page.locator('.workspace-account summary').click();
 page.once('dialog', dialog=>dialog.accept());
 await page.getByText('Remember future chats').click();
 await expect(page.getByText('Chats saved on this browser')).toBeVisible();
 await expect(page.locator('body')).not.toContainText('Previous owner');
 await ask(page,'Confidential research on notice');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await expect(page.getByText('Chats saved on this browser')).toBeVisible();
 const deepLink=page.url();
 expect(await databases(page)).toEqual(['beedle-assistant-sealed-v1:'+first]);
 await page.reload();
 await expect(page.getByText('Checked the question.')).toBeVisible();
 state.account=second;
 await page.evaluate(id=>localStorage.setItem('beedle-private-history-sealed:'+id,'yes'),second);
 await page.goto(deepLink+'&reload=1');
 await expect(page.getByText(/Bruno · Operator/)).toBeVisible();
 await expect(page.getByText('Chats saved on this browser')).toBeVisible();
 await expect(page.locator('body')).not.toContainText('Confidential research');
 await expect(page.locator('body')).not.toContainText('Previous owner');
 expect((await databases(page)).sort()).toEqual([first,second].map(id=>'beedle-assistant-sealed-v1:'+id));
 const another=await context.newPage();
 await another.goto('/case-assistant');
 await expect(another.locator('textarea')).toBeVisible();
 await page.locator('.workspace-account summary').click();
 const signOut=page.getByRole('button',{name:'Sign out',exact:true});
 let warning='';
 page.once('dialog',async dialog=>{warning=dialog.message();await dialog.dismiss();});
 await signOut.click();
 expect(warning).toMatch(/all .*Cloudflare Access apps/i);
 expect(warning).toMatch(/Downloads/);
 await expect(another.locator('textarea')).toBeVisible();
 await expect(page.locator('textarea')).toBeVisible();
 page.once('dialog',dialog=>dialog.accept());
 await signOut.click();
 await expect(page).toHaveURL(/access\/logout/);await locked(another);
});
test('identity rejection closes the chat with no resend',async({page,context})=>{
 const state=await fixture(context);state.rejectChat=true;
 await page.goto('/case-assistant');
 await ask(page,'Question withheld');
 await locked(page);
 await expect(page.locator('body')).not.toContainText('Question withheld');
 expect(state.requests).toBe(1);
});
test('a session locks at expiry even without interaction',async({page,context})=>{
 const state=await fixture(context);state.seconds=2;
 await page.goto('/case-assistant');
 await expect(page.locator('textarea')).toBeVisible();
 await expect(page.getByText(/Session ends at/)).toBeVisible();
 await locked(page);await expect(page.locator('textarea')).toHaveCount(0);
});

test('renaming survives a follow-up and deletion has a session-local undo',async({page,context})=>{
 await fixture(context);
 await page.goto('/case-assistant');
 await ask(page,'What are the repair problems?');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await page.getByRole('button',{name:/Rename conversation/}).first().click();
 await page.getByLabel('Conversation name').fill('Research notebook');
 await page.getByText('Save name').click();
 await expect(page.getByRole('button',{name:'Rename conversation Research notebook'})).toBeFocused();
 await ask(page,'Start a comparison');
 await expect(page.getByText('Checked the question.')).toHaveCount(2);
 await page.getByRole('button',{name:'Delete conversation Research notebook'}).click();
 await page.getByRole('button',{name:'Delete',exact:true}).click();
 await expect(page.getByText('Research notebook',{exact:true})).toHaveCount(0);
 await page.getByRole('button',{name:'Undo'}).click();
 await expect(page.getByText('Research notebook',{exact:true})).toBeVisible();
 await expect(page.getByText('Checked the question.')).toHaveCount(2);
});

async function saveLocally(page:Page) {
 await page.goto('/case-assistant');
 await page.locator('.workspace-account summary').click();
 page.once('dialog',dialog=>dialog.accept());
 await page.getByText('Remember future chats').click();
 await expect(page.getByText('Chats saved on this browser')).toBeVisible();
}

async function inspectStore(page:Page,mutate=false,account=first) {
 return page.evaluate(async({account,mutate})=>{
   const open=indexedDB.open('beedle-assistant-sealed-v1:'+account,1);
   const db=await new Promise<IDBDatabase>((resolve,reject)=>{
     open.onsuccess=()=>resolve(open.result);open.onerror=()=>reject(open.error);
   });
   try {
     const tx=db.transaction(['threads','receipts','capacity'],mutate?'readwrite':'readonly');
     const threads=tx.objectStore('threads');
     const rows=threads.getAll(), receipts=tx.objectStore('receipts').getAll(), usage=tx.objectStore('capacity').getAll();
     if(mutate)rows.onsuccess=()=>{
       for(const entry of rows.result){
         const bytes=new Uint8Array(entry.ciphertext);bytes[0]=bytes[0]!^1;
         threads.put(entry);
       }
     };
     await new Promise<void>((resolve,reject)=>{
       tx.oncomplete=()=>resolve(); tx.onabort=()=>reject(tx.error);
     });
     return {metadata:JSON.stringify([localStorage,sessionStorage,receipts.result,usage.result,rows.result]),
       records:rows.result.map(row=>({fields:Object.keys(row).sort(),iv:[...row.iv],size:row.ciphertext.byteLength,
         raw:new TextDecoder().decode(row.ciphertext)}))};
   } finally {db.close();}
 },{account,mutate});
}

test('two opted-in researchers can each return on one browser without sharing conversations or context',async({page,context})=>{
 const state=await fixture(context,true);
 state.deviceHistory=true;
 const sent:string[]=[];
 context.on('request',req=>{
   if(new URL(req.url()).pathname==='/gateway/v1/api/assistant/chat')sent.push(req.postData()??'');
 });
 const readers=[
   {id:first,tab:page,marker:'ALPHA17',name:'Alice',link:''},
   {id:second,tab:await context.newPage(),marker:'BRAVO83',name:'Bruno',link:''}
 ];
 const saved=(tab:Page)=>expect(tab.getByText('Chats saved on this browser')).toBeVisible();
 for (const reader of readers) {
   const {id,tab,marker,name}=reader;
   state.account=id;
   const reads=state.keyReads;
   await tab.goto(readers[0]!.link||'/case-assistant');
   await expect(tab.locator('.workspace-account summary')).toHaveText(name+' · Researcher');
   await expect(tab.getByText('Temporary chat · this tab only')).toBeVisible();
   await expect(tab.locator('body')).not.toContainText(/ALPHA17|BRAVO83|Checked the question/);
   expect(state.keyReads).toBe(reads);
   if(id===second)await locked(page);
   await saveLocally(tab);
   await ask(tab,marker+' private question');
   await expect(tab.getByText('Checked the question.')).toBeVisible();
   await saved(tab);
   await tab.getByRole('button',{name:/Rename conversation/}).first().click();
   await tab.getByLabel('Conversation name').fill(marker+' notebook');
   await tab.getByText('Save name').click();
   await saved(tab);
   reader.link=tab.url();
   expect(reader.link).toContain('?');
   await tab.locator('textarea').fill(marker+' unsent');
   const stored=await inspectStore(tab,false,id);
   expect(stored.records).toHaveLength(1);
   expect(JSON.stringify(stored)).not.toMatch(/ALPHA17|BRAVO83|Checked the question/);
 }
 for(const reader of readers){
   const {tab,id,marker}=reader;
   const other=readers.find(r=>r!==reader)!;
   state.account=id;
   await tab.goto(other.link);
   await saved(tab);
   await locked(other.tab);
   await expect(other.tab.locator('body')).not.toContainText(/ALPHA17|BRAVO83/);
   await expect(tab.locator('body')).not.toContainText(other.marker);
   await expect(tab.locator('textarea')).toHaveValue('');
   await tab.getByRole('link',{name:marker+' notebook'}).click();
   await expect(tab.getByText(marker+' private question',{exact:true})).toBeVisible();
   await expect(tab.getByText('Checked the question.')).toBeVisible();
   await tab.reload();
   await expect(tab.getByText(marker+' private question',{exact:true})).toBeVisible();
   await expect(tab.locator('body')).not.toContainText(other.marker);
   await expect(tab.getByRole('link',{name:'Uploads'})).toHaveCount(0);
   await ask(tab,marker+' follow up');
   await expect(tab.getByText('Checked the question.')).toHaveCount(2);
   await saved(tab);
   expect(sent.at(-1)).toContain(marker+' private question');
   expect(sent.at(-1)).not.toContain(other.marker);
 }
 expect(sent).toHaveLength(4);
});

test('a copied encrypted row cannot move between reader namespaces even with the same fixture key',async({page,context})=>{
 const state=await fixture(context,true);
 state.deviceHistory=true;
 // Simulate a key misconfiguration. The authenticated namespace must still bind the record.
 state.wrongKey=true;
 await saveLocally(page);
 await ask(page,'ALPHA17 copy protection');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await expect(page.getByText('Chats saved on this browser')).toBeVisible();
 const original=await inspectStore(page);
 expect(original.records).toHaveLength(1);
 state.account=second;
 await saveLocally(page);
 await ask(page,'BRAVO83 second notebook');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await expect(page.getByText('Chats saved on this browser')).toBeVisible();
 const own=await inspectStore(page,false,second);
 expect(own.records).toHaveLength(1);
 await page.evaluate(async({first,second})=>{
   const open=(id:string)=>new Promise<IDBDatabase>((resolve,reject)=>{
     const req=indexedDB.open('beedle-assistant-sealed-v1:'+id,1);
     req.onsuccess=()=>resolve(req.result);
     req.onerror=()=>reject(req.error);
   });
   const from=await open(first), to=await open(second);
   try {
     const record=await new Promise<unknown>((resolve,reject)=>{
       const req=from.transaction('threads').objectStore('threads').getAll();
       req.onsuccess=()=>resolve(req.result[0]);
       req.onerror=()=>reject(req.error);
     });
     await new Promise<void>((resolve,reject)=>{
       const tx=to.transaction('threads','readwrite');
       tx.objectStore('threads').add(record);
       tx.oncomplete=()=>resolve();
       tx.onabort=()=>reject(tx.error);
     });
   } finally {from.close();to.close();}
 },{first,second});
 await page.reload();
 await expect(page.getByText(/Saved history could not be verified/)).toBeVisible();
 await expect(page.locator('body')).not.toContainText(/ALPHA17|BRAVO83|Checked the question/);
 const retained=(await inspectStore(page,false,second)).records;
 expect(retained).toHaveLength(2);
 expect(retained).toEqual(expect.arrayContaining([...original.records,...own.records]));
 state.account=first;
 await page.reload();
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await expect(page.locator('body')).not.toContainText('BRAVO83');
 expect((await inspectStore(page)).records).toEqual(original.records);
 expect(state.requests).toBe(2);
});

test('an expired reader cannot recover saved text until a valid same-account sign-in',async({page,context})=>{
 const state=await fixture(context,true);
 state.deviceHistory=true;
 await saveLocally(page);
 await ask(page,'ALPHA17 saved before expiry');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await expect(page.getByText('Chats saved on this browser')).toBeVisible();
 state.seconds=2;
 await page.reload();
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await page.locator('textarea').fill('ALPHA17 never submitted');
 await locked(page);
 await expect(page.locator('body')).not.toContainText(/ALPHA17|Checked the question/);
 const reads=state.keyReads;
 state.denied=true;
 await page.reload();
 await locked(page);
 expect(state.keyReads).toBe(reads);
 state.denied=false;
 state.seconds=3600;
 state.account=second;
 await page.reload();
 await expect(page.getByText('Temporary chat · this tab only')).toBeVisible();
 await expect(page.locator('body')).not.toContainText(/ALPHA17|Checked the question/);
 expect(state.keyReads).toBe(reads);
 state.account=first;
 await page.reload();
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await expect(page.locator('textarea')).toHaveValue('');
 expect(state.keyReads).toBe(reads+1);
 expect(state.requests).toBe(1);
});

test('opted-in messages and titles are sealed, tampering or a different key cannot disclose them',async({page,context})=>{
 const state=await fixture(context);
 await saveLocally(page);
 const saved=page.getByText('Chats saved on this browser');
 await ask(page,'Confidential research question');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await expect(saved).toBeVisible();
 const original=await inspectStore(page);
 expect(original.records).toHaveLength(1);
 expect(original.records[0]?.fields).toEqual(['ciphertext','id','iv']);
 expect(original.records[0]?.iv).toHaveLength(12);
 expect(original.records[0]?.size).toBeGreaterThan(64);
 await page.getByRole('button',{name:/Rename conversation/}).first().click();
 await page.getByLabel('Conversation name').fill('Confidential notebook');
 await page.getByText('Save name').click();
 await expect(saved).toBeVisible();
 const updated=await inspectStore(page);
 expect(updated.records[0]?.iv).not.toEqual(original.records[0]?.iv);
 for(const value of ['Confidential','Checked the question','notebook']) expect(JSON.stringify(updated)).not.toContain(value);
 expect(state.keyReads).toBe(1);
 state.wrongKey=true;
 await page.reload();
 await expect(page.getByText(/Saved history could not be verified/)).toBeVisible();
 await expect(page.locator('body')).not.toContainText('Confidential');
 expect((await inspectStore(page)).records).toEqual(updated.records);
 state.wrongKey=false;
 await page.reload();
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await expect(page.getByText('Confidential notebook',{exact:true})).toBeVisible();
 await inspectStore(page,true);
 await page.reload();
 await expect(page.getByText(/Saved history could not be verified/)).toBeVisible();
 await expect(page.locator('body')).not.toContainText('Confidential');
 expect(state.requests).toBe(1);
});

test('unprovisioned or unavailable key service cannot fall back to plaintext',async({page,context})=>{
 const state=await fixture(context);
 state.deviceHistory=false;
 await page.addInitScript(id=>localStorage.setItem('beedle-private-history:'+id,'yes'),first);
 await page.goto('/case-assistant');
 await expect(page.getByText('Temporary chat · this tab only')).toBeVisible();
 await expect(page.getByText('Remember future chats')).toHaveCount(0);
 await ask(page,'Temporary question');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 expect(state.keyReads).toBe(0);
 expect(await databases(page)).toEqual([]);
 state.deviceHistory=true;
 state.keyDown=true;
 await page.evaluate(id=>localStorage.setItem('beedle-private-history-sealed:'+id,'yes'),first);
 await page.reload();
 await expect(page.getByText(/Encrypted history is unavailable/)).toBeVisible();
 expect(await databases(page)).toEqual([]);
 state.keyDown=false;
 const retry=page.getByRole('button',{name:'Retry saving'});
 const unavailable=page.getByText(/Encrypted history is unavailable/);
 for(const [keySize,keyCache,keyPolicy] of [
  [32,'private, x-no-store','same-origin'],[32,'public, no-store','same-origin'],
  [32,'private, no-store','cross-origin'],[32,'no-store','same-origin'],
  [31,'private, no-store','same-origin'],[33,'private, no-store','same-origin']
 ] as const) {
  state.keyPolicy=keyPolicy;
  state.keySize=keySize; state.keyCache=keyCache;
  const attempts=state.keyReads;
  await retry.click();
  await expect.poll(()=>state.keyReads).toBe(attempts+1);
  await expect(unavailable).toBeVisible();
  expect(await databases(page)).toEqual([]);
 }
 state.keySize=32; state.keyCache='private, no-store';
 await retry.click();
 await expect(page.getByText('Chats saved on this browser')).toBeVisible();
 expect(await databases(page)).toEqual(['beedle-assistant-sealed-v1:'+first]);
 expect(state.requests).toBe(1);
});

test('opted-in tabs merge independent updates and switching to temporary locks the other tab',async({page,context})=>{
 const state=await fixture(context);
 await saveLocally(page);
 await ask(page,'First question in shared history');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await expect(page.getByText('Chats saved on this browser')).toBeVisible();
 const another=await context.newPage();
 await another.goto(page.url());
 await expect(another.getByText('Checked the question.')).toBeVisible();
 await another.getByRole('button',{name:/Rename conversation/}).first().click();
 await another.getByLabel('Conversation name').fill('First shared title');
 await page.locator('textarea').fill('Follow up in original tab');
 await Promise.all([
  another.getByText('Save name').click(),
  page.getByRole('button',{name:'Send',exact:true}).click()
 ]);
 for(const tab of [page,another]){
   await expect(tab.getByText('Checked the question.')).toHaveCount(2);
   await expect(tab.getByText('First shared title',{exact:true})).toBeVisible();
   await expect(tab.getByText('Chats saved on this browser')).toBeVisible();
 }
 await page.reload();
 await expect(page.getByText('Checked the question.')).toHaveCount(2);
 await expect(page.getByText('First shared title',{exact:true})).toBeVisible();
 const saved=await inspectStore(page);
 expect(saved.records).toHaveLength(1);
 await page.locator('.workspace-account summary').click();
 page.once('dialog',dialog=>dialog.accept());
 await page.getByText('Use temporary chats').click();
 await locked(another);
 await expect(page.getByText('Temporary chat · this tab only')).toBeVisible();
 await expect(page.locator('body')).not.toContainText('First shared title');
 expect((await inspectStore(page)).records).toEqual(saved.records);
 expect(state.requests).toBe(2);
});

test('a login redirect on a private question locks immediately and cannot forward or repeat the prompt',async({page,context})=>{
 const state=await fixture(context);
 let prompts=0, forwarded=0;
 await page.route('https://signin.invalid/**',async route=>{forwarded++;await route.abort();});
 await page.route('**/gateway/v1/api/assistant/chat',async route=>{
   prompts++;
   return route.fulfill({status:302,headers:{location:'https://signin.invalid/login'}});
 });
 await page.goto('/case-assistant');
 await ask(page,'Only the first reader should see this request');
 await locked(page);
 await expect(page.locator('body')).not.toContainText('Only the first reader');
 await expect(page.locator('textarea')).toHaveCount(0);
 expect(prompts).toBe(1);
 expect(state.requests).toBe(0);
 expect(forwarded).toBe(0);
});

test('Back after switching users cannot restore a previous question or draft',async({page,context})=>{
 const state=await fixture(context);
 await page.goto('/case-assistant');
 await ask(page,'Confidential heater question');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await page.locator('textarea').fill('Do not recover this draft');
 await page.goto('/cdn-cgi/access/logout');
 state.account=second;
 await page.goBack();
 await expect(page.getByText(/workspace is locked|Bruno · Operator/i)).toBeVisible();
 await expect(page.locator('body')).not.toContainText('Confidential heater question');
 await expect(page.locator('body')).not.toContainText('Checked the question.');
 for(const input of await page.locator('textarea').all()) await expect(input).toHaveValue('');
 expect(state.requests).toBe(1);
});

test('private session outage hides a draft until the same identity returns without resending',async({page,context})=>{
 const state=await fixture(context);
 await page.goto('/case-assistant');
 await ask(page,'Private one-time question');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 const box=page.locator('textarea');
 await box.fill('Keep this private draft');
 const outage=async()=>{
   state.outage=true;
   await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
   await expect(page.getByRole('button',{name:'Check connection'})).toBeVisible();
   await expect(box).not.toBeVisible();
   await expect(page.getByText('Private one-time question',{exact:true}).first()).not.toBeVisible();
   state.outage=false;
 };
 await outage();
 await page.getByRole('button',{name:'Check connection'}).click();
 await expect(box).toBeVisible();
 await expect(box).toHaveValue('Keep this private draft');
 await outage();
 state.account=second;
 await page.getByRole('button',{name:'Check connection'}).click();
 await locked(page);
 await expect(box).toHaveCount(0);
 await expect(page.locator('body')).not.toContainText('Private one-time question');
 expect(state.requests).toBe(1);
});

test('private session without AbortSignal.any or timeout keeps failed questions editable and never retries chat',async({page,context})=>{
 const state=await fixture(context);
 await page.addInitScript(()=>{
   for(const feature of ['any','timeout']) Object.defineProperty(AbortSignal,feature,{value:undefined});
 });
 await page.goto('/case-assistant');
 state.failChat=true;
 const box=page.locator('textarea');
 await expect(box).toBeVisible({timeout:6000});
 await ask(page,'Only once');
 await expect(box).toHaveValue('Only once');
 await expect(page.locator('.workspace-announcement')).toContainText('Question failed');
 expect(state.requests).toBe(1);
 state.failChat=false;
 await ask(page,'Question edited');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 expect(state.requests).toBe(2);
});

test('expiry clears private content even if a session recheck is offline',async({page,context})=>{
 const state=await fixture(context);
 state.seconds=4;
 await page.goto('/case-assistant');
 await page.locator('textarea').fill('Never recover after expiry');
 state.outage=true;
 await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
 await expect(page.getByRole('button',{name:'Check connection'})).toBeVisible();
 await locked(page);
 await expect(page.getByText(/sign-in ended/i)).toBeVisible();
 await expect(page.locator('textarea')).toHaveCount(0);
 await expect(page.getByRole('link',{name:'Sign in again'})).toHaveAttribute('href','/case-assistant');
});

test('revocation reaches idle saved tabs and keeps an offline draft hidden through reconnect and Back',async({page,context})=>{
 const state=await fixture(context,true);
 state.deviceHistory=true;
 // Advance the normal session poll without relying on focus or an explicit logout.
 await page.clock.install();
 await saveLocally(page);
 await ask(page,'ALPHA17 saved before removal');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await expect(page.getByText('Chats saved on this browser')).toBeVisible();
 const link=page.url();
 const copy=await context.newPage();
 await copy.goto(link);
 await expect(copy.getByText('Checked the question.')).toBeVisible();
 await copy.locator('textarea').fill('ALPHA17 unsent during outage');
 const sealed=await inspectStore(copy);
 expect(sealed.records).toHaveLength(1);
 const keyRequests:string[]=[];
 context.on('request',req=>{
   if(new URL(req.url()).pathname==='/gateway/v1/history-key')keyRequests.push(req.method());
 });
 let unavailable=true;
 await copy.route('**/gateway/v1/session',route=>unavailable
   ? route.abort('internetdisconnected') : route.fallback());
 state.denied=true;
 await page.clock.fastForward(61_000);
 await locked(page);
 await expect(copy.getByRole('button',{name:'Check connection'})).toBeVisible();
 await expect(copy.locator('textarea')).not.toBeVisible();
 await expect(copy.getByText('Checked the question.')).not.toBeVisible();
 unavailable=false;
 await copy.getByRole('button',{name:'Check connection'}).click();
 const privateText=/ALPHA17|Checked the question/;
 const verifyClosed=async(tab:Page)=>{
   await locked(tab);
   await expect(tab.locator('body')).not.toContainText(privateText);
   await expect(tab.locator('textarea')).toHaveCount(0);
 };
 await verifyClosed(copy);
 await copy.goto('/dashboard');
 await verifyClosed(copy);
 await copy.goBack();
 await verifyClosed(copy);
 await page.reload();
 await verifyClosed(page);
 expect((await inspectStore(copy)).records).toEqual(sealed.records);
 state.account=second;
 state.denied=false;
 await page.goto(link);
 await expect(page.getByText('Bruno · Researcher')).toBeVisible();
 await expect(page.locator('body')).not.toContainText(privateText);
 await expect(page.locator('textarea')).toHaveValue('');
 await verifyClosed(copy);
 expect(keyRequests).toEqual([]);
 expect(state.requests).toBe(1);
});

test('a late history key cannot unlock a notebook after removal',async({page,context})=>{
 const state=await fixture(context,true);
 state.deviceHistory=true;
 await saveLocally(page);
 await ask(page,'Private history before removal');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await expect(page.getByText('Chats saved on this browser')).toBeVisible();
 const sealed=await inspectStore(page);
 expect(sealed.records).toHaveLength(1);
 let reads=0;
 await page.route('**/gateway/v1/history-key',async route=>{
   reads++;
   state.denied=true;
   await route.fulfill({contentType:'application/octet-stream',
     headers:{'cache-control':'private, no-store','cross-origin-resource-policy':'same-origin'},
     body:Buffer.alloc(32,1)});
 });
 await page.reload();
 await locked(page);
 await expect(page.locator('body')).not.toContainText(/Private history before removal|Checked the question/);
 expect(reads).toBe(1);
 expect((await inspectStore(page)).records).toEqual(sealed.records);
});

test('a late answer after removal cannot render or enter saved history before the next session poll',async({page,context})=>{
 const state=await fixture(context,true);
 state.deviceHistory=true;
 await saveLocally(page);
 await ask(page,'Baseline before removal');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await expect(page.getByText('Chats saved on this browser')).toBeVisible();
 const link=page.url();
 // Avoid focus, page restoration and poll events between removal and the answer.
 let posts=0;
 const late='Late synthetic answer after removal';
 await page.route('**/gateway/v1/api/assistant/chat',async route=>{
   posts++;
   state.denied=true;
   await route.fulfill({json:{answer:late,scopeLabel:'Fixture',model:'fixture',retrievedCount:0,citations:[]}});
 });
 await ask(page,'In progress at removal');
 await expect(page.getByText(late,{exact:true}).or(page.getByText(/workspace is locked/i))).toBeVisible();
 await expect(page.getByText(late,{exact:true})).toHaveCount(0);
 await locked(page);
 expect(posts).toBe(1);
 state.denied=false;
 await page.goto(link);
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await expect(page.locator('body')).not.toContainText(late);
 expect(posts).toBe(1);
});

test('two encrypted tabs lose access while an answer is in flight, and the next reader cannot inherit it',async({page,context})=>{
 const state=await fixture(context,true);
 state.deviceHistory=true;
 await saveLocally(page);
 await ask(page,'ALPHA17 saved before the access change');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 await expect(page.getByText('Chats saved on this browser')).toBeVisible();
 const link=page.url();
 const copy=await context.newPage();
 await copy.goto(link);
 await expect(copy.getByText('Checked the question.')).toBeVisible();
 await copy.locator('textarea').fill('ALPHA17 private unsent draft');
 const sent:string[]=[];
 context.on('request',req=>{
   if(new URL(req.url()).pathname==='/gateway/v1/api/assistant/chat')sent.push(req.postData()??'');
 });
 let release!:()=>void;
 const pending=new Promise<void>(resolve=>{release=resolve;});
 await page.route('**/gateway/v1/api/assistant/chat',async route=>{
   await pending;
   await route.fulfill({json:{answer:'Late answer for ALPHA17',scopeLabel:'Fixture',model:'fixture',retrievedCount:0,citations:[]}});
 },{times:1});
 try {
   await ask(page,'ALPHA17 in flight');
   await expect.poll(()=>sent.length).toBe(1);
   state.denied=true;
   for(const tab of [page,copy]){
     await tab.evaluate(()=>window.dispatchEvent(new Event('focus')));
     await locked(tab);
     await expect(tab.locator('textarea')).toHaveCount(0);
     await expect(tab.locator('body')).not.toContainText(/ALPHA17|Checked the question/);
   }
 } finally { release(); }
 const reads=state.keyReads;
 await page.reload();
 await locked(page);
 state.account=second;
 state.denied=false;
 await page.goto(link);
 await expect(page.getByText('Bruno · Researcher')).toBeVisible();
 await expect(page.getByText('Temporary chat · this tab only')).toBeVisible();
 await expect(page.locator('textarea')).toHaveValue('');
 await expect(page.locator('body')).not.toContainText(/ALPHA17|Checked the question/);
 expect(state.keyReads).toBe(reads);
 await ask(page,'BRAVO83 independent question');
 await expect(page.getByText('Checked the question.')).toBeVisible();
 expect(sent).toHaveLength(2);
 expect(sent[1]).toContain('BRAVO83');
 expect(sent[1]).not.toContain('ALPHA17');
 await locked(copy);
 state.account=first;
 await copy.reload();
 await expect(copy.getByText('ALPHA17 saved before the access change',{exact:true})).toBeVisible();
 await expect(copy.getByText('Checked the question.')).toHaveCount(1);
 await expect(copy.locator('textarea')).toHaveValue('');
 await expect(copy.locator('body')).not.toContainText(/Late answer for ALPHA17|BRAVO83|private unsent draft/);
 expect(sent).toHaveLength(2);
});
