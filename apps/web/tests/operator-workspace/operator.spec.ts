import {test,expect} from '@playwright/test';

test('the separate operator portal uses only tab memory and locks on operator denial without resending',async({page,context})=>{
  await page.emulateMedia({reducedMotion:'reduce'});
  const account='a'.repeat(64);
  let allowed=false,calls=0,keys=0;
  await context.route('**/*',async route=>{
    const url=new URL(route.request().url());
    if(url.hostname!=='127.0.0.1')return route.abort();
    if(url.pathname==='/ingest/workspace-session')return route.fulfill({json:{name:'Staff',account,deviceHistory:true,operator:allowed,expiresAt:Date.now()+300000}});
    if (url.pathname.endsWith('/history-key')) {keys++;return route.abort();}
    if(url.pathname==='/ingest/assistant/chat') {
      calls++;
      expect(route.request().headers()['x-beedle-account']).toEqual(account);
      if (calls>1)return route.fulfill({status:403,json:{error:'Operator access required'}});
      return route.fulfill({json:{answer:'Operator example.',scopeLabel:'Test',model:'fixture',retrievedCount:0,citations:[]}});
    }
    return route.continue();
  });
  await page.addInitScript(key=>{
    localStorage.setItem('beedle-private-history:'+key,'yes');
    localStorage.setItem('beedle-private-history-sealed:'+key,'yes');
  },account);
  const locked=page.getByText(/workspace is locked/);
  await page.goto('/case-assistant');
  await expect(locked).toBeVisible();
  allowed=true;await page.reload();
  await expect(page.getByText('Staff · Operator')).toBeVisible();
  await expect(page.getByText('Remember future chats')).toHaveCount(0);
  const ask=async()=>{
    await page.locator('textarea').fill('Private operator question');
    await page.getByRole('button',{name:'Send',exact:true}).click();
  };
  await page.evaluate(()=>{
    const initial=Element.prototype.scrollTo;
    Element.prototype.scrollTo=function(this: Element, ...args: [ScrollToOptions] | [number,number]){
      if(typeof args[0]==='object' && args[0]?.behavior==='smooth') document.body.dataset.smooth='yes';
      Reflect.apply(initial,this,args);
    } as typeof initial;
  });
  await ask();
  await expect(page.getByText('Operator example.')).toBeVisible();
  expect(await page.locator('body').getAttribute('data-smooth')).toBeNull();
  expect(await page.evaluate(async()=>await indexedDB.databases())).toEqual([]);
  await page.reload();
  await expect(page.locator('textarea')).toBeVisible();
  await expect(page.getByText('Private operator question')).toHaveCount(0);
  await ask();await expect(locked).toBeVisible();expect(calls).toBe(2);expect(keys).toBe(0);
});
