import {test,expect} from '@playwright/test';
import {answer,question,quote} from './fixtures';

test('classic rollback keeps signed-in evidence, same-origin links and denial on session loss',async({page,baseURL})=>{
 let signed=true, calls=0;
 const account='4'.repeat(64);
 await page.route('**/*',async route=>{
   const req=route.request(),url=new URL(req.url());
   if(url.origin!==baseURL)return route.abort();
   if(!url.pathname.startsWith('/gateway/'))return route.continue();
   if(!signed)return route.fulfill({status:401,json:{}});
   if(url.pathname==='/gateway/v1/session')return route.fulfill({json:{account,name:'Reader',operator:false,expiresAt:Date.now()+3600000}});
   if(url.pathname==='/gateway/v1/api/assistant/chat' && req.headers()['x-beedle-account']===account){
     calls++;
     return route.fulfill({json:answer});
   }
   return route.abort();
 });
 await page.goto('/case-assistant');
 await expect(page.getByText('Reader · Researcher')).toBeVisible();
 const box=page.locator('textarea');
 await box.fill(question);
 await box.press('Enter');
 const result=page.locator('.assistant-turn.is-assistant');
 await expect(result.getByText(quote,{exact:true}).first()).toBeVisible();
 await expect(result.locator('.research-reply')).toHaveCount(0);
 await expect(page.locator('a[href*="old.invalid"]')).toHaveCount(0);
 await expect(page.getByRole('link',{name:'Uploads'})).toHaveCount(0);
 signed=false;
 await page.evaluate(()=>window.dispatchEvent(new Event('focus')));
 await expect(page.getByText(/workspace is locked/i)).toBeVisible();
 await expect(box).toHaveCount(0);
 await expect(page.locator('body')).not.toContainText(quote);
 expect(calls).toBe(1);
});
