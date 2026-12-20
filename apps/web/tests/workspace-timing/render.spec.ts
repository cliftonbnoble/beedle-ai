import { test,expect,type Page } from '@playwright/test';
import {answer,question,results} from '../workspace/fixtures';

// Time only synthetic queries on loopback. No traces, screenshots or user data.
// Each sample ends at the next paint opportunity after new visible content.
async function sample(page:Page,assistant:boolean,turn:number) {
  const selector=assistant?'textarea':'.search-query-input';
  await page.locator(selector).fill(assistant?question:turn?'notice':'repair');
  const button=page.getByRole('button',{name:assistant?'Send':'Search',exact:true});
  await expect(button).toBeEnabled();
  return button.evaluate((el,{assistant,turn})=>new Promise<number>((resolve,reject)=>{
    const start=performance.now();
    const clock=setTimeout(()=>{observer.disconnect();reject(Error('No usable content'));},5000);
    const observer=new MutationObserver(()=>{
      const target=assistant?document.querySelectorAll('.assistant-turn.is-assistant')[turn]?.querySelector('blockquote')
        :document.querySelector('.search-result-card__title');
      if(!target?.getClientRects().length || !target.textContent?.includes(assistant?'loss of heat':turn?'Warm result':'First result'))return;
      observer.disconnect();
      requestAnimationFrame(()=>requestAnimationFrame(()=>{clearTimeout(clock);resolve(performance.now()-start);}));
    });
    observer.observe(document.body,{subtree:true,childList:true,characterData:true});
    if(!(el instanceof HTMLButtonElement))throw Error('Expected a submit button');
    el.click();
  }),{assistant,turn});
}

test('optimized workspace first and repeat UI response on a fixed local fixture',async({browser,baseURL})=>{
  test.setTimeout(180000);
  expect(baseURL).toBe('http://127.0.0.1:5829');
  const variant=process.env.NEXT_PUBLIC_WORKSPACE_ANSWERS==='classic'?'classic':'cards';
  const times:Record<string,number[]>={};
  for(let run=0;run<20;run++){
    const context=await browser.newContext({baseURL,serviceWorkers:'block',reducedMotion:'reduce'});
    try{
      let answers=0,queries=0;
      await context.route('**/*',async route=>{
        const url=new URL(route.request().url());
        if(url.origin!==baseURL)return route.abort();
        if(!url.pathname.startsWith('/gateway/'))return route.continue();
        if(url.pathname.endsWith('/session'))return route.fulfill({json:{account:'c'.repeat(64),name:'Reader',operator:false,expiresAt:Date.now()+3600000}});
        if(url.pathname.endsWith('/chat')){answers++;return route.fulfill({json:answer});}
        if(url.pathname.endsWith('/search')){
          const label=queries++?'Warm result':'First result';
          return route.fulfill({json:{query:route.request().postDataJSON().query,corpusMode:'trusted_plus_provisional',total:2,
            tierCounts:{trusted:2,provisional:0},results:results.map(row=>({...row,title:label+' '+row.title}))}});
        }
        return route.abort();
      });
      const page=await context.newPage();
      for(const feature of ['search','case-assistant']) {
        await page.goto('/'+feature);
        const assistant=feature==='case-assistant';
        await expect(page.getByText('Reader · Researcher')).toBeVisible();
        for(const turn of [0,1]) {
          const value=await sample(page,assistant,turn);
          if(assistant)await expect(page.locator('.research-reply')).toHaveCount(variant==='cards'?turn+1:0);
          (times[feature+(turn?'-repeat':'-first')]??=[]).push(value);
        }
      }
      expect({answers,queries}).toEqual({answers:2,queries:2});
    }finally{await context.close();}
  }
  for(const [kind,values] of Object.entries(times)){
    values.sort((a,b)=>a-b);
    console.log(JSON.stringify({variant,kind,count:values.length,medianMs:Math.round((values[9]!+values[10]!)/2),p95Ms:Math.round(values[18]!)}));
  }
});
