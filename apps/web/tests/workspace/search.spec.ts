import {test,expect} from '@playwright/test';

import {results} from './fixtures';

test('research from results and reader uses approved filters and IDs, never triggers an automatic answer',async({page})=>{
 const sent:Array<{filters:{documentIds:string[]};trustedOnly?:boolean}>=[];
 await page.route('**/*',async route=>{
   const {hostname,pathname}=new URL(route.request().url());
   if(hostname!=='127.0.0.1')return route.abort();
   if(!pathname.startsWith('/gateway/'))return route.continue();
   if(pathname.endsWith('/session'))return route.fulfill({json:{account:'c'.repeat(64),name:'Reader',operator:false,expiresAt:Date.now()+3600000}});
   if(pathname.endsWith('/search'))return route.fulfill({json:{query:'repair notice',corpusMode:'trusted_plus_provisional',total:2,
      tierCounts:{trusted:2,provisional:0},results}});
   if(pathname.endsWith('/chunks'))return route.fulfill({json:{document:{...results[0],jurisdiction:'Test',sections:[],
      validReferences:{indexCodes:[],rulesSections:[],ordinanceSections:[]}},chunks:[]}});
   if(pathname.endsWith('/dashboard'))return route.fulfill({json:{searchableDecisionCount:2}});
   if(pathname.endsWith('/chat')){
     sent.push(route.request().postDataJSON());
     return route.fulfill({json:{answer:'No matching evidence.',assessmentVersion:'claims-1',scopeLabel:'Test',model:'fixture',retrievedCount:0,citations:[]}});
   }
   return route.abort();
 });
 await page.goto('/dashboard');
 await expect(page.getByText(/Chats stay in this tab until it closes or your session ends/)).toBeVisible();
 await expect(page.getByText(/return to a saved conversation/)).toHaveCount(0);
 await expect(page.getByRole('link',{name:'Open Uploads'})).toHaveCount(0);
 await page.getByRole('link',{name:'Open Search'}).click();
 await page.locator('.search-query-input').fill('repair notice');
 await page.getByRole('button',{name:'Search',exact:true}).click();
 await expect(page.getByText('Top match',{exact:true})).toBeVisible();
 await expect(page.getByText('50% relative match')).toBeVisible();
 expect(page.url()).not.toContain('repair');
 await page.getByText('Select for Assistant',{exact:true}).first().click();
 await page.getByText('Select for Assistant',{exact:true}).click();
 await page.getByText('Compare selected (2)').click();
 await expect(page.locator('textarea')).toHaveValue(/Compare the facts/);
 expect(sent).toHaveLength(0);
 await expect(page.getByText('Focused decision · F-00')).toBeVisible();
 await page.getByRole('button',{name:'Send',exact:true}).click();
 await expect.poll(()=>sent.length).toBe(1);
 expect(sent[0]?.filters.documentIds).toEqual(['Alpha','Beta']);
 await page.getByRole('link',{name:'Dashboard'}).click();
 await expect(page.getByText('Continue a conversation')).toBeVisible();
 await expect(page.locator('.recent-chats a')).toHaveCount(1);
 await expect(page.getByRole('link',{name:'Open Uploads'})).toHaveCount(0);
 await page.goto('/search/decision/Alpha?decisionSeries=T&corpusMode=trusted_only');
 await expect(page.getByText('Open source document')).toHaveAttribute('href','/gateway/v1/source/Alpha');
 await page.getByText('Ask about this decision').click();
 await expect(page.locator('textarea')).toHaveValue(/What did the decision order/);
 expect(sent).toHaveLength(1);
 await page.getByRole('button',{name:'Send',exact:true}).click();
 await expect.poll(()=>sent.length).toBe(2);
 expect(sent[1]?.filters).toMatchObject({documentIds:['Alpha'],decisionSeries:'T'});
 expect(sent[1]?.trustedOnly).toBe(true);
});

test('names stay out of private links, reach the reader in memory and expire with the source tab',async({page,context})=>{
 let submitted:string[]=[];
 let applied:string[]=[];
 await context.route('**/*',async route=>{
  const {hostname,pathname}=new URL(route.request().url());
  if(hostname!=='127.0.0.1')return route.abort();
  if(!pathname.startsWith('/gateway/'))return route.continue();
  if(pathname.endsWith('/session'))return route.fulfill({json:{account:'c'.repeat(64),name:'Reader',operator:false,expiresAt:Date.now()+3600000}});
  if(pathname.endsWith('/search')){
    applied=route.request().postDataJSON().filters.judgeNames;
    return route.fulfill({json:{query:'repair notice',corpusMode:'trusted_plus_provisional',total:2,
      tierCounts:{trusted:2,provisional:0},results}});
  }
  if(pathname.endsWith('/chunks'))return route.fulfill({json:{document:{...results[0],jurisdiction:'Test',sections:[],
    validReferences:{indexCodes:[],rulesSections:[],ordinanceSections:[]}},chunks:[]}});
  if(pathname.endsWith('/chat')){
    submitted=route.request().postDataJSON().filters.judgeNames;
    return route.fulfill({json:{answer:'Fixture',scopeLabel:'Test',model:'fixture',retrievedCount:0,citations:[]}});
  }
  return route.abort();
 });
 await page.goto('/search');
 await page.getByRole('button',{name:'Choose judges'}).click();
 await page.locator('#judge-filter-options').getByRole('button',{name:'Clear'}).click();
 await page.locator('#judge-filter-options input[type=checkbox]').first().check();
 await page.locator('.search-query-input').fill('repair notice');
 await page.getByRole('button',{name:'Search',exact:true}).click();
 const link=page.locator('.search-open-decision-btn').first();
 await expect(link).toBeVisible();
 expect(applied).toHaveLength(1);
 const href=await link.getAttribute('href');
 expect(page.url()).toMatch(/\/search$/);
 expect(href).toContain('filters=');
 expect(href).not.toMatch(/judgeName|repair|partyName/);
 const [reader]=await Promise.all([context.waitForEvent('page'),link.click()]);
 await reader.getByText('Ask about this decision').click();
 await expect(reader.locator('textarea')).toHaveValue(/What did the decision order/);
 await reader.getByRole('button',{name:'Send',exact:true}).click();
 await expect.poll(()=>submitted).toEqual(applied);
 await page.close();
 await reader.goto(href!);
 await expect(reader.getByText(/Private filters are unavailable/)).toBeVisible();
 await expect(reader.getByText('Ask about this decision')).toHaveCount(0);
});
