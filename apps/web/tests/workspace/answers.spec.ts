import { test, expect, type Page } from '@playwright/test';
import AxeBuilder from '@axe-core/playwright';

import {question,quote,denial,answer} from './fixtures';

async function ready(page:Page) {
 const calls:Array<{filters:{documentIds?:string[]};messages:Array<{content:string}>}>=[];
 await page.route('**/*',async route=>{
   const {pathname,hostname}=new URL(route.request().url());
   if (hostname!=='127.0.0.1')return route.abort();
   if (!pathname.startsWith('/gateway/'))return route.continue();
   if (pathname.endsWith('/session'))return route.fulfill({json:{account:'a'.repeat(64),name:'Test reader',operator:false,expiresAt:Date.now()+3600000}});
   if (!pathname.endsWith('/chat'))return route.abort();
   const body=route.request().postDataJSON();
   calls.push(body);
   const text=body.messages.at(-1).content;
   if(text==='Please wait for me') await new Promise(r=>setTimeout(r,1400));
   if(text==='Unknown question'||text==='Was notice given?')return route.fulfill({json:{answer:'No matching orders were retrieved.',assessmentVersion:'claims-1',
     scopeLabel:'Focused',model:'fixture',retrievedCount:0,citations:[],fallbackReason:'no_evidence'}});
   if(text==='repair notice Alpha')return route.fulfill({json:{...answer,
     answer:denial+' [S2]',claims:[answer.claims[1]],citations:[answer.citations[1]],
     retrievedSources:answer.citations,retrievedCount:2,omittedClaims:[],evidenceStatus:'retrieved_excerpts',
     referenceContext:{...answer.referenceContext,referenceDocumentIds:['alpha','beta'],activeDocumentIds:['beta']}}});
   if(text==='Long passage' || text==='No model available'){
     const long='The board did not grant a rent reduction. '+('The disputed request concerned heat. '.repeat(40));
     const verbatim=text==='Long passage'?long.slice(0,1200):denial;
     const row=answer.claims[1]!;
     const excerpt={...row,text:verbatim,evidence:[{...row.evidence[0]!,excerpt:verbatim,quote:verbatim,end:verbatim.length}]};
     return route.fulfill({json:{...answer,answer:verbatim+' [S2]',claims:[excerpt],citations:[answer.citations[1]],
       evidenceStatus:'retrieved_excerpts',model:'grounded-extractive-fallback',
       fallbackReason:text==='Long passage'?'qualifier_not_preserved':'budget_unavailable',
       omittedClaims:text==='Long passage'?[{reason:'qualifier_not_preserved',count:1}]:[]}});
   }
   return route.fulfill({json:answer});
 });
 await page.goto('/case-assistant');
 await expect(page.locator('textarea')).toBeEnabled();
 return calls;
}
async function ask(page:Page,text:string) {
 await page.locator('textarea').fill(text);
 await page.locator('textarea').press('Enter');
}
test('actual citation mapping, distinct same-docket sources and deliberate focus with zero extra calls',async({page})=>{
 const calls=await ready(page);
 await ask(page,question);
 await expect(page.locator('.research-case')).toHaveCount(2);
 await expect(page.locator('.research-case').nth(1)).toContainText('Unreviewed record');
 await expect(page.locator('.research-case').first()).not.toContainText('Unreviewed record');
 await expect(page.locator('.workspace-announcement')).toContainText('Answer ready');
 await expect(page.locator('.research-case time')).toHaveText('2024-02-29');
 await expect(page.getByText(denial,{exact:true})).toHaveCount(1);
 await expect(page.getByText(quote,{exact:true})).toBeVisible();
 await expect(page.getByText(/1 generated claim was left/)).toBeVisible();
 await expect(page.getByText(/Also retrieved ·/)).not.toBeVisible();
 await page.getByText('How I searched',{exact:true}).click();
 await expect(page.getByText('Case 3 · Also retrieved')).toBeVisible();
 await expect(page.locator('.research-method a')).toHaveCount(1);
 const reader=page.getByText('Read passage').first();
 await expect(reader).toHaveAttribute('href','/search/decision/alpha?corpusMode=trusted_only#order-p1');
 await expect(page.getByText('Open original').first()).toHaveAttribute('href','/gateway/v1/source/alpha');
 await page.getByText('Ask about this case').first().click();
 await page.getByText('Compare with focused').click();
 await page.getByText('Compare remedies').click();
 await expect(page.locator('textarea')).toHaveValue(/Compare the remedies/);
 expect(calls).toHaveLength(1);
 await page.locator('textarea').press('Shift+Enter');
 expect(calls).toHaveLength(1);
 await ask(page,'Unknown question');
 await expect(page.getByText(/couldn’t find a supporting passage/)).toBeVisible();
 expect(calls[1]?.filters.documentIds).toEqual(['alpha','beta']);
 await page.getByText('Clear active filters').click();
 await page.getByText('Edit question').click();
 await expect(page.locator('textarea')).toHaveValue('Unknown question');
 await page.getByText('Search these words').click();
 await expect(page).toHaveURL(/\/search$/);
 await expect(page.locator('.search-query-input')).toHaveValue('Unknown question');
 expect(calls).toHaveLength(2);
});
test('stop waiting recovers draft, drops late answers and excludes the abandoned exchange from context',async({page})=>{
 const sent=await ready(page);
 await ask(page,'Please wait for me');
 await expect.poll(()=>sent.length).toBe(1);
 await page.getByText('Stop waiting').click();
 await expect(page.locator('textarea')).toHaveValue('Please wait for me');
 await ask(page,question);
 await expect(page.locator('.research-case')).toHaveCount(2);
 await expect(page.locator('.research-case time')).toHaveText('2024-02-29');
 await expect(page.getByText(/Stopped waiting/)).toBeVisible();
 expect(sent[1]?.messages.map(m=>m.content)).toEqual([question]);
});
test('quotation cards stay reachable at mobile and desktop widths',async({page})=>{
 await ready(page);await ask(page,question);
 await expect(page.locator('.research-case')).toHaveCount(2);
 await expect(page.locator('.research-case time')).toHaveText('2024-02-29');
 for(const width of [320,390,1280]) {
   await page.setViewportSize({width,height:820});
   const overflow=await page.evaluate(()=>[document.documentElement,...document.querySelectorAll('.research-case,.assistant-scroller,.assistant-composer')].filter(el=>el.scrollWidth>el.clientWidth+2).map(el=>el.tagName+'.'+el.className));
   expect(overflow).toEqual([]);
   await expect(page.getByText('Compare remedies')).toBeVisible();
   await page.evaluate(()=>new Promise<void>(r=>requestAnimationFrame(()=>requestAnimationFrame(()=>r()))));
   if(process.env.WORKSPACE_SHOTS) await page.screenshot({path:process.env.WORKSPACE_SHOTS+'/answer-'+width+'.png',fullPage:true});
 }
 const issues=(await new AxeBuilder({page}).withTags(['wcag2a','wcag2aa','wcag21aa']).analyze()).violations;
 expect(issues.map(issue=>[issue.id,issue.nodes.map(n=>n.target)])).toEqual([]);
});

test('short screens keep the composer and keyboard actions usable with reduced motion',async({page})=>{
 await page.emulateMedia({reducedMotion:'reduce'});
 await page.setViewportSize({width:320,height:568});
 const sent=await ready(page);
 const input=page.getByRole('textbox',{name:'Ask a question about the decisions'});
 await expect(input).toBeInViewport({ratio:1});
 await input.fill('Please wait for me');
 await input.press('Enter');
 await expect(page.locator('.workspace-announcement')).toHaveText('Searching decisions…');
 const progress=page.locator('.assistant-bubble__body [aria-hidden=true]').last();
 await expect(progress).toBeVisible();
 expect(await progress.evaluate(el=>el.getAnimations({subtree:true}).length)).toBe(0);
 await expect(page.locator('.research-case')).toHaveCount(2);
 for(const [width,height] of [[320,568],[390,667],[640,480],[768,1024]] as const) {
   await page.setViewportSize({width,height});
   await expect(input).toBeInViewport({ratio:1});
   await expect(page.getByText('Research filters',{exact:true})).toBeInViewport({ratio:1});
   const dimensions=await page.evaluate(()=>({
     pageWidth:document.documentElement.scrollWidth,
     conversationHeight:document.querySelector('.assistant-scroller')!.clientHeight,
     top:scrollY
   }));
   expect(dimensions.pageWidth).toBeLessThanOrEqual(width);
   expect(dimensions.conversationHeight).toBeGreaterThan(100);
   expect(dimensions.top).toBe(0);
 }
 await page.setViewportSize({width:390,height:667});
 await input.focus();
 await page.keyboard.press('Tab');
 const filters=page.getByText('Research filters',{exact:true});
 await expect(filters).toBeFocused();
 await page.keyboard.press('Enter');
 await page.keyboard.press('Tab');
 await expect(page.getByLabel('Judge filters')).toBeFocused();
 await page.keyboard.press('Tab');
 const add=page.getByRole('button',{name:/Add Index Code/i});
 await expect(add).toBeFocused();
 await page.keyboard.press('Enter');
 await expect(page.getByRole('dialog')).toBeVisible();
 await expect(page.getByLabel('Filter index codes')).toBeFocused();
 await page.keyboard.press('Escape');
 await expect(add).toBeFocused();
 expect(sent).toHaveLength(1);
});

test('one excerpt and a separate retrieved case stay distinct and a single-case restriction can be cleared',async({page})=>{
 const sent=await ready(page);
 await ask(page,'repair notice Alpha');
 const reply=page.locator('.research-reply').first();
 await expect(reply.getByText('1 quoted · 2 retrieved')).toBeVisible();
 await expect(reply.locator('.research-case')).toHaveCount(1);
 await reply.getByText('How I searched',{exact:true}).click();
 await expect(reply.getByRole('link',{name:'Case 1 · Heating service'})).toHaveAttribute('href',/\/decision\/alpha\?/);
 await reply.getByText('Ask about this case').click();
 await expect(page.getByText(/Focused decision · Test 101 · Plumbing maintenance/)).toBeVisible();
 await expect(page.getByText('Focus searches selected passages from these decisions.')).toBeVisible();
 await ask(page,'Was notice given?');
 await expect(page.getByText(/couldn’t find a supporting passage/)).toBeVisible();
 expect(sent[1]?.filters.documentIds).toEqual(['beta']);
 await page.getByRole('button',{name:/Clear focus on Test 101/}).click();
 await expect(page.getByText(/Focused decision/)).toHaveCount(0);
 await ask(page,'Unknown question');
 await expect.poll(()=>sent.length).toBe(3);
 expect(sent[2]?.filters.documentIds).toBeUndefined();
});

test('reviewed source chips show the actual citation and bring the exact quotation into focus',async({page})=>{
 const sent=await ready(page);
 await ask(page,question);
 const reply=page.locator('.research-reply');
 await expect(reply.getByText('2 quoted · 3 retrieved')).toBeVisible();
 await expect(reply.getByText(/may reach a different result/)).toBeVisible();
 const chip=reply.getByRole('button',{name:/Case 1 · Test 101/});
 await chip.click();
 const passage=reply.locator('blockquote').first();
 await expect(passage).toBeFocused();
 await expect(passage).toHaveText(quote);
 await expect(reply.getByText(denial,{exact:true})).toBeVisible();
 await expect(reply.getByText('Granted',{exact:true})).toHaveCount(0);
 expect(sent).toHaveLength(1);
});

test('reviewed excerpts label a budget failure without presenting a ruling or repeating the passage',async({page})=>{
 const sent=await ready(page);
 await ask(page,'No model available');
 await expect(page.getByText(/answer budget/)).toBeVisible();
 await expect(page.getByText('Passages from the decisions')).toBeVisible();
 await expect(page.locator('.research-lead')).toHaveCount(0);
 await expect(page.getByText(denial,{exact:true})).toHaveCount(1);
 await expect(page.getByText('Read passage')).toHaveCount(1);
 await expect(page.getByText('Open original')).toHaveCount(1);
 await expect(page.getByText('Ask about this case')).toHaveCount(1);
 expect(sent).toHaveLength(1);
});

test('reviewed long text keeps the full passage, conditions and actions accessible on mobile',async({page})=>{
 await page.setViewportSize({width:390,height:844});
 const sent=await ready(page);
 await ask(page,'Long passage');
 await expect(page.getByText(/condition, exception or attribution/)).toBeVisible();
 for(const width of [390,320]) {
   await page.setViewportSize({width,height:width===390?844:568});
   const more=page.getByRole('button',{name:'Show full quotation'});
   await expect(more).toHaveAttribute('aria-expanded','false');
   await more.click();
   const passage=page.locator('.research-case blockquote');
   expect((await passage.textContent())?.length).toBe(1200);
   await expect(page.locator('.research-case blockquote')).toHaveCount(1);
   await page.getByRole('button',{name:'Show less'}).click();
   const card=page.locator('.research-case');
   expect(await card.evaluate(el=>el.scrollWidth<=el.clientWidth+1)).toBe(true);
   for(const action of await card.locator('a,button').all()){
     // Check keyboard and pointer access after the quote collapses.
     await action.focus();
     await expect(action).toBeFocused();
     await action.click({trial:true});
     await expect(action).toBeInViewport();
     expect((await action.boundingBox())!.height).toBeGreaterThanOrEqual(44);
   }
 }
 expect(sent).toHaveLength(1);
});
