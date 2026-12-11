import { test, expect, type Page } from '@playwright/test';
import AxeBuilder from '@axe-core/playwright';

const api = 'http://127.0.0.1:8819';
// The test server's parser splits a decision into its own fixed sections, so the reader's response is rewritten
// into the shape the restored corpus has: a caption stored as table rows over several sections, a rent table,
// a numbered paragraph stored as a heading, and an order. Every name and number is invented.
const LONG = 'The hearing officer reviewed the lease, the rent ledger and the photographs of the window that each side submitted. ';
const SOURCE = '# Findings of Fact\n\nThe bedroom window leaked from March to May.\n\n# Conclusions of Law\n\nThe window leak was a decrease in housing services.';
const SECTIONS = [
  { id: 'law_construed', heading: 'Law Construed', paragraphs: ['Ordinance Sections: 37.2(g)'] },
  { id: 'board', heading: 'RESIDENTIAL RENT STABILIZATION AND ARBITRATION BOARD', paragraphs: ['CITY AND COUNTY OF SAN FRANCISCO', '--- | ---',
    'IN RE: 100 EXAMPLE STREET, #1 | CASE NO. T000001', 'PAT SAMPLE, | HEARING: JANUARY 2, 2020'] },
  { id: 'tenant_petitioner', heading: 'TENANT PETITIONER,', paragraphs: ['and |', 'SAMPLE PROPERTIES LLC, )'] },
  { id: 'introduction', heading: 'INTRODUCTION', paragraphs: [LONG.repeat(3)] },
  { id: 'findings_of_fact', heading: 'FINDINGS OF FACT', paragraphs: ['The bedroom window leaked from March to May. ' + LONG.repeat(2),
    'ITEM | YEAR 1 | YEAR 2', '--- | --- | ---', 'Garbage | $1,200.00 | $1,250.00', 'Water | $900.00 | $950.00'] },
  { id: 'finding_2', heading: '2. The landlord received written notice of the window leak on March 3.', paragraphs: ['The landlord repaired the window frame in June.'] },
  { id: 'conclusions_of_law', heading: 'CONCLUSIONS OF LAW', paragraphs: ['The window leak was a substantial decrease in housing services. ' + LONG, ...Array(8).fill(LONG.repeat(3))] },
  { id: 'order', heading: 'ORDER', paragraphs: ['1. Petition T000001 is granted.', '2. The landlord shall refund $120.00.'] }
];
const chunkId = (sectionId: string) => 'chunk_layout_' + sectionId;

/** Serves the synthetic sections in place of the stored ones, and points the search matches at two of them. */
async function corpusShapedDecision(page: Page) {
  await page.route(url => url.pathname === '/decisions/' + documentId + '/chunks', async route => {
    const response = await route.fetch(), body = await response.json();
    const [section] = body.document.sections, [chunk] = body.chunks;
    const sections = SECTIONS.map((entry, index) => ({ ...section, sectionId: entry.id, canonicalKey: entry.id, heading: entry.heading, sectionOrder: index, paragraphCount: entry.paragraphs.length }));
    const chunks = SECTIONS.map(entry => ({ ...chunk, chunkId: chunkId(entry.id), sectionLabel: entry.heading, paragraphAnchorStart: entry.id + '-p1',
      paragraphAnchorEnd: entry.id + '-p' + entry.paragraphs.length, sourceText: entry.paragraphs.join('\n\n'), provenance: { ...chunk.provenance, sectionId: entry.id } }));
    await route.fulfill({ response, json: { ...body, document: { ...body.document, sections }, chunks } });
  });
  await page.route(api + '/search', async route => {
    if (route.request().method() !== 'POST') return route.continue();
    const response = await route.fetch(), body = await response.json();
    const own = body.results.filter((row: { documentId: string }) => row.documentId === documentId);
    expect(own.length).toBeGreaterThan(0);
    const results = ['findings_of_fact', 'conclusions_of_law'].map((sectionId, index) => ({ ...own[0], chunkId: chunkId(sectionId), matchedPassage: undefined,
      primaryAuthorityPassage: undefined, supportingFactPassage: undefined, rank: index + 1 }));
    await route.fulfill({ response, json: { ...body, results, total: results.length } });
  });
}

let documentId = '';
test.beforeAll(async ({ request }) => {
  const ingest = await request.post(api + '/ingest/decision', { data: { idempotencyKey: crypto.randomUUID(), fileType: 'decision_docx', jurisdiction: 'Test',
    title: 'Rent Board case ReaderLayout', citation: 'T-READERLAYOUT', performVectorUpsert: false,
    sourceFile: { filename: 'ReaderLayout.md', mimeType: 'text/markdown', bytesBase64: Buffer.from(SOURCE).toString('base64') } } });
  expect(ingest.status()).toBe(201);
  documentId = (await ingest.json()).documentId;
  expect((await request.post(api + '/__test/publish-provisional', { data: { documentId } })).status()).toBe(200);
});

const readerUrl = (query = 'window leak') => '/search/decision/' + encodeURIComponent(documentId) + '?query=' + encodeURIComponent(query);

async function audit(page: Page) {
  const result = await new AxeBuilder({ page }).include('main')
    .withTags(['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa', 'wcag22aa']).analyze();
  expect(result.violations).toEqual([]);
}

test('the reader shows the caption, tables and order as the decision prints them, in a readable column', async ({ page }) => {
  await page.setViewportSize({ width: 1440, height: 900 });
  await corpusShapedDecision(page);
  await page.goto(readerUrl());
  await expect(page.getByRole('region', { name: 'Search context' })).toContainText('Search matches loaded');
  const reader = page.locator('.decision-reader');

  const caption = page.locator('.decision-reader__caption');
  await expect(caption).toContainText('CASE NO. T000001');
  expect(await caption.innerText()).not.toMatch(/\||---/);

  const outline = page.getByRole('complementary', { name: 'Decision outline' });
  await expect(outline.getByRole('list').first().getByRole('link')).toHaveText(['Caption', 'Law Construed', 'Introduction', /^Findings of Fact/, /^Conclusions of Law/, 'Order']);
  // The numbered paragraph stored as a heading reads as text of the findings.
  await expect(reader.locator('section').filter({ has: page.getByRole('heading', { name: 'Findings of Fact', exact: true }) }))
    .toContainText('The landlord received written notice of the window leak on March 3.');

  const table = reader.getByRole('table');
  await expect(table.getByRole('columnheader')).toHaveText(['ITEM', 'YEAR 1', 'YEAR 2']);
  await expect(table.getByRole('row').nth(1)).toContainText('$1,200.00');
  await expect(page.getByRole('complementary', { name: 'The order, as written' })).toContainText('1. Petition T000001 is granted.');

  // About 70 characters a line.
  const perLine = await reader.locator('.decision-reader__paragraph').filter({ hasText: 'The hearing officer reviewed' }).first().evaluate(paragraph => {
    const lines = Math.round(paragraph.getBoundingClientRect().height / parseFloat(getComputedStyle(paragraph).lineHeight));
    return paragraph.textContent!.length / lines;
  });
  expect(perLine).toBeGreaterThan(55);
  expect(perLine).toBeLessThan(80);

  // Next goes to a matched passage, says which, and moves focus there.
  await page.getByRole('button', { name: 'Next matched passage' }).click();
  await expect(outline.getByRole('status')).toHaveText('Passage 1 of 2');
  const focused = page.locator(':focus');
  await expect(focused).toHaveClass(/is-matched/);
  expect(await focused.evaluate(element => Math.round(element.getBoundingClientRect().top))).toBeLessThan(60);
  await expect(outline.getByRole('link', { name: /^Findings of Fact/ })).toHaveAttribute('aria-current', 'location');
  await audit(page);
});

test('on a phone the outline folds into a bar that stays above the text', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await corpusShapedDecision(page);
  await page.goto(readerUrl());
  await expect(page.getByRole('region', { name: 'Search context' })).toContainText('Search matches loaded');
  const toggle = page.getByRole('button', { name: 'Contents' });
  await expect(toggle).toHaveAttribute('aria-expanded', 'false');
  await expect(page.locator('#decision-outline-list')).toBeHidden();
  await page.getByRole('button', { name: 'Next matched passage' }).click();
  const bar = await page.locator('.decision-outline').boundingBox();
  const passageTop = await page.locator(':focus').evaluate(element => element.getBoundingClientRect().top);
  expect(passageTop).toBeGreaterThanOrEqual(bar!.y + bar!.height - 1);
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await toggle.click();
  await expect(toggle).toHaveAttribute('aria-expanded', 'true');
  await page.locator('#decision-outline-list').getByRole('link', { name: 'Order', exact: true }).click();
  await expect(toggle).toHaveAttribute('aria-expanded', 'false');
  await expect(page.locator(':focus')).toHaveAttribute('id', /.+/);
  await audit(page);
});
