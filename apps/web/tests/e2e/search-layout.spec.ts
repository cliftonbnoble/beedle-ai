import { test, expect, type Page } from '@playwright/test';
import AxeBuilder from '@axe-core/playwright';

const api = 'http://127.0.0.1:8819';
const searchBox = (page: Page) => page.getByRole('textbox', { name: 'Search', exact: true });
const searchButton = (page: Page) => page.getByRole('button', { name: 'Search', exact: true });
const filterRail = (page: Page) => page.getByRole('complementary', { name: 'Search filters' });
const seriesOption = (page: Page, label: string) =>
  filterRail(page).locator('.search-series-filter__options label').filter({ hasText: new RegExp('^' + label + '$') });

// A synthetic passage, long enough that the result list shows a short preview of it.
const SENTENCE = 'The hearing officer reviewed the lease, the rent ledger and the notices that each side submitted before the hearing. ';
const CLOSING = 'The closing sentence of the synthetic passage.';
const LONG_PREVIEW = SENTENCE.repeat(4) + 'The tenant gave the landlord written repair notice about the heater in January. ' + SENTENCE.repeat(4) + CLOSING;

async function audit(page: Page) {
  const result = await new AxeBuilder({ page }).include('main')
    .withTags(['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa', 'wcag22aa']).analyze();
  expect(result.violations).toEqual([]);
}

/** Answers every ranked search with `count` decisions that each carry the long synthetic preview. */
async function longPreviews(page: Page, count: number, caution = false) {
  let template: Record<string, unknown> | undefined;
  await page.route(api + '/search', async route => {
    if (route.request().method() !== 'POST') return route.continue();
    const response = await route.fetch();
    const body = await response.json();
    template ??= body.results[0];
    if (!template) throw new Error('The seeded search returned no decision to build the layout fixture from');
    const results = Array.from({ length: count }, (_, index) => ({
      ...template,
      ...(caution && index === 0 ? { judicialEvidence: 'contrary' } : {}),
      documentId: index === 0 ? template!.documentId : 'doc_layout_' + index,
      chunkId: String(template!.chunkId) + '_' + index,
      title: index === 0 ? template!.title : 'Layout decision ' + index,
      // Falling scores, so the rows read 100%, 90%, 80%… of the best match.
      score: 1 - index / 10,
      snippet: LONG_PREVIEW
    }));
    await route.fulfill({ response, json: { ...body, results, total: results.length, hasMore: false, nextCursor: null } });
  });
}

test.beforeEach(async ({ context, request }) => {
  await context.route('**/*', route => ['127.0.0.1', 'localhost'].includes(new URL(route.request().url()).hostname) ? route.continue() : route.abort());
  expect((await (await request.get(api + '/__test/seeded')).json()).fixture).toBe('beedle-hermetic-v1');
});

test('the outcome warning stays visible as the reader expands the passage', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await longPreviews(page, 2, true);
  await page.goto('/search');
  await searchBox(page).fill('repair notice');
  await searchButton(page).click();
  const cards = page.locator('.search-result-card');
  await expect(cards).toHaveCount(2);
  const lead = cards.first();
  const notice = lead.getByText(/Check the outcome/);
  await expect(notice).toBeVisible();
  await expect(lead.locator('.search-result-card__match')).toHaveCount(0);
  await expect(cards.nth(1).locator('.search-result-card__match')).toHaveText('90% relative match');
  await lead.getByRole('button', { name: 'Show full preview', exact: true }).click();
  await expect(lead).toContainText(CLOSING);
  await expect(notice).toBeVisible();
  await expect(lead.getByRole('link', { name: /Open Decision/ })).toHaveAttribute('href', /decision/);
  expect(await lead.evaluate(card => card.scrollWidth <= card.clientWidth)).toBe(true);
  await audit(page);
});

test('filters sit beside the results, and a short preview expands in place', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 800 });
  await longPreviews(page, 3);
  await page.goto('/search');
  await searchBox(page).fill('repair notice');
  await searchButton(page).click();
  const cards = page.locator('.search-result-card');
  await expect(cards).toHaveCount(3);

  // The filters are a column beside the list, all of them in view without opening anything.
  const rail = filterRail(page), results = page.getByRole('region', { name: 'Search results' });
  await expect(rail.getByRole('button', { name: 'Choose index codes', exact: true })).toBeVisible();
  await expect(rail.getByRole('button', { name: /^Filters/ })).toBeHidden();
  const [railBox, resultsBox] = await Promise.all([rail.boundingBox(), results.boundingBox()]);
  expect(railBox!.x + railBox!.width).toBeLessThanOrEqual(resultsBox!.x);
  expect(Math.abs(railBox!.y - resultsBox!.y)).toBeLessThan(4);

  // A row leads with the decision; how closely it matches is a small note in its bottom-right corner,
  // measured against the best decision in this search. The internal id stays out of the list.
  const first = cards.first();
  await expect(first.getByRole('heading', { level: 3 })).toHaveText(/^Rent Board case /);
  await expect(page.getByText(/best score/i)).toHaveCount(0);
  await expect(cards.locator('.search-result-card__match')).toHaveText(['Top match', '90% relative match', '80% relative match']);
  const [cardBox, matchBox, toggleBox] = await Promise.all([first.boundingBox(), first.locator('.search-result-card__match').boundingBox(),
    first.getByRole('button', { name: 'Show full preview', exact: true }).boundingBox()]);
  expect(cardBox!.x + cardBox!.width - (matchBox!.x + matchBox!.width)).toBeLessThan(24);
  expect(cardBox!.y + cardBox!.height - (matchBox!.y + matchBox!.height)).toBeLessThan(24);
  expect(Math.abs(matchBox!.y + matchBox!.height / 2 - (toggleBox!.y + toggleBox!.height / 2))).toBeLessThan(4);
  await expect(page.getByText(/Document ID doc_/)).toHaveCount(0);

  // The short preview shows highlighted words and stops before the end of the passage.
  const expand = first.getByRole('button', { name: 'Show full preview', exact: true });
  await expect(expand).toHaveAttribute('aria-expanded', 'false');
  await expect(first.locator('mark').first()).toBeVisible();
  await expect(first).not.toContainText(CLOSING);
  await expand.click();
  await expect(first).toContainText(CLOSING);
  await expect(first).toContainText(/Document ID doc_/);
  const collapse = first.getByRole('button', { name: 'Show short preview', exact: true });
  await expect(collapse).toHaveAttribute('aria-expanded', 'true');
  await expect(cards.nth(1)).not.toContainText(CLOSING);
  await collapse.click();
  await expect(first).not.toContainText(CLOSING);

  // The choice for the whole list is remembered on this browser.
  const lengths = page.getByRole('group', { name: 'Preview length' });
  await expect(lengths.getByRole('button', { name: 'Short previews', exact: true })).toHaveAttribute('aria-pressed', 'true');
  await lengths.getByRole('button', { name: 'Full previews', exact: true }).click();
  for (const index of [0, 1, 2]) await expect(cards.nth(index)).toContainText(CLOSING);
  await page.reload();
  await expect(cards).toHaveCount(3);
  await expect(lengths.getByRole('button', { name: 'Full previews', exact: true })).toHaveAttribute('aria-pressed', 'true');
  await expect(cards.first()).toContainText(CLOSING);
  await audit(page);
});

test('on a phone the filters fold behind one button, and applying them shows the results', async ({ page }) => {
  await page.setViewportSize({ width: 375, height: 812 });
  await longPreviews(page, 4);
  await page.goto('/search?query=repair%20notice');
  const cards = page.locator('.search-result-card');
  await expect(cards).toHaveCount(4);
  const rail = filterRail(page), filters = rail.getByRole('button', { name: /^Filters/ });
  await expect(filters).toHaveAttribute('aria-expanded', 'false');
  await expect(filters).toContainText('None active');
  await expect(rail.getByRole('button', { name: 'Choose index codes', exact: true })).toBeHidden();
  // Nothing is pinned over the rows, and nothing runs off the side of the screen.
  expect(await page.locator('.search-summary-bar').evaluate(bar => getComputedStyle(bar).position)).toBe('static');
  expect(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)).toBe(false);
  await audit(page);

  await filters.click();
  await expect(filters).toHaveAttribute('aria-expanded', 'true');
  await expect(rail.getByRole('button', { name: 'Choose index codes', exact: true })).toBeVisible();
  const apply = rail.getByRole('button', { name: 'Apply filters', exact: true });
  await apply.scrollIntoViewIfNeeded();
  const applyTop = (await apply.boundingBox())!.y;
  await seriesOption(page, 'T').click();
  await expect(rail.getByText('Filter changes apply when you search again.', { exact: true })).toBeVisible();
  await expect(filters).toContainText('1 active');
  // The note opens under the button, so the button stays where the finger is.
  expect((await apply.boundingBox())!.y).toBe(applyTop);
  await expect(page).not.toHaveURL(/decisionSeries/);
  expect(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth)).toBe(false);

  const request = page.waitForRequest(sent => sent.url() === api + '/search' && sent.method() === 'POST');
  await apply.click();
  expect((await request).postDataJSON().filters.decisionSeries).toBe('T');
  await expect(page).toHaveURL(/decisionSeries=T/);
  // The panel folds away and the new results are on screen.
  await expect(filters).toHaveAttribute('aria-expanded', 'false');
  await expect(rail.getByText('Filter changes apply when you search again.', { exact: true })).toHaveCount(0);
  await expect(page.getByRole('heading', { name: 'Showing 4 of 4 ranked decisions', exact: true })).toBeInViewport();
});

test('a search started from the pinned filters shows the new results from their top', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 720 });
  await longPreviews(page, 8);
  await page.goto('/search?query=repair%20notice');
  const cards = page.locator('.search-result-card');
  await expect(cards).toHaveCount(8);
  await cards.last().scrollIntoViewIfNeeded();
  expect(await page.evaluate(() => scrollY)).toBeGreaterThan(300);
  // The filters and the results header stay in view down the list.
  const apply = filterRail(page).getByRole('button', { name: 'Apply filters', exact: true });
  await expect(apply).toBeInViewport();
  await expect(page.getByRole('group', { name: 'Preview length' })).toBeInViewport();
  await expect(cards.first()).not.toBeInViewport();

  await seriesOption(page, 'L').click();
  await apply.click();
  await expect(page).toHaveURL(/decisionSeries=L/);
  await expect(cards.first()).toBeInViewport();
  await expect.poll(async () => {
    const [card, bar] = await Promise.all([cards.first().boundingBox(), page.locator('.search-summary-bar').boundingBox()]);
    return Boolean(card && bar && card.y >= bar.y + bar.height);
  }).toBe(true);
});
