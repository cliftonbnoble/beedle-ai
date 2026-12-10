import { test, expect, type Page } from '@playwright/test';
const api = 'http://127.0.0.1:8819';
const searchBox = (page: Page) => page.getByRole('textbox', { name: 'Search', exact: true });
const searchButton = (page: Page) => page.getByRole('button', { name: 'Search', exact: true });
test.beforeEach(async ({ context, request }) => {
  await context.route('**/*', route => ['127.0.0.1', 'localhost'].includes(new URL(route.request().url()).hostname) ? route.continue() : route.abort());
  expect((await (await request.get(api + '/__test/seeded')).json()).fixture).toBe('beedle-hermetic-v1');
});

test('Back to search, a reload and a shared link show the result list again and return to the opened decision', async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 520 });
  await page.goto('/search');
  await expect(page.getByText('Ready to search.', { exact: true })).toBeVisible();
  await searchBox(page).fill('repair notice');
  await searchButton(page).click();
  const cards = page.locator('.search-result-card');
  await expect(cards.first()).toBeVisible();
  const total = await cards.count();
  const opened = cards.last(), openedId = await opened.getAttribute('id');
  expect(openedId).toMatch(/^result-doc_/);

  const popup = page.waitForEvent('popup');
  await opened.getByRole('link', { name: 'Open Decision', exact: true }).click();
  const reader = await popup;
  await reader.setViewportSize({ width: 1280, height: 520 });
  await expect(reader.getByRole('heading', { name: 'Full decision', exact: true })).toBeVisible();
  await reader.getByRole('link', { name: 'Back to search', exact: true }).click();

  await expect(reader).toHaveURL(/\/search\?query=repair\+notice/);
  await expect(reader.locator('.search-result-card')).toHaveCount(total);
  await expect(reader.getByText('Ready to search.', { exact: true })).toHaveCount(0);
  await expect(searchBox(reader)).toHaveValue('repair notice');
  const returned = reader.locator('#' + openedId);
  await expect(returned).toHaveClass(/is-active-review/);
  await expect(returned.getByText('Currently open in the reader', { exact: true })).toBeVisible();
  // The opened decision is brought back into view, clear of the sticky summary.
  await expect(returned).toBeInViewport();
  await expect.poll(async () => {
    const [card, bar] = await Promise.all([returned.boundingBox(), reader.locator('.search-summary-bar').boundingBox()]);
    return Boolean(card && bar && card.y >= bar.y + bar.height);
  }).toBe(true);

  await reader.reload();
  await expect(reader.locator('.search-result-card')).toHaveCount(total);
  await page.reload();
  await expect(page.locator('.search-result-card')).toHaveCount(total);
  await expect(page.locator('.search-result-card.is-active-review')).toHaveCount(0);

  // A new search from the form leaves the earlier selection behind.
  await searchBox(reader).fill('written repair');
  await searchButton(reader).click();
  await expect(reader).toHaveURL(/query=written\+repair/);
  await expect(reader).not.toHaveURL(/selectedDocumentId/);
  await expect(reader.locator('.search-result-card').first()).toBeVisible();
  await expect(reader.locator('.search-result-card.is-active-review')).toHaveCount(0);
});

test('an address without a usable query waits for the form, and a failed restore can be retried', async ({ page }) => {
  let searches = 0, failing = true;
  await page.route(api + '/search', route => {
    if (route.request().method() !== 'POST') return route.continue();
    searches++;
    return failing ? route.fulfill({ status: 503, contentType: 'application/json', body: '{"error":"synthetic outage"}' }) : route.continue();
  });
  await page.goto('/search?query=r');
  await expect(page.getByText('Ready to search.', { exact: true })).toBeVisible();
  await expect(searchBox(page)).toHaveValue('r');
  await expect(searchButton(page)).toBeDisabled();
  expect(searches).toBe(0);

  await page.goto('/search?query=repair%20notice');
  await expect(page.getByText('Search failed:', { exact: false })).toBeVisible();
  await expect(page.locator('.search-result-card')).toHaveCount(0);
  await expect(searchButton(page)).toBeEnabled();
  failing = false;
  await searchButton(page).click();
  await expect(page.locator('.search-result-card').first()).toBeVisible();
  await expect(page.getByText('Search failed:', { exact: false })).toHaveCount(0);
});
