import { expect, test } from '@playwright/test';

test('the Assistant links to a usable site icon at the browser default path', async ({ page }) => {
  await page.goto('/case-assistant');
  const icon = page.locator('head link[rel~="icon"]');
  await expect(icon).toHaveAttribute('href', '/favicon.ico');
  const response = await page.request.get('/favicon.ico', { maxRedirects: 0 });
  expect(response.status()).toBe(200);
  expect(response.headers()['content-type']).toMatch(/^image\/(?:x-icon|vnd\.microsoft\.icon)\b/i);
  const decoded = await icon.evaluate(async (link: HTMLLinkElement) => {
    const image = new Image();
    image.src = link.href;
    await image.decode();
    return image.naturalWidth;
  });
  expect(decoded).toBeGreaterThanOrEqual(16);
});
