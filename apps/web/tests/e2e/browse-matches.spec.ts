import { expect, test } from "@playwright/test";

test("browse is opt-in and pages independently of ranked search", async ({ page, context }) => {
  await context.route("**/*", route => ["127.0.0.1", "localhost"].includes(new URL(route.request().url()).hostname)
    ? route.continue() : route.abort());
  let rankedCalls = 0;
  page.on("request", request => {
    if (new URL(request.url()).pathname === "/search" && request.method() === "POST") rankedCalls++;
  });
  const browseCursors: Array<string | undefined> = [];
  await page.route("**/search/browse", async route => {
    if (route.request().method() !== "POST") return route.continue();
    const input = route.request().postDataJSON();
    browseCursors.push(input.cursor);
    const offset = input.cursor ? 25 : 0;
    const results = Array.from({ length: offset ? 1 : 25 }, (_, index) => ({
      documentId: "browse-case-" + (offset + index), title: "Browse decision " + (offset + index),
      citation: "Test decision", decisionDate: "2023-12-03", corpusTier: "provisional"
    }));
    const origin = new URL(page.url()).origin;
    await route.fulfill({
      json: { query: input.query, offset, total: 26, corpusRevision: "1", nextCursor: offset ? null : "second-page", results },
      headers: { "access-control-allow-origin": origin, "access-control-allow-credentials": "true" }
    });
  });

  await page.goto("/search?query=repair%20notice&corpusMode=trusted_plus_provisional");
  const browse = page.getByRole("region", { name: "Browse all matches" });
  const open = browse.getByRole("button", { name: "Browse all matches" });
  // The address already carries the query, so the page runs the ranked search itself.
  await expect(open).toBeVisible();
  expect(browseCursors).toEqual([]);
  const initialRanked = rankedCalls;
  expect(initialRanked).toBeGreaterThan(0);
  await open.click();
  await expect(browse.getByRole("status")).toContainText("Showing 1–25 of 26");
  await expect(browse.getByRole("link", { name: "Browse decision 0", exact: true })).toHaveAttribute("href", /\/search\/decision\/browse-case-0\?/);
  await browse.getByRole("button", { name: "Next matches" }).click();
  await expect(browse.getByRole("status")).toContainText("Showing 26–26 of 26");
  await expect(browse.getByRole("button", { name: "Next matches" })).toHaveCount(0);
  await browse.getByRole("button", { name: "Previous matches" }).click();
  await expect(browse.getByRole("status")).toContainText("Showing 1–25 of 26");
  expect(browseCursors).toEqual([undefined, "second-page"]);
  expect(rankedCalls).toBe(initialRanked);
});
