import { expect, test, type BrowserContext, type Page } from "@playwright/test";

const chatEndpoint = "http://127.0.0.1:8819/api/assistant/chat";
const composer = (page: Page) => page.getByPlaceholder("Ask about prior decisions…");
const history = (page: Page) => page.getByRole("navigation", { name: "Chat history", exact: true });
const sendButton = (page: Page) => page.getByRole("button", { name: "Send", exact: true });

async function localOnly(context: BrowserContext) {
  await context.route("**/*", route => ["127.0.0.1", "localhost"].includes(new URL(route.request().url()).hostname)
    ? route.continue() : route.abort());
}

function latch() {
  let release!: () => void;
  const promise = new Promise<void>(resolve => { release = resolve; });
  return { promise, release };
}

async function send(page: Page, question: string) {
  await composer(page).fill(question);
  await sendButton(page).click();
}

test.beforeEach(async ({ context }) => { await localOnly(context); });

test("research filters disclose active scope and the composer shows feedback when needed", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 780 });
  await page.goto("/case-assistant");
  await expect(page).toHaveURL(/thread=thread-/);

  const summary = page.locator("summary").filter({ hasText: /^Research filters/ });
  const judges = page.getByRole("textbox", { name: "Judge filters" });
  const addIndex = page.getByRole("button", { name: /Add Index Code/ });
  await expect(judges).toBeHidden();
  await expect(addIndex).toBeHidden();
  await summary.press("Enter");
  await expect(judges).toBeVisible();
  await judges.fill("Judge Example");
  await addIndex.click();
  const dialog = page.getByRole("dialog", { name: "Add index codes" });
  await dialog.getByRole("button", { name: "+", exact: true }).first().click();
  await dialog.getByRole("button", { name: "Done", exact: true }).click();
  await summary.click();
  await expect(summary).toHaveText("Research filters (2 active)");
  await expect(judges).toBeHidden();
  await expect(page.getByText("Chats saved on this browser", { exact: true })).toBeVisible();
  await page.reload();
  await expect(summary).toHaveText("Research filters (2 active)");
  await summary.press("Enter");
  await expect(judges).toHaveValue("Judge Example");
  await expect(page.getByRole("button", { name: "Clear index codes", exact: true })).toBeVisible();
  await summary.click();

  const count = page.locator("#assistant-question-count");
  const input = composer(page);
  await expect(input).toBeInViewport({ ratio: 0.9 });
  await expect(count).toHaveCount(0);
  await input.fill("re");
  await expect(input).toHaveAttribute("aria-invalid", "true");
  await expect(input).toHaveAttribute("aria-describedby", "assistant-question-error");
  await expect(sendButton(page)).toBeDisabled();
  await input.fill("repair notice");
  await expect(sendButton(page)).toBeEnabled();
  await expect(count).toHaveCount(0);
  await input.fill("x".repeat(12001));
  await expect(count).toBeVisible();
  await expect(input).toHaveAttribute("aria-describedby", "assistant-question-count assistant-question-error");
  await expect(sendButton(page)).toBeDisabled();
});

test("mobile history resumes older chats, retains deletions on reload and stays in its own browser profile", async ({ page, browser }) => {
  await page.setViewportSize({ width: 390, height: 780 });
  await page.addInitScript(() => {
    const key = "beedle-assistant-threads-v1";
    if (localStorage.getItem(key)) return;
    const chats = Array.from({ length: 10 }, (_, i) => ({
      id: `older-chat-${i}`, title: `Saved conversation ${i}`, indexCodes: [],
      createdAt: i + 1, updatedAt: i + 1,
      messages: [{ id: `question-${i}`, role: "user", content: `Saved question ${i}` }]
    }));
    localStorage.setItem(key, JSON.stringify(chats));
  });

  await page.goto("/search");
  const assistant = page.getByRole("navigation", { name: "Primary" }).getByRole("link", { name: "Assistant", exact: true });
  await expect(assistant).toHaveAttribute("href", "/case-assistant");
  await assistant.click();
  await expect(page).toHaveURL(/thread=older-chat-9$/);
  await expect(page.getByRole("main")).toContainText("Saved question 9");
  await expect(page.getByRole("button", { name: /Export (chats|stored data)/i })).toHaveCount(0);
  await expect(page.getByRole("link", { name: /sign in/i })).toHaveCount(0);
  await expect(page.getByRole("button", { name: "New chat", exact: true })).toBeVisible();

  const toggle = page.getByRole("button", { name: "Chat history", exact: true });
  await expect(toggle).toHaveAttribute("aria-expanded", "false");
  await expect(history(page)).toBeHidden();
  await toggle.click();
  await expect(history(page).getByRole("link")).toHaveCount(10);
  await history(page).getByRole("link", { name: "Saved conversation 0", exact: true }).click();
  await expect(page).toHaveURL(/thread=older-chat-0$/);
  await expect(toggle).toHaveAttribute("aria-expanded", "false");
  await expect(page.getByRole("main")).toContainText("Saved question 0");
  await page.reload();
  await expect(page.getByRole("main")).toContainText("Saved question 0");
  await expect(composer(page)).toBeInViewport({ ratio: 0.9 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth)).toBe(false);

  const otherContext = await browser.newContext({ viewport: { width: 1200, height: 800 } });
  try {
    await localOnly(otherContext);
    const other = await otherContext.newPage();
    await other.goto(page.url());
    await expect(other).toHaveURL(/thread=thread-/);
    await expect(other.getByRole("main")).not.toContainText("Saved question 0");
    await expect(history(other).getByRole("link")).toHaveCount(1);
  } finally {
    await otherContext.close();
  }

  await toggle.click();
  await history(page).getByRole("button", { name: "Delete conversation Saved conversation 0", exact: true }).click();
  await page.getByRole("dialog", { name: "Remove this chat?" }).getByRole("button", { name: "Delete", exact: true }).click();
  await expect(page).toHaveURL(/thread=older-chat-9$/);
  await expect(page.getByText("Chats saved on this browser", { exact: true })).toBeVisible();
  await page.reload();
  await toggle.click();
  await expect(history(page).getByRole("link")).toHaveCount(9);
  await expect(history(page).getByRole("link", { name: "Saved conversation 0", exact: true })).toHaveCount(0);
});

test("switching chats keeps drafts and pending failures in their own transcript", async ({ page }) => {
  await page.goto("/case-assistant");
  await expect(page).toHaveURL(/thread=thread-/);
  await expect(history(page).getByRole("link")).toHaveCount(1);
  const firstQuestion = "repair notice Alpha";
  const failedQuestion = "repair notice deliberately interrupted";
  const secondQuestion = "repair notice Beta";
  const firstResponse = page.waitForResponse(response => response.url() === chatEndpoint && response.request().method() === "POST");
  await send(page, firstQuestion);
  const response = await firstResponse;
  expect(response.ok()).toBe(true);
  const originalResearch = (await response.json()).referenceContext;
  expect(originalResearch?.referenceDocumentIds.length).toBeGreaterThan(0);
  await expect(page.getByText(/Cited decisions|Quoted decisions/)).toBeVisible();

  const holdingFailure = latch();
  const releaseFailure = latch();
  await page.route(chatEndpoint, async route => {
    if (route.request().method() !== "POST" || route.request().postDataJSON()?.messages?.at(-1)?.content !== failedQuestion) {
      await route.continue();
      return;
    }
    holdingFailure.release();
    await releaseFailure.promise;
    await route.fulfill({ status: 503, json: { error: "Fixture unavailable" }, headers: {
      "access-control-allow-origin": new URL(page.url()).origin,
      "access-control-allow-credentials": "true"
    } });
  });
  try {
    await send(page, failedQuestion);
    await holdingFailure.promise;
    await composer(page).fill("An unsent draft for Alpha");
    const firstUrl = page.url();
    await page.getByRole("button", { name: "New chat", exact: true }).click();
    await expect(page).not.toHaveURL(firstUrl);
    await expect(page).toHaveURL(/thread=thread-/);
    await expect(composer(page)).toHaveValue("");

    const secondRequest = page.waitForRequest(request => request.url() === chatEndpoint && request.method() === "POST");
    await send(page, secondQuestion);
    expect((await secondRequest).postDataJSON().messages).toEqual([{ role: "user", content: secondQuestion }]);
    const failed = page.waitForResponse(response => response.url() === chatEndpoint && response.status() === 503);
    releaseFailure.release();
    await failed;
    await expect(page.getByRole("main")).not.toContainText(failedQuestion);
    await expect(page.getByRole("main")).not.toContainText("temporary problem");

    await history(page).getByRole("link", { name: firstQuestion, exact: true }).click();
    await expect(page).toHaveURL(firstUrl);
    await expect(page.getByRole("main")).toContainText("temporary problem");
    await expect(page.getByRole("main")).not.toContainText(secondQuestion);
    await expect(composer(page)).toHaveValue("An unsent draft for Alpha");

    const followUpRequest = page.waitForRequest(request => request.url() === chatEndpoint && request.method() === "POST");
    await send(page, "What did the first decision say?");
    const followUp = (await followUpRequest).postDataJSON();
    expect(followUp.previousResearch).toEqual(originalResearch);
    expect(followUp.messages.some((message: { content: string }) => message.content === failedQuestion)).toBe(false);
  } finally {
    releaseFailure.release();
  }
});
