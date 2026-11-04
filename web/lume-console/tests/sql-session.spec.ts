import { test, expect } from "@playwright/test";

async function openSession(page: import("@playwright/test").Page) {
  const id = process.env.LUME_SESSION_ID!;
  await page.addInitScript(id => {
    if (!sessionStorage.getItem("lume.sql-session.v1")) sessionStorage.setItem("lume.sql-session.v1", id);
  }, id);
  await page.goto("/");
  return page.getByRole("region", { name: "SQL 会话", exact: true });
}

test("closing and recreating a session retains editor text and the running job", async ({ page, request }) => {
  test.skip(process.env.LUME_SESSION_MODE !== "manual", "requires sql_session_browser.py");
  const region = await openSession(page);
  await expect(region.getByRole("button", { name: "关闭会话", exact: true })).toBeEnabled();
  const text = "-- retained editor\nSELECT 9";
  await page.getByRole("textbox", { name: "SQL 编辑器" }).fill(text);
  await region.getByRole("button", { name: "关闭会话", exact: true }).click();
  await expect(region).toContainText("会话已关闭");
  await expect(page.getByRole("button", { name: "▶ 运行 SQL", exact: true })).toBeDisabled();
  await expect(page.getByRole("textbox", { name: "SQL 编辑器" })).toHaveValue(text);
  await page.screenshot({ path: "../../test-results/console-session-closed.png", fullPage: true });
  await page.getByRole("button", { name: /作业管理/ }).click();
  const row = page.getByRole("row").filter({ has: page.getByText(process.env.LUME_SESSION_JOB!, { exact: true }) });
  await expect(row).toContainText("运行中");
  await page.getByRole("button", { name: /SQL 工作台/ }).click();
  await region.getByRole("button", { name: "新建会话", exact: true }).click();
  await expect(region.getByRole("button", { name: "关闭会话", exact: true })).toBeEnabled();
  const fresh = await page.evaluate(() => sessionStorage.getItem("lume.sql-session.v1"));
  expect(fresh).not.toBe(process.env.LUME_SESSION_ID);
  const info = await (await request.get(`/api/v1/sql/sessions/${fresh}`)).json();
  expect(info.tables).toHaveLength(0);
  await page.reload();
  await expect(page.getByRole("textbox", { name: "SQL 编辑器" })).toHaveValue(text);
  expect(await page.evaluate(() => sessionStorage.getItem("lume.sql-session.v1"))).toBe(fresh);
  await page.setViewportSize({ width: 390, height: 844 });
  await region.scrollIntoViewIfNeeded();
  await expect(region.getByRole("button", { name: "关闭会话", exact: true })).toBeInViewport();
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth + 1)).toBeTruthy();
});

test("idle expiry appears while reading the Console and leaves the job running", async ({ page, request }) => {
  test.skip(process.env.LUME_SESSION_MODE !== "expiry", "requires sql_session_browser.py");
  const region = await openSession(page);
  await expect(region).toContainText("会话已过期", { timeout: 10000 });
  await expect(region.getByRole("button", { name: "新建会话", exact: true })).toBeEnabled();
  await expect(page.getByRole("button", { name: "▶ 运行 SQL", exact: true })).toBeDisabled();
  const job = await (await request.get(`/api/v1/jobs/${process.env.LUME_SESSION_JOB}`)).json();
  expect(job.state).toBe("running");
  await page.screenshot({ path: "../../test-results/console-session-expired.png", fullPage: true });
});

test("a lost SQL receipt remains confirmable after its session closes", async ({ page, request }) => {
  test.skip(process.env.LUME_SESSION_MODE !== "lost", "requires sql_session_browser.py");
  const region = await openSession(page);
  const run = page.getByRole("button", { name: "▶ 运行 SQL", exact: true });
  await expect(run).toBeEnabled();
  await page.getByRole("textbox", { name: "SQL 编辑器" }).fill("SELECT 11 AS value");
  const keys: string[] = [];
  let operation = "";
  let dropped!: () => void;
  const lost = new Promise<void>(resolve => { dropped = resolve; });
  await page.route("**/api/v1/sql/sessions/*/statements", async route => {
    keys.push(route.request().headers()["idempotency-key"]);
    const response = await route.fetch();
    expect(response.status()).toBe(202);
    const receipt = await response.json();
    if (keys.length === 1) { operation = receipt.id; await route.abort("failed"); dropped(); }
    else { expect(receipt.id).toBe(operation); await route.fulfill({ response }); }
  });
  await run.click();
  await lost;
  await expect(page.getByRole("region", { name: "SQL 提交核对" })).toBeVisible();
  const response = await request.delete(`/api/v1/sql/sessions/${process.env.LUME_SESSION_ID}`);
  expect(response.ok()).toBeTruthy();
  await page.reload();
  await expect(region).toContainText("会话已关闭");
  await expect(region.getByRole("button", { name: "新建会话", exact: true })).toBeDisabled();
  await page.getByRole("button", { name: "核对原 SQL 提交", exact: true }).click();
  await expect(page.getByRole("cell", { name: "11", exact: true })).toBeVisible();
  await expect(page.getByRole("region", { name: "SQL 提交核对" })).toHaveCount(0);
  expect(keys).toHaveLength(2);
  expect(new Set(keys).size).toBe(1);
  expect((await (await request.get("/api/v1/jobs")).json()).items).toHaveLength(3);
  await expect(region.getByRole("button", { name: "新建会话", exact: true })).toBeEnabled();
  await page.screenshot({ path: "../../test-results/console-session-lost-reply.png", fullPage: true });
});
