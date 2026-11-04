import { test, expect, type APIRequestContext, type Page } from "@playwright/test";

async function flow(request: APIRequestContext) {
  const session = (await (await request.post("/api/v1/sql/sessions", { data: {} })).json()).id;
  const submitted = await request.post(`/api/v1/sql/sessions/${session}/statements`, { data: { sql: "SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='4194304';CREATE TABLE s(k BIGINT) WITH ('connector'='datagen','number-of-rows'='10000','rows-per-second'='80');SELECT COUNT(DISTINCT k),SUM(k) FROM s" } });
  expect(submitted.status()).toBe(202);
  const job = (await submitted.json()).job_ids[0];
  await expect.poll(async () => (await (await request.get(`/api/v1/jobs/${job}`)).json()).metrics.input_rows).not.toBe("0");
  async function save() {
    const response = await request.post(`/api/v1/jobs/${job}/actions`, { data: { action: "savepoint" } });
    expect(response.status()).toBe(202);
    const id = (await response.json()).id;
    await expect.poll(async () => (await (await request.get(`/api/v1/operations/${id}`)).json()).state).toBe("succeeded");
    return (await (await request.get(`/api/v1/operations/${id}`)).json()).snapshot;
  }
  const first = await save(), second = await save();
  return { job, first, second };
}
async function open(page: Page, job: string) {
  await page.getByRole("button", { name: /作业管理/ }).click();
  await page.getByRole("row").filter({ has: page.getByText(job, { exact: true }) }).click();
  await page.getByRole("button", { name: "恢复点", exact: true }).click();
}
async function cancel(request: APIRequestContext, job: string) {
  await request.post(`/api/v1/jobs/${job}/actions`, { data: { action: "cancel" } });
  await expect.poll(async () => (await (await request.get(`/api/v1/jobs/${job}`)).json()).state).toBe("cancelled");
}

test("release an older manual point while preserving the latest point and running job", async ({ page, request }) => {
  test.skip(process.env.LUME_DISPOSAL_BROWSER !== "1", "requires disposal_browser.py");
  const { job, first, second } = await flow(request);
  try {
    await page.goto("/"); await open(page, job);
    const previous = page.getByRole("row").filter({ has: page.getByText(first.location, { exact: true }) });
    const latest = page.getByRole("row").filter({ has: page.getByText(second.location, { exact: true }) });
    await expect(previous.getByRole("button", { name: "释放保存点", exact: true })).toBeEnabled();
    await expect(latest.getByRole("button", { name: "释放保存点", exact: true })).toBeDisabled();
    const before = Number((await (await request.get(`/api/v1/jobs/${job}`)).json()).metrics.input_rows);
    await previous.getByRole("button", { name: "释放保存点", exact: true }).click();
    await expect(page.getByText(/保存点已释放，确认移除/)).toBeVisible();
    await expect(previous).toHaveCount(0);
    await expect(latest.getByRole("button", { name: "释放保存点", exact: true })).toBeDisabled();
    await expect.poll(async () => Number((await (await request.get(`/api/v1/jobs/${job}`)).json()).metrics.input_rows)).toBeGreaterThan(before);
    expect((await (await request.get(`/api/v1/jobs/${job}`)).json()).state).toBe("running");
    await page.screenshot({ path: "../../test-results/console-savepoint-disposal.png", fullPage: true });
    await page.setViewportSize({ width: 390, height: 844 });
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth + 1)).toBeTruthy();
  } finally { await cancel(request, job); }
});

test("a lost disposal reply survives page reload and actual Coordinator restart", async ({ page, request }) => {
  test.skip(process.env.LUME_DISPOSAL_BROWSER !== "1", "requires disposal_browser.py");
  test.setTimeout(90000);
  const { job, first } = await flow(request);
  const instance = (await (await request.get("/api/v1/cluster")).json()).instance_id;
  const keys: string[] = [], replies: unknown[] = [];
  let lost!: () => void;
  const dropped = new Promise<void>(resolve => { lost = resolve; });
  try {
    await page.goto("/"); await open(page, job);
    await page.route("**/api/v1/checkpoints/dispose", async route => {
      keys.push(route.request().headers()["idempotency-key"]);
      const response = await route.fetch(); expect(response.status()).toBe(200);
      replies.push(await response.json());
      if (keys.length === 1) {
        expect((await request.post("/__test/restart")).ok()).toBeTruthy();
        await route.abort("failed"); lost(); return;
      }
      await route.fulfill({ response });
    });
    await page.getByRole("row").filter({ has: page.getByText(first.location, { exact: true }) }).getByRole("button", { name: "释放保存点", exact: true }).click();
    await dropped;
    await page.reload(); await open(page, job);
    const pending = page.getByRole("region", { name: "保存点释放核对" });
    await expect(pending).toContainText(first.location);
    expect((await (await request.get("/api/v1/cluster")).json()).instance_id).not.toBe(instance);
    await pending.getByRole("button", { name: "核对原释放请求", exact: true }).click();
    await expect(pending).toHaveCount(0);
    await expect(page.getByText(/保存点已释放，确认移除/)).toBeVisible();
    expect(keys).toHaveLength(2); expect(new Set(keys).size).toBe(1); expect(replies[1]).toEqual(replies[0]);
    const current = (await (await request.get(`/api/v1/jobs/${job}`)).json());
    expect(current.checkpoints.some((p: { location: string }) => p.location === first.location)).toBeFalsy();
    await expect.poll(async () => (await (await request.get(`/api/v1/jobs/${job}`)).json()).state, { timeout: 20000 }).toBe("running");
    await page.screenshot({ path: "../../test-results/console-disposal-lost-reply.png", fullPage: true });
  } finally { await cancel(request, job); }
});

test("a completed disposal remains confirmable when restart removes default job history", async ({ page, request }) => {
  test.skip(process.env.LUME_DISPOSAL_NON_DURABLE_BROWSER !== "1", "requires default Coordinator restart fixture");
  test.setTimeout(60000);
  const { job, first } = await flow(request);
  const keys: string[] = [], replies: unknown[] = [];
  let lost!: () => void; const dropped = new Promise<void>(resolve => { lost = resolve; });
  await page.goto("/"); await open(page, job);
  await page.route("**/api/v1/checkpoints/dispose", async route => {
    keys.push(route.request().headers()["idempotency-key"]);
    const response = await route.fetch(); expect(response.status()).toBe(200); replies.push(await response.json());
    if (keys.length === 1) { expect((await request.post("/__test/restart")).ok()).toBeTruthy(); await route.abort("failed"); lost(); return; }
    await route.fulfill({ response });
  });
  await page.getByRole("row").filter({ has: page.getByText(first.location, { exact: true }) }).getByRole("button", { name: "释放保存点", exact: true }).click();
  await dropped; await page.reload();
  expect((await (await request.get("/api/v1/jobs")).json()).items).toHaveLength(0);
  const pending = page.getByRole("region", { name: "保存点释放核对" });
  await expect(pending).toContainText(first.location);
  await pending.getByRole("button", { name: "核对原释放请求", exact: true }).click();
  await expect(pending).toHaveCount(0);
  await expect(page.getByText(/保存点已释放，确认移除/)).toBeVisible();
  expect(keys).toHaveLength(2); expect(new Set(keys).size).toBe(1); expect(replies[1]).toEqual(replies[0]);
  expect((await (await request.get("/api/v1/jobs")).json()).items).toHaveLength(0);
  await page.screenshot({ path: "../../test-results/console-disposal-no-history.png", fullPage: true });
});
