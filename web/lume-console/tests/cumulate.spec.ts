import { test, expect } from "@playwright/test";

test("CUMULATE plans, integer AVG and two-Worker Stop/restore remain visible in the Console", async ({ page, request }) => {
  test.skip(process.env.LUME_CUMULATE_BROWSER !== "1", "requires cumulate_browser.py with two Workers");
  test.setTimeout(60000);
  const jobs: string[] = [], errors: string[] = [];
  page.on("pageerror", error => errors.push(error.message));
  try {
    await page.goto("/");
    await page.getByRole("textbox", { name: "SQL 编辑器" }).fill("SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='4194304';CREATE TABLE s(n BIGINT,ts TIMESTAMP(3),WATERMARK FOR ts AS ts) WITH ('connector'='datagen','rows-per-second'='40');SELECT window_start,window_end,AVG(n) AS mean FROM TABLE(CUMULATE(TABLE s,DESCRIPTOR(ts),INTERVAL '2' SECOND,INTERVAL '10' SECOND)) GROUP BY window_start,window_end");
    await page.getByRole("button", { name: "◇ 执行计划", exact: true }).click();
    await expect(page.getByRole("region", { name: "物理执行计划" })).toContainText("source_compute");
    expect((await (await request.get("/api/v1/jobs")).json()).items).toHaveLength(0);
    await page.getByRole("button", { name: "逻辑计划", exact: true }).click();
    await expect(page.getByRole("button", { name: /WindowAssign/ })).toContainText("CUMULATE");
    const submitted = page.waitForResponse(r => r.request().method() === "POST" && r.url().endsWith("/statements"));
    await page.getByRole("button", { name: "▶ 运行 SQL" }).click();
    const job = (await (await submitted).json()).job_ids[0]; jobs.push(job);
    await expect.poll(async () => Number((await (await request.get(`/api/v1/jobs/${job}`)).json()).metrics.input_rows)).toBeGreaterThan(8);
    await page.getByRole("button", { name: /作业管理/ }).click();
    await page.getByRole("row").filter({ has: page.getByText(job, { exact: true }) }).click();
    await expect(page.getByRole("button", { name: /WindowAssign/ })).toContainText("CUMULATE");
    const running = await (await request.get(`/api/v1/jobs/${job}`)).json();
    expect(new Set(running.placements.map((p: { process_id: number }) => p.process_id)).size).toBe(2);
    await page.getByRole("button", { name: "恢复点", exact: true }).click();
    await page.getByRole("button", { name: "保存并停止", exact: true }).click();
    await expect(page.getByText("已停止", { exact: true })).toBeVisible();
    const before = Number((await (await request.get(`/api/v1/jobs/${job}`)).json()).metrics.input_rows);
    const restored = page.waitForResponse(r => r.request().method() === "POST" && r.url().endsWith("/jobs/restore"));
    await page.getByRole("button", { name: "从此恢复 →", exact: true }).click();
    const next = (await (await restored).json()).job_ids[0]; jobs.push(next);
    await expect.poll(async () => Number((await (await request.get(`/api/v1/jobs/${next}`)).json()).metrics.input_rows)).toBeGreaterThan(before);
    await page.getByRole("button", { name: "保存并停止", exact: true }).click();
    await expect(page.getByText("已停止", { exact: true })).toBeVisible();
    await page.getByRole("button", { name: "结果", exact: true }).click();
    await expect(page.getByRole("columnheader", { name: /mean/ })).toContainText("BIGINT");
    await expect(page.getByRole("cell").filter({ hasText: /^[0-9]+$/ })).not.toHaveCount(0);
    await page.getByRole("button", { name: "执行图", exact: true }).click();
    await expect(page.getByRole("button", { name: /WindowAssign/ })).toContainText("CUMULATE");
    await page.screenshot({ path: "../../test-results/console-cumulate.png", fullPage: true });
    await page.setViewportSize({ width: 390, height: 844 });
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth + 1)).toBeTruthy();
    expect(errors).toEqual([]);
  } finally {
    for (const job of jobs) await request.post(`/api/v1/jobs/${job}/actions`, { data: { action: "cancel" } });
  }
});
