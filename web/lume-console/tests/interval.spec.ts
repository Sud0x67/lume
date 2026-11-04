import { test, expect } from "@playwright/test";

test("day-time literals diagnose invalid fields and restore fractional windows on historical Workers", async ({ page, request }) => {
  test.skip(process.env.LUME_INTERVAL_BROWSER !== "1", "requires interval_browser.py with historical Workers");
  test.setTimeout(60000);
  const jobs: string[] = [], errors: string[] = [];
  page.on("pageerror", error => errors.push(error.message));
  try {
    await page.goto("/");
    const editor = page.getByRole("textbox", { name: "SQL 编辑器" });
    await editor.fill("CREATE TABLE s(ts TIMESTAMP(3),WATERMARK FOR ts AS ts-INTERVAL '0:60' MINUTE TO SECOND) WITH ('connector'='datagen');SELECT * FROM s");
    await page.getByRole("button", { name: "◇ 执行计划", exact: true }).click();
    await expect(page.getByRole("alert")).toContainText("invalid day-time interval");
    expect((await (await request.get("/api/v1/jobs")).json()).items).toHaveLength(0);
    await editor.fill("SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='4194304';CREATE TABLE s(id BIGINT,ts TIMESTAMP(3),WATERMARK FOR ts AS ts-INTERVAL '0:00.125999' MINUTE TO SECOND) WITH ('connector'='datagen','rows-per-second'='40');SELECT id,window_start,window_end,COUNT(*) AS n FROM TABLE(CUMULATE(TABLE s,DESCRIPTOR(ts),INTERVAL + '0.250' SECOND,INTERVAL '0 00:00:01.000000' DAY TO SECOND,INTERVAL - '0:00.125999' MINUTE TO SECOND)) GROUP BY id,window_start,window_end");
    await page.getByRole("button", { name: "◇ 执行计划", exact: true }).click();
    await expect(page.getByRole("region", { name: "物理执行计划" })).toContainText("source_compute");
    await page.getByRole("button", { name: "逻辑计划", exact: true }).click();
    await expect(page.getByRole("button", { name: /WindowAssign/ })).toContainText("size=1000ms");
    expect((await (await request.get("/api/v1/jobs")).json()).items).toHaveLength(0);
    const submission = page.waitForResponse(r => r.request().method() === "POST" && r.url().endsWith("/statements"));
    await page.getByRole("button", { name: "▶ 运行 SQL" }).click();
    const job = (await (await submission).json()).job_ids[0]; jobs.push(job);
    await expect.poll(async () => Number((await (await request.get(`/api/v1/jobs/${job}`)).json()).metrics.input_rows)).toBeGreaterThan(8);
    await page.getByRole("button", { name: /作业管理/ }).click();
    await page.getByRole("row").filter({ has: page.getByText(job, { exact: true }) }).click();
    const running = await (await request.get(`/api/v1/jobs/${job}`)).json();
    expect(new Set(running.placements.map((p: { process_id: number }) => p.process_id)).size).toBe(2);
    await page.getByRole("button", { name: "恢复点", exact: true }).click();
    await page.getByRole("button", { name: "保存并停止", exact: true }).click();
    await expect(page.getByText("已停止", { exact: true })).toBeVisible();
    const before = Number((await (await request.get(`/api/v1/jobs/${job}`)).json()).metrics.input_rows);
    const restore = page.waitForResponse(r => r.request().method() === "POST" && r.url().endsWith("/jobs/restore"));
    await page.getByRole("button", { name: "从此恢复 →", exact: true }).click();
    const next = (await (await restore).json()).job_ids[0]; jobs.push(next);
    await expect.poll(async () => Number((await (await request.get(`/api/v1/jobs/${next}`)).json()).metrics.input_rows)).toBeGreaterThan(before);
    await page.getByRole("button", { name: "保存并停止", exact: true }).click();
    await expect(page.getByText("已停止", { exact: true })).toBeVisible();
    await page.getByRole("button", { name: "结果", exact: true }).click();
    await expect(page.getByRole("columnheader", { name: /window_end/ })).toContainText("TIMESTAMP(3)");
    await expect(page.getByRole("cell").filter({ hasText: /\.(125|375|625|875)$/ })).not.toHaveCount(0);
    await page.screenshot({ path: "../../test-results/console-interval.png", fullPage: true });
    await page.setViewportSize({ width: 390, height: 844 });
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth + 1)).toBeTruthy();
    expect(errors).toEqual([]);
  } finally {
    for (const job of jobs) await request.post(`/api/v1/jobs/${job}/actions`, { data: { action: "cancel" } });
  }
});
