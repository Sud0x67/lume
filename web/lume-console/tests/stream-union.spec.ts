import { test, expect } from "@playwright/test";

test("streaming UNION ALL shows two sources in one task and restores its state vector", async ({ page, request }) => {
  test.skip(process.env.LUME_STREAM_UNION_BROWSER !== "1", "requires stream_union_browser.py");
  test.setTimeout(60000);
  const network = process.env.LUME_MULTI_SOURCE_BROWSER === "1";
  const jobs: string[] = [], errors: string[] = [];
  page.on("pageerror", error => errors.push(error.message));
  try {
    await page.goto("/");
    await page.getByRole("textbox", { name: "SQL 编辑器" }).fill("SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='4194304';CREATE TABLE a(id BIGINT) WITH ('connector'='datagen','rows-per-second'='40');CREATE TABLE b(id BIGINT) WITH ('connector'='datagen','rows-per-second'='40');SELECT id,1 AS src FROM a WHERE id%2=0 UNION ALL SELECT id,2 AS src FROM b WHERE id%3=0");
    await page.getByRole("button", { name: "◇ 执行计划", exact: true }).click();
    await expect(page.getByRole("region", { name: "物理执行计划" })).toContainText(network ? "multi_source_stream" : "single_task");
    expect((await (await request.get("/api/v1/jobs")).json()).items).toHaveLength(0);
    await page.getByRole("button", { name: "逻辑计划", exact: true }).click();
    await expect(page.getByRole("button", { name: /Union All/ })).toBeVisible();
    const submitted = page.waitForResponse(r => r.request().method() === "POST" && r.url().endsWith("/statements"));
    await page.getByRole("button", { name: "▶ 运行 SQL" }).click();
    const job = (await (await submitted).json()).job_ids[0]; jobs.push(job);
    await expect.poll(async () => Number((await (await request.get(`/api/v1/jobs/${job}`)).json()).metrics.input_rows)).toBeGreaterThan(8);
    await page.getByRole("button", { name: /作业管理/ }).click();
    await page.getByRole("row").filter({ has: page.getByText(job, { exact: true }) }).click();
    const running = await (await request.get(`/api/v1/jobs/${job}`)).json();
    expect(running.checkpoint_scope).toBe(network ? "multi_source_aligned" : "streaming_input_vector");
    expect(new Set(running.placements.map((p: { process_id: number }) => p.process_id)).size).toBe(network ? 3 : 1);
    await expect(page.getByRole("button", { name: /Union All/ })).toBeVisible();
    await expect(page.getByText(network ? "多 Source 一致切面" : "多输入流状态恢复", { exact: true })).toBeVisible();
    await page.getByRole("button", { name: "恢复点", exact: true }).click();
    await page.getByRole("button", { name: "保存并停止", exact: true }).click();
    await expect(page.getByText("已停止", { exact: true })).toBeVisible();
    const before = Number((await (await request.get(`/api/v1/jobs/${job}`)).json()).metrics.input_rows);
    const restored = page.waitForResponse(r => r.request().method() === "POST" && r.url().endsWith("/jobs/restore"));
    await page.getByRole("button", { name: "从此恢复 →", exact: true }).and(page.locator(":enabled")).click();
    const next = (await (await restored).json()).job_ids[0]; jobs.push(next);
    await expect.poll(async () => Number((await (await request.get(`/api/v1/jobs/${next}`)).json()).metrics.input_rows)).toBeGreaterThan(before);
    await page.getByRole("button", { name: "保存并停止", exact: true }).click();
    await expect(page.getByText("已停止", { exact: true })).toBeVisible();
    await page.getByRole("button", { name: "结果", exact: true }).click();
    await expect(page.getByRole("columnheader", { name: /id/ })).toContainText("BIGINT");
    await expect(page.getByRole("columnheader", { name: /src/ })).toContainText("INT");
    const done = await (await request.get(`/api/v1/jobs/${next}`)).json();
    expect(done.rows.some((row: string[]) => row[1] === "1")).toBeTruthy();
    expect(done.rows.some((row: string[]) => row[1] === "2")).toBeTruthy();
    await page.getByRole("button", { name: "执行图", exact: true }).click();
    await expect(page.getByRole("button", { name: /Union All/ })).toBeVisible();
    if (network) {
      expect(done.placements.map((p: { task_id: number }) => p.task_id).sort()).toEqual([0, 1, 2]);
      expect(done.graph.nodes.filter((n: { label: string }) => n.label === "Arrow Exchange")).toHaveLength(2);
      await expect(page.getByRole("button", { name: /Arrow Exchange/ })).toHaveCount(2);
    }
    await page.screenshot({ path: network ? "../../test-results/console-multi-source-network.png" : "../../test-results/console-stream-union.png", fullPage: true });
    await page.setViewportSize({ width: 390, height: 844 });
    const union = page.getByRole("button", { name: /Union All/ });
    await union.scrollIntoViewIfNeeded();
    await expect(union).toBeInViewport({ ratio: 0.9 });
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth + 1)).toBeTruthy();
    expect(errors).toEqual([]);
  } finally {
    for (const job of jobs) await request.post(`/api/v1/jobs/${job}/actions`, { data: { action: "cancel" } });
  }
});
