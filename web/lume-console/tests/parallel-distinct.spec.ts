import { test, expect } from "@playwright/test";

test("Partitioned DISTINCT shows reducers, unique results and final sort metrics", async ({ page }) => {
  const job = process.env.LUME_PDIST_JOB;
  test.skip(!job, "requires parallel_distinct_acceptance.py");
  await page.goto("/");
  await page.getByRole("button", { name: /作业管理/ }).click();
  await page.getByRole("row").filter({ has: page.getByText(job!, { exact: true }) }).click();
  const region = page.getByRole("region", { name: "关系 Stage" });
  await expect(region.getByRole("row")).toHaveCount(9);
  const reducers = region.getByRole("row").filter({ hasText: "Partition Distinct" });
  await expect(reducers).toHaveCount(4);
  for (const partition of [0, 1, 2, 3]) {
    await expect(reducers.filter({ hasText: `Partition Distinct [${partition}]` })).toHaveCount(1);
  }
  const pids = await region.getByRole("row").evaluateAll(rows => rows.slice(1).map(r => r.children[2].textContent));
  expect(new Set(pids).size).toBe(2);
  const graph = page.getByLabel("并行执行图");
  await expect(graph.locator('path[data-from="rel-1"]')).toHaveCount(4);
  await expect(graph.locator('path[data-to="rel-6"]')).toHaveCount(4);
  await expect(graph.locator('path[data-to="rel-7"]')).toHaveCount(1);
  await page.screenshot({ path: "../../test-results/console-parallel-distinct.png", fullPage: true });
  await page.getByRole("button", { name: "结果", exact: true }).click();
  const table = page.getByRole("table").filter({ has: page.getByRole("columnheader", { name: /^d/ }) });
  await expect(table.getByRole("row")).toHaveCount(4);
  expect(await table.getByRole("row").evaluateAll(rows => rows.slice(1).map(r => Array.from(r.children).map(c => c.textContent)))).toEqual([
    ["3", "12345678901234567890.12"], ["2", "12345678901234567890.12"], ["1", "12345678901234567890.12"],
  ]);
  await page.getByRole("button", { name: "运行指标", exact: true }).click();
  await expect(page.getByRole("region", { name: "最终排序指标" })).toContainText("排序输入 3 行 · 输出 3 行");
  await expect(page.getByRole("region", { name: "最终排序指标" })).toContainText("Finalize");
  await page.getByRole("button", { name: "执行图", exact: true }).click();
  await page.setViewportSize({ width: 390, height: 844 });
  const final = graph.getByRole("button", { name: /Finalize/ });
  await final.scrollIntoViewIfNeeded();
  await expect(final).toBeInViewport({ ratio: 0.9 });
  const finalCell = region.getByRole("row").filter({ hasText: "Finalize" }).getByRole("cell").first();
  await finalCell.scrollIntoViewIfNeeded();
  await expect(finalCell).toBeInViewport({ ratio: 0.9 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth + 1)).toBeTruthy();
});
