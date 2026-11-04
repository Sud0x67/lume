import { test, expect } from "@playwright/test";

test("USING shows its physical Join and coalesced result key", async ({ page }) => {
  const job = process.env.LUME_USING_JOB;
  test.skip(!job, "requires using_join_acceptance.py");
  await page.goto("/");
  await page.getByRole("button", { name: /作业管理/ }).click();
  await page.getByRole("row").filter({ has: page.getByText(job!, { exact: true }) }).click();
  const region = page.getByRole("region", { name: "关系 Stage" });
  await expect(region.getByRole("row")).toHaveCount(5);
  const graph = page.getByLabel("并行执行图");
  await expect(graph.locator('path[data-to="rel-2"]')).toHaveCount(2);
  await expect(region.getByRole("row").filter({ hasText: "Finalize" })).toHaveCount(1);
  const pids = await region.getByRole("row").evaluateAll(rows => rows.slice(1).map(r => r.children[2].textContent));
  expect(new Set(pids).size).toBe(2);
  await page.getByRole("button", { name: "结果", exact: true }).click();
  const table = page.getByRole("table").filter({ has: page.getByRole("columnheader", { name: /^ak/ }) });
  await expect(table.getByRole("columnheader")).toContainText(["k", "ak", "bk", "d"]);
  await expect(table.getByRole("row")).toHaveCount(4);
  await expect(table.getByRole("row").last().getByRole("cell")).toHaveText(["3", "NULL", "3", "12345678901234567890.12"]);
  await page.screenshot({ path: "../../test-results/console-using-join.png", fullPage: true });
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth + 1)).toBeTruthy();
});
