import { test, expect } from "@playwright/test";

test("Shared CTE has one producer and two actual consumers", async ({ page }) => {
  const job = process.env.LUME_SHARED_CTE_JOB;
  test.skip(!job, "requires shared_cte_acceptance.py");
  await page.goto("/");
  await page.getByRole("button", { name: /作业管理/ }).click();
  await page.getByRole("row").filter({ has: page.getByText(job!, { exact: true }) }).click();
  const region = page.getByRole("region", { name: "关系 Stage" });
  await expect(region.getByRole("row")).toHaveCount(10);
  const graph = page.getByLabel("并行执行图");
  await expect(region.getByRole("row").filter({ hasText: "Union All" })).toHaveCount(1);
  await expect(graph.locator('path[data-to="rel-7"]')).toHaveCount(2);
  await expect(graph.locator('path[data-to="rel-8"]')).toHaveCount(1);
  await expect(region.getByRole("row").filter({ hasText: "Shared CTE" })).toHaveCount(1);
  await expect(graph.locator('path[data-from="rel-0"]')).toHaveCount(2);
  const pids = await region.getByRole("row").evaluateAll(rows => rows.slice(1).map(r => r.children[2].textContent));
  expect(new Set(pids).size).toBe(2);
  await page.screenshot({ path: "../../test-results/console-shared-cte.png", fullPage: true });
  await page.setViewportSize({ width: 390, height: 844 });
  const final = graph.getByRole("button", { name: /Finalize/ });
  await final.scrollIntoViewIfNeeded();
  await expect(final).toBeInViewport({ ratio: 0.9 });
  const finalCell = region.getByRole("row").filter({ hasText: "Finalize" }).getByRole("cell").first();
  await finalCell.scrollIntoViewIfNeeded();
  await expect(finalCell).toBeInViewport({ ratio: 0.9 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth + 1)).toBeTruthy();
});
