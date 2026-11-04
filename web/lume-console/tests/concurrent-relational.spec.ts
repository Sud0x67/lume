import { test, expect } from "@playwright/test";

test("independent relation inputs show concurrent running states and actual Worker PIDs", async ({ page }) => {
  const job = process.env.LUME_CONCURRENT_REL_JOB;
  test.skip(!job, "requires concurrent_relational_acceptance.py");
  await page.goto("/");
  await page.getByRole("button", { name: /作业管理/ }).click();
  await page.getByRole("row").filter({ has: page.getByText(job!, { exact: true }) }).click();
  const region = page.getByRole("region", { name: "关系 Stage" });
  const inputs = region.getByRole("row").filter({ hasText: "Input" });
  await expect(inputs).toHaveCount(2);
  await expect.poll(async () => inputs.evaluateAll(rows => rows.map(row => row.children[1].textContent))).toEqual(["running", "running"]);
  const pids = await inputs.evaluateAll(rows => rows.map(row => row.children[2].textContent));
  expect(new Set(pids).size).toBe(2);
  expect(pids.every(pid => /^\d+$/.test(pid || ""))).toBeTruthy();
  await expect(region.getByRole("row").filter({ hasText: "Finalize" })).toContainText("pending");
  await expect(page.getByLabel("并行执行图").locator('path[data-to="rel-2"]')).toHaveCount(2);
  await page.screenshot({ path: "../../test-results/console-concurrent-relational.png", fullPage: true });
});
