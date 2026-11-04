import { test, expect } from "@playwright/test";

test("native snapshot preparation failure and cleanup warnings are visible", async ({ page }) => {
  const failure = process.env.LUME_SNAPSHOT_FAIL_JOB_ID;
  const maintenance = process.env.LUME_SNAPSHOT_MAINTENANCE_JOB_ID;
  test.skip(!failure || !maintenance, "requires the retention acceptance engine and actual failure jobs");
  await page.goto("/");
  await page.getByRole("button", { name: /作业管理/ }).click();
  await page.getByRole("row").filter({ has: page.getByText(failure!, { exact: true }) }).click();
  await page.getByRole("button", { name: "恢复点", exact: true }).click();
  await expect(page.getByRole("region", { name: "快照尝试" })).toContainText("准备失败");
  await expect(page.getByRole("region", { name: "快照尝试" }).getByRole("alert")).toBeVisible();
  await page.screenshot({ path: "../../test-results/console-snapshot-failure.png", fullPage: true });
  await page.getByRole("button", { name: /作业管理/ }).click();
  await page.getByRole("row").filter({ has: page.getByText(maintenance!, { exact: true }) }).click();
  await page.getByRole("button", { name: "恢复点", exact: true }).click();
  await expect(page.getByRole("alert")).toContainText("恢复点回收未完成");
  await expect(page.getByText(/保留最近 2 个周期 Checkpoint/)).toBeVisible();
  await page.screenshot({ path: "../../test-results/console-checkpoint-cleanup.png", fullPage: true });
});
