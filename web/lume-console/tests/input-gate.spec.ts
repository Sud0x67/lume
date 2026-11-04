import { test, expect } from "@playwright/test";

test("a premature channel EOF shows failure without offering a partial recovery point", async ({ page, request }) => {
  const job = process.env.LUME_INPUT_GATE_JOB;
  test.skip(!job, "requires input_gate_acceptance.py and an actual malformed channel job");
  const errors: string[] = [];
  page.on("pageerror", error => errors.push(error.message));
  await page.goto("/");
  await page.getByRole("button", { name: /作业管理/ }).click();
  await page.getByRole("row").filter({ has: page.getByText(job!, { exact: true }) }).click();
  await expect(page.getByText("失败", { exact: true }).first()).toBeVisible();
  await expect(page.getByText(/input control event splits an unfinished Source batch/)).toBeVisible();
  const value = await (await request.get(`/api/v1/jobs/${job}`)).json();
  expect(value.state).toBe("failed");
  expect(value.checkpoints).toEqual([]);
  expect(value.output_files).toEqual([]);
  expect(new Set(value.placements.map((p: { process_id: number }) => p.process_id)).size).toBe(2);
  await page.getByRole("button", { name: "恢复点", exact: true }).click();
  await expect(page.getByRole("button", { name: "从此恢复 →", exact: true })).toHaveCount(0);
  await page.screenshot({ path: "../../test-results/console-input-gate.png", fullPage: true });
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth + 1)).toBeTruthy();
  expect(errors).toEqual([]);
});
