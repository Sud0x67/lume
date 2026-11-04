import { test, expect } from "@playwright/test";

test("disk state backend snapshots and restores through the Console", async ({
  page,
  request,
}) => {
  await page.goto("/");
  await page
    .getByRole("textbox", { name: "SQL 编辑器" })
    .fill(
      "SET 'lume.state.backend'='disk'; SET 'lume.memory.limit'='4194304'; CREATE TABLE counter(v BIGINT) WITH ('connector'='datagen','rows-per-second'='40'); SELECT COUNT(DISTINCT v) AS n,SUM(v) AS total FROM counter",
    );
  const submission = page.waitForResponse(
    (response) =>
      response.request().method() === "POST" &&
      response.url().endsWith("/statements"),
  );
  const run = page.getByRole("button", { name: "▶ 运行 SQL" });
  await expect(run).toBeEnabled();
  await run.click();
  const jobId = (await (await submission).json()).job_ids[0];
  await page.getByRole("button", { name: /作业管理/ }).click();
  await page.getByRole("row").filter({ has: page.getByText(jobId, { exact: true }) }).click();
  await expect(page.getByText("磁盘状态后端", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "恢复点", exact: true }).click();
  await page.getByRole("button", { name: "保存并停止", exact: true }).click();
  await expect(page.getByText("已停止", { exact: true })).toBeVisible();
  await expect(page.getByText(/状态文件 .* KB/)).toBeVisible();
  const stopped = await (await request.get(`/api/v1/jobs/${jobId}`)).json();
  expect(stopped.state_backend).toBe("disk");
  expect(stopped.snapshot_attempts.at(-1).phase).toBe("completed");
  await expect(page.getByText(/保留最近 3 个周期 Checkpoint/)).toBeVisible();
  expect(stopped.checkpoints[0].state_bytes).toBeGreaterThan(0);
  expect(stopped.checkpoints[0].bytes).toBe(
    stopped.checkpoints[0].metadata_bytes +
      stopped.checkpoints[0].state_bytes +
      stopped.checkpoints[0].sink_bytes,
  );
  await page.screenshot({
    path: "../../test-results/console-disk-state.png",
    fullPage: true,
  });
  await page.getByRole("button", { name: "从此恢复 →", exact: true }).click();
  await expect(page.getByText("运行中", { exact: true })).toBeVisible();
  await expect(page.getByText("磁盘状态后端", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "保存并停止", exact: true }).click();
  await expect(page.getByText("已停止", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "结果", exact: true }).click();
  const cells = page.getByRole("cell");
  await expect(cells).toHaveCount(2);
  const n = BigInt((await cells.nth(0).innerText()).trim());
  expect(n).toBeGreaterThanOrEqual(BigInt(stopped.metrics.input_rows));
  expect((await cells.nth(1).innerText()).trim()).toBe(
    String((n * (n + 1n)) / 2n),
  );
});
