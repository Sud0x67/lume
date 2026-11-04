import { test, expect } from "@playwright/test";

test("Kafka recovery point displays actual partition offsets", async ({
  page,
}) => {
  const jobId = process.env.LUME_KAFKA_JOB;
  test.skip(
    !jobId,
    "run through scripts/kafka_acceptance.py with a real broker",
  );
  await page.goto("/");
  await page.getByRole("button", { name: /作业管理/ }).click();
  await page.getByRole("row").filter({ has: page.getByText(jobId!, { exact: true }) }).click();
  await page.getByRole("button", { name: "恢复点", exact: true }).click();
  const checkpoint = page
    .getByRole("row")
    .filter({ hasText: "停止保存点" })
    .first();
  await expect(checkpoint).toContainText("34 条记录");
  await checkpoint.getByText("3 个分区", { exact: true }).click();
  await expect(
    checkpoint.getByText(/orders \/ 0.*下次 offset 26/),
  ).toBeVisible();
  await expect(
    checkpoint.getByText(/orders \/ 1.*下次 offset 26/),
  ).toBeVisible();
  await expect(
    checkpoint.getByText(/orders \/ 2.*下次 offset 6/),
  ).toBeVisible();
  await page.screenshot({
    path: "../../test-results/console-kafka-offsets.png",
    fullPage: true,
  });
});
