import { test, expect } from "@playwright/test";
const sql = `SET 'execution.runtime-mode'='batch'; SELECT k, SUM(v) AS total FROM (VALUES (1, 10.00), (1, 20.00), (2, 7.00)) AS t(k,v) GROUP BY k ORDER BY k;`;
test("conditional SQL preserves branch precision and diagnoses invalid unused branches", async ({ page }) => {
  await page.goto("/");
  const editor=page.getByRole("textbox",{name:"SQL 编辑器"});
  await editor.fill("SELECT CASE 2 WHEN 1 THEN 0.1 ELSE 0.12 END AS chosen,COALESCE(0.1,0.12) AS fallback");
  const run=page.getByRole("button",{name:"▶ 运行 SQL"});
  await expect(run).toBeEnabled();
  await run.click();
  await expect(page.getByRole("cell",{name:"0.12",exact:true})).toBeVisible();
  await expect(page.getByRole("cell",{name:"0.10",exact:true})).toBeVisible();
  await editor.fill("SELECT CASE WHEN TRUE THEN 0.1 ELSE BOGUS(1) END");
  await run.click();
  await expect(page.getByRole("alert")).toContainText("BOGUS");
  await expect(page.getByRole("cell",{name:"0.12",exact:true})).toHaveCount(0);
  await expect(page.getByRole("cell",{name:"0.10",exact:true})).toHaveCount(0);
  await page.screenshot({path:"../../test-results/console-expression-types.png",fullPage:true});
});
test("submit, inspect real plan and results, navigate to job details", async ({
  page,
}) => {
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.goto("/");
  const editor = page.getByRole("textbox", { name: "SQL 编辑器" });
  await editor.fill(sql);
  const run = page.getByRole("button", { name: "▶ 运行 SQL" });
  await expect(run).toBeEnabled();
  await page.getByRole("button", { name: "◇ 执行计划", exact: true }).click();
  await expect(page.getByRole("region", { name: "物理执行计划" })).toContainText("single_task");
  await expect(page.getByRole("button", { name: /Query Kernel/ })).toBeVisible();
  await page.getByRole("button", { name: "逻辑计划", exact: true }).click();
  await expect(
    page.getByRole("button", { name: /HashAggregate/ }),
  ).toBeVisible();
  const submissionResponse = page.waitForResponse(
    (response) =>
      response.request().method() === "POST" &&
      response.url().endsWith("/statements"),
  );
  await run.click();
  const jobId = (await (await submissionResponse).json()).job_ids[0];
  await expect(page.getByText("已完成", { exact: true })).toBeVisible();
  await expect(
    page.getByRole("cell", { name: "30.00", exact: true }),
  ).toBeVisible();
  await expect(
    page.getByRole("cell", { name: "7.00", exact: true }),
  ).toBeVisible();
  await page.getByRole("button", { name: /作业管理/ }).click();
  await page.getByRole("row").filter({ has: page.getByText(jobId, { exact: true }) }).click();
  await expect(
    page.getByRole("button", { name: /HashAggregate/ }),
  ).toBeVisible();
  await page.getByRole("button", { name: "运行指标", exact: true }).click();
  await expect(
    page.getByText("不适用（最终提交）", { exact: true }),
  ).toBeVisible();
  await page.screenshot({
    path: "../../test-results/console-job.png",
    fullPage: true,
  });
  expect(errors).toEqual([]);
});
test("a running unbounded query can be cancelled from the Console", async ({
  page,
}) => {
  await page.goto("/");
  await page
    .getByRole("textbox", { name: "SQL 编辑器" })
    .fill(
      "CREATE TABLE events(id BIGINT) WITH ('connector'='datagen','rows-per-second'='10'); SELECT * FROM events;",
    );
  const run = page.getByRole("button", { name: "▶ 运行 SQL" });
  await expect(run).toBeEnabled();
  await run.click();
  await expect(page.getByText("运行中", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "取消作业", exact: true }).click();
  await expect(page.getByText("已取消", { exact: true })).toBeVisible();
});
test("SQL diagnostics and narrow layout stay usable", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.goto("/");
  await page
    .getByRole("textbox", { name: "SQL 编辑器" })
    .fill("SELECT missing_column;");
  const run = page.getByRole("button", { name: "▶ 运行 SQL" });
  await expect(run).toBeEnabled();
  await run.click();
  await expect(page.getByRole("alert")).toContainText("unknown column");
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= window.innerWidth,
    ),
  ).toBeTruthy();
  await page.screenshot({
    path: "../../test-results/console-mobile.png",
    fullPage: true,
  });
});

test("stop with a savepoint and restore a running aggregate through the Console", async ({
  page,
}) => {
  await page.goto("/");
  await page
    .getByRole("textbox", { name: "SQL 编辑器" })
    .fill(
      "CREATE TABLE counter(v BIGINT) WITH ('connector'='datagen','rows-per-second'='40'); SELECT COUNT(*) AS n,SUM(v) AS total FROM counter;",
    );
  const run = page.getByRole("button", { name: "▶ 运行 SQL" });
  await expect(run).toBeEnabled();
  const submissionResponse = page.waitForResponse(
    (response) =>
      response.request().method() === "POST" &&
      response.url().endsWith("/statements"),
  );
  await run.click();
  const jobId = (await (await submissionResponse).json()).job_ids[0];
  await expect(page.getByText("运行中", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: /作业管理/ }).click();
  await page.getByRole("row").filter({ has: page.getByText(jobId, { exact: true }) }).click();
  await page.getByRole("button", { name: "恢复点", exact: true }).click();
  await page.getByRole("button", { name: "保存并停止", exact: true }).click();
  await expect(page.getByText("已停止", { exact: true })).toBeVisible();
  await expect(
    page.getByRole("button", { name: "从此恢复 →", exact: true }),
  ).toBeEnabled();
  await page.screenshot({
    path: "../../test-results/console-savepoint.png",
    fullPage: true,
  });
  await page.getByRole("button", { name: "从此恢复 →", exact: true }).click();
  await expect(page.getByText("运行中", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "保存并停止", exact: true }).click();
  await expect(page.getByText("已停止", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "结果", exact: true }).click();
  await expect(page.getByRole("columnheader", { name: /total/ })).toBeVisible();
  await expect(
    page.getByRole("cell").filter({ hasText: /^[0-9]+$/ }),
  ).toHaveCount(2);
});

test("restore from a copied checkpoint path in the jobs dialog", async ({
  page,
}) => {
  await page.goto("/");
  await page
    .getByRole("textbox", { name: "SQL 编辑器" })
    .fill("SELECT 7 AS value;");
  const run = page.getByRole("button", { name: "▶ 运行 SQL" });
  await expect(run).toBeEnabled();
  const response = page.waitForResponse(
    (response) =>
      response.request().method() === "POST" &&
      response.url().endsWith("/statements"),
  );
  await run.click();
  const original = (await (await response).json()).job_ids[0];
  await expect(page.getByText("已完成", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: /作业管理/ }).click();
  await page.getByRole("row").filter({ has: page.getByText(original, { exact: true }) }).click();
  await page.getByRole("button", { name: "恢复点", exact: true }).click();
  const location = await page.getByTitle(/checkpoint-/).getAttribute("title");
  expect(location).toBeTruthy();
  await page.getByRole("button", { name: /作业管理/ }).click();
  await page.getByRole("button", { name: "从恢复点恢复", exact: true }).click();
  await page
    .getByRole("textbox", { name: "恢复点路径", exact: true })
    .fill(location!);
  await page.getByRole("button", { name: "恢复作业", exact: true }).click();
  await expect(page.getByRole("dialog")).not.toBeVisible();
  await expect(page.getByText("已完成", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "结果", exact: true }).click();
  await expect(
    page.getByRole("cell", { name: "7", exact: true }),
  ).toBeVisible();
});
