import {test,expect} from "@playwright/test";
test("rebooted Coordinator shows the same durable batch and final result history",async({page})=>{
  const id=process.env.LUME_DURABLE_BATCH_JOB;test.skip(!id,"requires batch_coordinator_acceptance.py and actual Coordinator SIGKILL");
  await page.goto("/");await page.getByRole("button",{name:/作业管理/}).click();
  await page.getByRole("row").filter({has:page.getByText(id!,{exact:true})}).click();
  await expect(page.getByRole("heading",{name:"批作业持久恢复",exact:true})).toBeVisible();
  await expect(page.getByText(/Coordinator 已恢复 1 次 · Stage 重试 1 \/ 2/)).toBeVisible();
  await expect(page.getByText("已完成",{exact:true}).first()).toBeVisible();
  await page.screenshot({path:"../../test-results/console-batch-coordinator.png",fullPage:true});
});
