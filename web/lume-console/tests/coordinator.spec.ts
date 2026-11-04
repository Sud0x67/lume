import {test,expect} from "@playwright/test";
test("durable stream history survives actual Coordinator restart with original budget",async({page})=>{
  const id=process.env.LUME_DURABLE_JOB;test.skip(!id,"requires coordinator_acceptance.py and real Coordinator SIGKILL");
  await page.goto("/");await page.getByRole("button",{name:/作业管理/}).click();
  await page.getByRole("row").filter({has:page.getByText(id!,{exact:true})}).click();
  await expect(page.getByRole("heading",{name:"作业持久恢复",exact:true})).toBeVisible();
  await expect(page.getByText(/Coordinator 已恢复 1 次 · 自动重启 1 \/ 3/)).toBeVisible();
  await expect(page.getByText("3072",{exact:true}).first()).toBeVisible();
  await page.screenshot({path:"../../test-results/console-durable-coordinator.png",fullPage:true});
});
