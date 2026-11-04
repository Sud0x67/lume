import {test,expect} from "@playwright/test";
test("aligned two-Worker checkpoints expose actual controls and committed cuts",async({page})=>{
  const id=process.env.LUME_BARRIER_JOB;
  test.skip(!id,"requires the real v3 graph in barrier_acceptance.py");
  await page.goto("/");await page.getByRole("button",{name:/作业管理/}).click();
  await expect(page.getByRole("button",{name:"从恢复点恢复",exact:true})).toBeEnabled();
  await page.getByRole("row").filter({has:page.getByText(id!,{exact:true})}).click();
  await expect(page.getByText("Arrow Exchange",{exact:true})).toBeVisible();
  await page.getByRole("button",{name:"恢复点",exact:true}).click();
  await expect(page.getByRole("button",{name:"创建 Savepoint",exact:true})).toBeEnabled();
  await expect(page.getByRole("button",{name:"保存并停止",exact:true})).toBeEnabled();
  await expect(page.getByText(/此布局的周期快照与恢复尚未开放/)).toHaveCount(0);
  await expect(page.getByText(/当前支持单机单任务恢复/)).toHaveCount(0);
  await expect(page.getByRole("row").filter({hasText:"Checkpoint"}).first()).toBeVisible();
  await page.screenshot({path:"../../test-results/console-aligned-checkpoint.png",fullPage:true});
});
