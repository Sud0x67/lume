import {test,expect} from "@playwright/test";
test("actual one-slot batch stages show a blocking partition and released Source",async({page})=>{
  const id=process.env.LUME_BATCH_JOB;test.skip(!id,"requires batch_acceptance.py and actual single-slot stages");
  await page.goto("/");await page.getByRole("button",{name:/作业管理/}).click();
  await expect(page.getByRole("button",{name:"从恢复点恢复",exact:true})).toBeEnabled();
  await page.getByRole("row").filter({has:page.getByText(id!,{exact:true})}).click();
  await expect(page.getByText("Blocking Shuffle",{exact:true})).toBeVisible();
  await expect(page.getByRole("heading",{name:"批 Stage · 资源按阶段复用"})).toBeVisible();
  await expect(page.getByText(/Stage 0 · Source 物化 · 第 1 代 · 已完成并回收/)).toBeVisible();
  await expect(page.getByText(/Stage 1 · Compute · 第 1 代 · 已完成/)).toBeVisible();
  await page.screenshot({path:"../../test-results/console-batch-stages.png",fullPage:true});
});
