import {test,expect} from "@playwright/test";
test("real Worker external sort reports spill, buffer estimate and completion",async({page})=>{
  const id=process.env.LUME_SORT_JOB;test.skip(!id,"requires sort_acceptance.py and actual external sorting");
  await page.goto("/");await page.getByRole("button",{name:/作业管理/}).click();
  await page.getByRole("row").filter({has:page.getByText(id!,{exact:true})}).click();
  await expect(page.getByText("Arrow Exchange",{exact:true})).toBeVisible();
  await page.getByRole("button",{name:"运行指标",exact:true}).click();
  await expect(page.getByRole("heading",{name:"批外部排序 · 完成"})).toBeVisible();
  await expect(page.getByText(/排序输入 30000 行 · 输出 30000 行/)).toBeVisible();
  await expect(page.getByText(/缓冲估算不代表进程 RSS/)).toBeVisible();
  await page.screenshot({path:"../../test-results/console-external-sort.png",fullPage:true});
});
