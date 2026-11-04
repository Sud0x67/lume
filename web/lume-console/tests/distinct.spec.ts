import {test,expect} from "@playwright/test";
test("actual blocking batch DISTINCT shows deduplication and Spill counters",async({page})=>{
  const id=process.env.LUME_DISTINCT_JOB;test.skip(!id,"requires distinct_acceptance.py and actual external DISTINCT");
  await page.goto("/");await page.getByRole("button",{name:/作业管理/}).click();
  await page.getByRole("row").filter({has:page.getByText(id!,{exact:true})}).click();
  await expect(page.getByText("Distinct",{exact:true})).toBeVisible();
  await expect(page.getByText("Blocking Shuffle",{exact:true})).toBeVisible();
  await page.getByRole("button",{name:"运行指标",exact:true}).click();
  await expect(page.getByRole("heading",{name:"批外部去重 · 完成"})).toBeVisible();
  await expect(page.getByText("去重输入 24576 行 · 输出 8192 行")).toBeVisible();
  await expect(page.getByText(/累计 Spill/)).toBeVisible();
  await page.screenshot({path:"../../test-results/console-external-distinct.png",fullPage:true});
});
