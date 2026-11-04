import {test,expect} from "@playwright/test";
test("real hash partition set displays four partitions and one Compute consumer",async({page})=>{
  const job=process.env.LUME_HASH_JOB;test.skip(!job,"requires actual partitioned batch in hash_shuffle_acceptance.py");
  await page.goto("/");await page.getByRole("button",{name:/作业管理/}).click();await page.getByRole("row").filter({has:page.getByText(job!,{exact:true})}).click();
  const panel=page.getByRole("region",{name:"Hash 分区集合"});await expect(panel).toContainText("4 个分区 · 1 个 Compute 消费者");await expect(panel.getByRole("row")).toHaveCount(5);await expect(panel).toContainText("不代表当前磁盘占用");
  const rows=await panel.getByRole("row").allTextContents();expect(rows.slice(1).map(row=>row.match(/^\d/)?.[0])).toEqual(["0","1","2","3"]);
  await page.screenshot({path:"../../test-results/console-hash-shuffle.png",fullPage:true});
});
