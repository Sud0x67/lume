import {test,expect} from "@playwright/test";
test("actual partition tasks show four completed attempts on multiple Worker PIDs",async({page})=>{
 const job=process.env.LUME_PARALLEL_JOB;test.skip(!job,"requires parallel_batch_acceptance.py");
 await page.goto("/");await page.getByRole("button",{name:/作业管理/}).click();await page.getByRole("row").filter({has:page.getByText(job!,{exact:true})}).click();
 const region=page.getByRole("region",{name:"并行分区计算"});await expect(region).toContainText(`4 个计算分区 · 并发上限 ${process.env.LUME_TEST_PARALLELISM??"2"}`);await expect(region.getByRole("row")).toHaveCount(5);
 const rows=region.getByRole("row");const pids=new Set<string>();for(let index=1;index<=4;index++){const cells=rows.nth(index).getByRole("cell");await expect(cells.nth(1)).toHaveText("completed");pids.add((await cells.nth(2).innerText()).trim());await expect(cells.nth(5)).not.toHaveText("—");}expect(pids.size).toBeGreaterThanOrEqual(2);
 await expect(page.getByRole("region",{name:"Hash 分区集合"})).toContainText("4 个分区 · 4 个 Compute 消费者");
 const graph=page.getByLabel("并行执行图");await expect(graph).toBeVisible();
 await expect(graph.locator('path[data-from="exchange"]')).toHaveCount(4);await expect(graph.locator('path[data-to="finalize"]')).toHaveCount(4);
 const peers=await graph.locator('[data-node-id^="partition-"]').evaluateAll(nodes=>nodes.map(node=>({x:(node as HTMLElement).offsetLeft,y:(node as HTMLElement).offsetTop})));expect(new Set(peers.map(p=>p.x)).size).toBe(1);expect(new Set(peers.map(p=>p.y)).size).toBe(4);
 await expect(page.getByRole("region",{name:"批 Stage"})).toContainText("Stage 2 · Finalize");await expect(page.getByRole("region",{name:"批 Stage"})).toContainText("65536 行");
 await page.screenshot({path:`../../test-results/${process.env.LUME_TEST_SCREENSHOT??"console-parallel-batch.png"}`,fullPage:true});
 await page.setViewportSize({width:390,height:844});await expect(region).toBeVisible();expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth+1)).toBeTruthy();

});
