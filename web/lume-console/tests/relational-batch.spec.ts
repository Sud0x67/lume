import {test,expect} from "@playwright/test";
test("real relation stages show two inputs, Join, Finalize and distinct Worker PIDs",async({page})=>{
 const job=process.env.LUME_RELATIONAL_DAG_JOB;test.skip(!job,"requires relational_batch_acceptance.py");
 await page.goto("/");await page.getByRole("button",{name:/作业管理/}).click();await page.getByRole("row").filter({has:page.getByText(job!,{exact:true})}).click();
 const region=page.getByRole("region",{name:"关系 Stage"});await expect(region.getByRole("row")).toHaveCount(5);await expect(region).toContainText("Finalize");
 const pids=await region.getByRole("row").evaluateAll(rows=>rows.slice(1).map(row=>row.children[2].textContent));expect(new Set(pids).size).toBe(2);
 const graph=page.getByLabel("并行执行图");await expect(graph.locator('path[data-to="rel-2"]')).toHaveCount(2);await expect(graph.locator('path[data-to="rel-3"]')).toHaveCount(1);
 await expect(page.getByRole("region",{name:"Join 执行详情"})).toContainText("FULL · hash · completed");
 await page.screenshot({path:"../../test-results/console-relational-dag.png",fullPage:true});await page.setViewportSize({width:390,height:844});await expect(region).toBeVisible();expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth+1)).toBeTruthy();
});
