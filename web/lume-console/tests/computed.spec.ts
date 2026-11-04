import {test,expect} from "@playwright/test";
test("SQL workbench computes rows and Catalog visibly marks virtual columns",async({page})=>{
 await page.goto("/");
 await page.getByRole("textbox",{name:"SQL 编辑器"}).fill("SET 'lume.memory.limit'='4194304';CREATE TABLE ui_computed(n INT,doubled AS n*2) WITH ('connector'='datagen','number-of-rows'='3','rows-per-second'='100000');SELECT * FROM ui_computed");
 await page.getByRole("button",{name:"▶ 运行 SQL"}).click();
 await expect(page.getByRole("cell",{name:"6",exact:true})).toBeVisible();
 await page.getByRole("button",{name:/数据目录/}).click();
 await expect(page.getByRole("row").filter({has:page.getByRole("cell",{name:/doubled/})}).getByText("计算列",{exact:true})).toBeVisible();
 await page.screenshot({path:"../../test-results/console-computed-catalog.png",fullPage:true});
});
test("real derived columns belong to Source before the Arrow exchange",async({page})=>{
 const id=process.env.LUME_COMPUTED_JOB;test.skip(!id,"requires computed_acceptance.py and actual derived-column stages");
 await page.goto("/");await page.getByRole("button",{name:/作业管理/}).click();
 await page.getByRole("row").filter({has:page.getByText(id!,{exact:true})}).click();
 await expect(page.getByText("ComputedColumns",{exact:true})).toBeVisible();
 await expect(page.getByText("Arrow Exchange",{exact:true})).toBeVisible();
 await page.screenshot({path:"../../test-results/console-computed-columns.png",fullPage:true});
 const session=process.env.LUME_COMPUTED_SESSION;
 const catalog=await page.request.get(`/api/v1/sql/sessions/${session}`);expect(catalog.ok()).toBeTruthy();
 const data=await catalog.json();expect(data.tables.flatMap((t:{schema:{computed?:boolean}[]})=>t.schema).filter((f:{computed?:boolean})=>f.computed)).toHaveLength(5);
});
