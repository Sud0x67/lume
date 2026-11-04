import {test,expect} from "@playwright/test";

test("SQL session and lost submission identity survive an actual Coordinator restart",async({page,request})=>{
  test.skip(process.env.LUME_SQL_JOURNAL_BROWSER!=="1","requires real Coordinator restart fixture");test.setTimeout(60000);
  await page.goto("/");const run=page.getByRole("button",{name:"▶ 运行 SQL"});await expect(run).toBeEnabled();
  const oldSession=await page.evaluate(()=>sessionStorage.getItem("lume.sql-session.v1"));
  const sql="SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='4194304';CREATE TABLE events(id BIGINT, plus AS id+1) WITH ('connector'='datagen','number-of-rows'='20','rows-per-second'='10000');SELECT SUM(plus) AS total FROM events";
  await page.getByRole("textbox",{name:"SQL 编辑器"}).fill(sql);
  let lost!:()=>void;const lostResponse=new Promise<void>(resolve=>{lost=resolve;});const keys:string[]=[];const instances:string[]=[];let operation="",job="";
  await page.route("**/api/v1/sql/sessions/*/statements",async route=>{
    keys.push(route.request().headers()["idempotency-key"]);instances.push(route.request().headers()["lume-instance-id"]);
    const response=await route.fetch();
    if(keys.length===1){const value=await response.json();operation=value.id;job=value.job_ids[0];await request.post("/__test/restart");await route.abort("failed");lost();return;}
    await route.fulfill({response});
  });
  await run.click();await lostResponse;await expect(page.getByRole("region",{name:"SQL 提交核对"})).toBeVisible();await page.reload();
  await expect(page.getByRole("button",{name:"核对原 SQL 提交",exact:true})).toBeEnabled();await expect(run).toBeDisabled();
  expect(await page.evaluate(()=>sessionStorage.getItem("lume.sql-session.v1"))).toBe(oldSession);
  await page.getByRole("button",{name:"核对原 SQL 提交",exact:true}).click();
  await expect(page.getByRole("region",{name:"SQL 提交核对"})).toHaveCount(0);
  await expect(page.getByRole("cell",{name:"230",exact:true})).toBeVisible({timeout:20000});
  expect(keys).toHaveLength(2);expect(new Set(keys).size).toBe(1);expect(new Set(instances).size).toBe(1);
  const jobs=(await(await request.get("/api/v1/jobs")).json()).items;expect(jobs.filter((j:{id:string})=>j.id===job)).toHaveLength(1);
  expect((await(await request.get(`/api/v1/operations/${operation}`)).json()).state).toBe("succeeded");
  const catalog=await(await request.get(`/api/v1/sql/sessions/${oldSession}`)).json();expect(catalog.persistent).toBe(true);expect(catalog.tables[0].schema[1].computed).toBe(true);
  await page.screenshot({path:"../../test-results/console-sql-journal.png",fullPage:true});
  await page.getByRole("textbox",{name:"SQL 编辑器"}).fill("DROP TABLE events;RESET");await expect(run).toBeEnabled();await run.click();await expect(page.getByText("DROP TABLE events · RESET",{exact:true})).toBeVisible();
  await page.reload();await expect(run).toBeEnabled();expect((await(await request.get(`/api/v1/sql/sessions/${oldSession}`)).json()).tables).toHaveLength(0);
});

test("an unadmitted SQL ticket is rejected across restart and can be forgotten without execution",async({page,request})=>{
  test.skip(process.env.LUME_SQL_JOURNAL_BROWSER!=="1","requires real Coordinator restart fixture");
  await page.goto("/");const run=page.getByRole("button",{name:"▶ 运行 SQL"});await expect(run).toBeEnabled();const before=(await(await request.get("/api/v1/jobs")).json()).items.length;
  await page.getByRole("textbox",{name:"SQL 编辑器"}).fill("CREATE TABLE never_created(v BIGINT) WITH ('connector'='datagen');SELECT * FROM never_created");
  let lost!:()=>void;const dropped=new Promise<void>(resolve=>{lost=resolve;});let posts=0;
  await page.route("**/api/v1/sql/sessions/*/statements",async route=>{
    posts++;if(posts===1){await request.post("/__test/restart");await route.abort("failed");lost();return;}const response=await route.fetch();await route.fulfill({response});
  });
  await run.click();await dropped;await page.reload();await page.getByRole("button",{name:"核对原 SQL 提交",exact:true}).click();
  await expect(page.getByRole("alert")).toContainText("service instance changed");await expect(run).toBeDisabled();
  expect((await(await request.get("/api/v1/jobs")).json()).items).toHaveLength(before);
  const session=await page.evaluate(()=>sessionStorage.getItem("lume.sql-session.v1"));expect((await(await request.get(`/api/v1/sql/sessions/${session}`)).json()).tables).toHaveLength(0);
  await page.setViewportSize({width:390,height:844});await page.getByText("查看原 SQL",{exact:true}).click();
  expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth)).toBe(true);
  await page.getByRole("button",{name:"仅移除 SQL 本地记录",exact:true}).click();await expect(run).toBeEnabled();expect(posts).toBe(2);
});

test("a lost SQL reply reuses the same session and key after browser reload",async({page,request})=>{
  await page.goto("/");const run=page.getByRole("button",{name:"▶ 运行 SQL"});await expect(run).toBeEnabled();const before=(await(await request.get("/api/v1/jobs")).json()).items.length;
  await page.getByRole("textbox",{name:"SQL 编辑器"}).fill("CREATE TABLE once_only(v BIGINT) WITH ('connector'='datagen','number-of-rows'='1');SELECT 7 AS value");
  const keys:string[]=[];let lost!:()=>void;const dropped=new Promise<void>(resolve=>{lost=resolve;});
  await page.route("**/api/v1/sql/sessions/*/statements",async route=>{keys.push(route.request().headers()["idempotency-key"]);const response=await route.fetch();if(keys.length===1){await route.abort("failed");lost();return;}await route.fulfill({response});});
  await run.click();await dropped;await page.reload();await page.getByRole("button",{name:"核对原 SQL 提交",exact:true}).click();
  await expect(page.getByRole("cell",{name:"7",exact:true})).toBeVisible();expect(keys).toHaveLength(2);expect(new Set(keys).size).toBe(1);
  expect((await(await request.get("/api/v1/jobs")).json()).items).toHaveLength(before+1);await expect(page.getByRole("region",{name:"SQL 提交核对"})).toHaveCount(0);
});

test("a lost partial-script error retains its receipt and displays the accepted prefix",async({page,request})=>{
  await page.goto("/");const run=page.getByRole("button",{name:"▶ 运行 SQL"});await expect(run).toBeEnabled();const before=(await(await request.get("/api/v1/jobs")).json()).items.length;
  await page.getByRole("textbox",{name:"SQL 编辑器"}).fill("CREATE TABLE kept(v BIGINT) WITH ('connector'='datagen','number-of-rows'='1');SELECT 3 AS value;SELECT missing");
  let lost!:()=>void;const dropped=new Promise<void>(resolve=>{lost=resolve;});let first="";const keys:string[]=[];
  await page.route("**/api/v1/sql/sessions/*/statements",async route=>{keys.push(route.request().headers()["idempotency-key"]);const response=await route.fetch();expect(response.status()).toBe(400);const value=await response.json();if(keys.length===1){first=value.id;await route.abort("failed");lost();return;}expect(value.id).toBe(first);await route.fulfill({response});});
  await run.click();await dropped;await page.reload();await page.getByRole("button",{name:"核对原 SQL 提交",exact:true}).click();
  await expect(page.getByRole("alert")).toContainText("unknown column");await expect(page.getByRole("cell",{name:"3",exact:true})).toBeVisible();
  await expect(page.getByRole("region",{name:"SQL 提交核对"})).toHaveCount(0);expect(new Set(keys).size).toBe(1);
  expect((await(await request.get("/api/v1/jobs")).json()).items).toHaveLength(before+1);
});
