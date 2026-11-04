import {test,expect} from "@playwright/test";

test("lost Savepoint and Restore responses reuse the same request, including after reload",async({page,request})=>{
  await page.goto("/");
  await page.getByRole("textbox",{name:"SQL 编辑器"}).fill("SET 'execution.checkpointing.interval'='30 ms'; CREATE TABLE counter(v BIGINT) WITH ('connector'='datagen','rows-per-second'='40'); SELECT COUNT(*) AS n,SUM(v) AS total FROM counter");
  const submitted=page.waitForResponse(r=>r.request().method()==="POST"&&r.url().endsWith("/statements"));
  const run=page.getByRole("button",{name:"▶ 运行 SQL"});await expect(run).toBeEnabled();await run.click();
  const id=(await(await submitted).json()).job_ids[0];
  await page.getByRole("button",{name:/作业管理/}).click();await page.getByRole("row").filter({has:page.getByText(id,{exact:true})}).click();
  await page.getByRole("button",{name:"恢复点",exact:true}).click();
  const saveKeys:string[]=[];let saveId="";
  await page.route("**/api/v1/jobs/*/actions",async route=>{
    const body=route.request().postDataJSON();
    const response=await route.fetch();
    if(body.action==="savepoint"){
      saveKeys.push(route.request().headers()["idempotency-key"]);
      if(saveKeys.length===1){saveId=(await response.json()).id;await route.abort("failed");return;}
    }
    await route.fulfill({response});
  });
  await page.getByRole("button",{name:"创建 Savepoint",exact:true}).click();
  await expect(page.getByRole("button",{name:"重试原请求",exact:true})).toBeVisible();
  await page.getByRole("button",{name:"重试原请求",exact:true}).click();
  const controls=page.getByRole("region",{name:"作业控制操作"});
  await expect(controls).toContainText("Savepoint · 已完成");
  expect(saveKeys).toHaveLength(2);expect(new Set(saveKeys).size).toBe(1);expect(saveKeys[0]).toBeTruthy();
  const saved=await(await request.get(`/api/v1/jobs/${id}`)).json();
  expect(saved.checkpoints.filter((p:{kind:string})=>p.kind==="savepoint")).toHaveLength(1);
  expect((await(await request.get(`/api/v1/operations/${saveId}`)).json()).state).toBe("succeeded");
  await page.getByRole("button",{name:"保存并停止",exact:true}).click();
  await expect(page.getByText("已停止",{exact:true})).toBeVisible();
  await expect(controls).toContainText("保存并停止 · 已完成");
  const beforeRestore=(await(await request.get("/api/v1/jobs")).json()).items.length;
  const restoreKeys:string[]=[];let restoredId="";
  await page.route("**/api/v1/jobs/restore",async route=>{
    restoreKeys.push(route.request().headers()["idempotency-key"]);
    const response=await route.fetch();
    if(restoreKeys.length===1){restoredId=(await response.json()).job_id;await route.abort("failed");return;}
    await route.fulfill({response});
  });
  await page.getByRole("button",{name:"从此恢复 →",exact:true}).first().click();
  await expect(page.getByRole("button",{name:"重试原请求",exact:true})).toBeVisible();
  await page.reload();
  await expect(page.getByRole("button",{name:"重试原请求",exact:true})).toBeEnabled();
  await page.getByRole("button",{name:"重试原请求",exact:true}).click();
  await expect(page.getByText("运行中",{exact:true})).toBeVisible();
  await expect(page.getByText(restoredId,{exact:true})).toBeVisible();
  await expect(page.getByRole("region",{name:"作业控制操作"})).toContainText("恢复作业 · 已完成");
  expect(restoreKeys).toHaveLength(2);expect(new Set(restoreKeys).size).toBe(1);
  const jobs=(await(await request.get("/api/v1/jobs")).json()).items;
  expect(jobs).toHaveLength(beforeRestore+1);
  expect(jobs.filter((job:{id:string})=>job.id===restoredId)).toHaveLength(1);
  await page.screenshot({path:"../../test-results/console-control-retry.png",fullPage:true});
  await page.getByRole("button",{name:"取消作业",exact:true}).click();
  await expect(page.getByText("已取消",{exact:true})).toBeVisible();
});
