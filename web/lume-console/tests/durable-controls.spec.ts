import {test,expect} from "@playwright/test";
test("lost Stop and Restore responses retain the original key across actual Coordinator restart",async({page,request})=>{
  test.skip(process.env.LUME_DURABLE_CONTROLS_BROWSER!=="1","requires isolated restart fixture");
  test.setTimeout(100000);
  await page.goto("/");
  await page.getByRole("textbox",{name:"SQL 编辑器"}).fill("SET 'lume.memory.limit'='4194304';CREATE TABLE events(id BIGINT) WITH ('connector'='datagen','rows-per-second'='40');SELECT COUNT(*) AS n FROM events");
  const submitted=page.waitForResponse(r=>r.request().method()==="POST"&&r.url().endsWith("/statements"));
  const run=page.getByRole("button",{name:"▶ 运行 SQL"});await expect(run).toBeEnabled();await run.click();
  const job=(await(await submitted).json()).job_ids[0];
  await page.getByRole("button",{name:/作业管理/}).click();await page.getByRole("row").filter({has:page.getByText(job,{exact:true})}).click();
  await page.getByRole("button",{name:"恢复点",exact:true}).click();
  const before=(await(await request.get("/api/v1/cluster")).json()).instance_id;
  const stops:string[]=[];let stopId="";let lostStop!:()=>void;const stopLost=new Promise<void>(resolve=>{lostStop=resolve;});
  await page.route("**/api/v1/jobs/*/actions",async route=>{
    const response=await route.fetch();
    if(route.request().postDataJSON().action==="stop"){
      stops.push(route.request().headers()["idempotency-key"]);
      if(stops.length===1){
        stopId=(await response.json()).id;
        await expect.poll(async()=>(await(await request.get(`/api/v1/operations/${stopId}`)).json()).state).toBe("succeeded");
        await request.post("/__test/restart");await route.abort("failed");lostStop();return;
      }
    }
    await route.fulfill({response});
  });
  await page.getByRole("button",{name:"保存并停止",exact:true}).click();await stopLost;
  await expect(page.getByRole("button",{name:"重试原请求",exact:true})).toBeVisible();
  await page.reload();
  const controls=page.getByRole("region",{name:"作业控制操作"});
  await expect(controls).toContainText("跨实例结果待核对");
  await page.getByRole("button",{name:"重试原请求",exact:true}).click();
  await expect(controls).toContainText("保存并停止 · 已完成");
  await expect(page.getByRole("button",{name:"重试原请求",exact:true})).toHaveCount(0);
  expect(stops).toHaveLength(2);expect(new Set(stops).size).toBe(1);
  const stopped=await(await request.get(`/api/v1/jobs/${job}`)).json();expect(stopped.state).toBe("stopped");
  expect(stopped.checkpoints.filter((p:{kind:string})=>p.kind==="stop")).toHaveLength(1);
  const after=(await(await request.get("/api/v1/cluster")).json()).instance_id;expect(after).not.toBe(before);
  const restores:string[]=[];let restoredJob="";let lostRestore!:()=>void;const restoreLost=new Promise<void>(resolve=>{lostRestore=resolve;});
  await page.route("**/api/v1/jobs/restore",async route=>{
    const response=await route.fetch();restores.push(route.request().headers()["idempotency-key"]);
    if(restores.length===1){restoredJob=(await response.json()).job_id;await request.post("/__test/restart");await route.abort("failed");lostRestore();return;}
    await route.fulfill({response});
  });
  // Reload returned to the SQL workbench; select the durable stopped Job again.
  await page.getByRole("button",{name:/作业管理/}).click();await page.getByRole("row").filter({has:page.getByText(job,{exact:true})}).click();
  await page.getByRole("button",{name:"恢复点",exact:true}).click();
  await page.getByRole("button",{name:"从此恢复 →",exact:true}).click();await restoreLost;
  await expect(page.getByRole("button",{name:"重试原请求",exact:true})).toBeVisible();await page.reload();
  await expect(controls).toContainText("跨实例结果待核对");await page.getByRole("button",{name:"重试原请求",exact:true}).click();
  await expect(controls).toContainText("恢复作业 · 已完成",{timeout:20000});
  await expect(page.getByText(restoredJob,{exact:true})).toBeVisible();
  expect(restores).toHaveLength(2);expect(new Set(restores).size).toBe(1);
  expect((await(await request.get("/api/v1/jobs")).json()).items).toHaveLength(2);
  await page.getByRole("button",{name:"恢复点",exact:true}).click();
  let neverAdmitted!:()=>void;const unknownLost=new Promise<void>(resolve=>{neverAdmitted=resolve;});let unknownPosts=0;
  await page.route("**/api/v1/jobs/*/actions",async route=>{
    if(route.request().postDataJSON().action==="savepoint"){
      unknownPosts++;
      if(unknownPosts===1){await request.post("/__test/restart");await route.abort("failed");neverAdmitted();return;}
    }
    const response=await route.fetch();await route.fulfill({response});
  });
  await page.getByRole("button",{name:"创建 Savepoint",exact:true}).click();await unknownLost;await page.reload();
  await expect(controls).toContainText("跨实例结果待核对");
  await page.getByRole("button",{name:"重试原请求",exact:true}).click();
  await expect(page.getByText(/service instance changed; only an exact/)).toBeVisible();
  await expect(page.getByRole("button",{name:"仅移除本地记录",exact:true})).toBeVisible();
  expect(unknownPosts).toBe(2);
  await page.screenshot({path:"../../test-results/console-durable-controls.png",fullPage:true});
  await page.getByRole("button",{name:"仅移除本地记录",exact:true}).click();
  await expect(page.getByRole("button",{name:"重试原请求",exact:true})).toHaveCount(0);
  expect((await(await request.get(`/api/v1/jobs/${restoredJob}`)).json()).checkpoints.filter((p:{kind:string})=>p.kind==="savepoint")).toHaveLength(0);
  await page.getByRole("button",{name:/作业管理/}).click();await page.getByRole("row").filter({has:page.getByText(restoredJob,{exact:true})}).click();
  await page.getByRole("button",{name:"取消作业",exact:true}).click();await expect(page.getByText("已取消",{exact:true})).toBeVisible();
});
