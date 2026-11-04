import {test,expect} from "@playwright/test";

test("incremental Join shows both state sides and restores the same matching prefix",async({page,request})=>{
  test.skip(process.env.LUME_STREAM_JOIN_BROWSER!=="1","requires stream_join_browser.py");
  test.setTimeout(60000);
  const jobs:string[]=[],errors:string[]=[];page.on("pageerror",e=>errors.push(e.message));
  try {
    await page.goto("/");
    const source=(name:string)=>`CREATE TABLE ${name}(id BIGINT,k AS id%4) WITH ('connector'='datagen','rows-per-second'='20');`;
    await page.getByRole("textbox",{name:"SQL 编辑器"}).fill("SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='4194304';"+source("a")+source("b")+"SELECT a.id AS left_id,b.id AS right_id FROM a JOIN b ON a.k=b.k");
    await page.getByRole("button",{name:"◇ 执行计划",exact:true}).click();
    await expect(page.getByRole("region",{name:"物理执行计划"})).toContainText("multi_source_stream");
    expect((await(await request.get("/api/v1/jobs")).json()).items).toHaveLength(0);
    const submitted=page.waitForResponse(r=>r.request().method()==="POST"&&r.url().endsWith("/statements"));
    await page.getByRole("button",{name:"▶ 运行 SQL"}).click();const job=(await(await submitted).json()).job_ids[0];jobs.push(job);
    await expect.poll(async()=>Number((await(await request.get(`/api/v1/jobs/${job}`)).json()).metrics.input_rows)).toBeGreaterThan(16);
    await page.getByRole("button",{name:/作业管理/}).click();
    await page.getByRole("row").filter({has:page.getByText(job,{exact:true})}).click();
    const graph=page.getByLabel("并行执行图");const node=graph.getByRole("button",{name:/Join/});await expect(node).toBeVisible();
    const details=page.getByRole("region",{name:"Join 执行详情"});await expect(details).toContainText("INNER · incremental_hash · streaming");
    await expect(page.getByText("多 Source 一致切面",{exact:true})).toBeVisible();
    await page.getByRole("button",{name:"恢复点",exact:true}).click();await page.getByRole("button",{name:"保存并停止",exact:true}).click();
    await expect(page.getByText("已停止",{exact:true})).toBeVisible();
    const stopped=await(await request.get(`/api/v1/jobs/${job}`)).json();
    expect(Number(stopped.joins[0].left_rows)+Number(stopped.joins[0].right_rows)).toBe(Number(stopped.metrics.input_rows));
    const restored=page.waitForResponse(r=>r.request().method()==="POST"&&r.url().endsWith("/jobs/restore"));
    await page.getByRole("button",{name:"从此恢复 →",exact:true}).and(page.locator(":enabled")).click();
    const next=(await(await restored).json()).job_ids[0];jobs.push(next);
    await expect.poll(async()=>Number((await(await request.get(`/api/v1/jobs/${next}`)).json()).metrics.input_rows)).toBeGreaterThan(Number(stopped.metrics.input_rows)+8);
    await page.getByRole("button",{name:"保存并停止",exact:true}).click();await expect(page.getByText("已停止",{exact:true})).toBeVisible();
    const done=await(await request.get(`/api/v1/jobs/${next}`)).json();expect(new Set(done.placements.map((p:{process_id:number})=>p.process_id)).size).toBe(3);
    const left=Number(done.joins[0].left_rows),right=Number(done.joins[0].right_rows);
    const expected:string[]=[];for(let a=1;a<=left;a++)for(let b=1;b<=right;b++)if(a%4===b%4)expected.push(`${a},${b}`);
    expect(done.rows.map((r:string[])=>r.join(",")).sort()).toEqual(expected.sort());
    expect(Number(done.metrics.output_rows)).toBe(expected.length);
    await page.getByRole("button",{name:"结果",exact:true}).click();
    await expect(page.getByRole("columnheader",{name:/left_id/})).toContainText("BIGINT");
    await page.getByRole("button",{name:"执行图",exact:true}).click();await node.scrollIntoViewIfNeeded();
    await page.screenshot({path:"../../test-results/console-stream-join.png",fullPage:true});
    await page.setViewportSize({width:390,height:844});await node.scrollIntoViewIfNeeded();await expect(node).toBeInViewport({ratio:0.9});
    expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth+1)).toBeTruthy();
    await page.screenshot({path:"../../test-results/console-stream-join-mobile.png",fullPage:true});expect(errors).toEqual([]);
  } finally {for(const job of jobs)await request.post(`/api/v1/jobs/${job}/actions`,{data:{action:"cancel"}});}
});
