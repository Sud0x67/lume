import {test,expect} from "@playwright/test";

test("relational event-time CUMULATE preserves windows and watermarks across graph restore",async({page,request})=>{
  test.skip(process.env.LUME_REL_TIME_BROWSER!=="1","requires relational_time_browser.py");
  test.setTimeout(60000);
  const jobs:string[]=[],errors:string[]=[];
  page.on("pageerror",error=>errors.push(error.message));
  try {
    await page.goto("/");
    const source=(name:string)=>`CREATE TABLE ${name}(id BIGINT,ts TIMESTAMP(3),WATERMARK FOR ts AS ts-INTERVAL '0.125' SECOND) WITH ('connector'='datagen','rows-per-second'='40');`;
    await page.getByRole("textbox",{name:"SQL 编辑器"}).fill("SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='4194304';"+source("a")+source("b")+"WITH c AS (SELECT id,ts AS event_time,1 AS src FROM a UNION ALL SELECT id,ts AS event_time,2 AS src FROM b) SELECT window_start,window_end,src,COUNT(*) AS n FROM TABLE(CUMULATE(TABLE c,DESCRIPTOR(event_time),INTERVAL '2' SECOND,INTERVAL '10' SECOND)) GROUP BY window_start,window_end,src");
    await page.getByRole("button",{name:"◇ 执行计划",exact:true}).click();
    await expect(page.getByRole("region",{name:"物理执行计划"})).toContainText("multi_source_stream");
    expect((await(await request.get("/api/v1/jobs")).json()).items).toHaveLength(0);
    const submitted=page.waitForResponse(r=>r.request().method()==="POST"&&r.url().endsWith("/statements"));
    await page.getByRole("button",{name:"▶ 运行 SQL"}).click();
    const job=(await(await submitted).json()).job_ids[0];jobs.push(job);
    await expect.poll(async()=>Number((await(await request.get(`/api/v1/jobs/${job}`)).json()).metrics.input_rows)).toBeGreaterThan(24);
    await page.getByRole("button",{name:/作业管理/}).click();
    await page.getByRole("row").filter({has:page.getByText(job,{exact:true})}).click();
    await expect(page.getByRole("button",{name:/Window/})).toBeVisible();
    await expect(page.getByText("多 Source 一致切面",{exact:true})).toBeVisible();
    await page.getByRole("button",{name:"恢复点",exact:true}).click();
    await page.getByRole("button",{name:"保存并停止",exact:true}).click();
    await expect(page.getByText("已停止",{exact:true})).toBeVisible();
    const stopped=await(await request.get(`/api/v1/jobs/${job}`)).json();
    expect(stopped.metrics.watermark).not.toBeNull();
    const restored=page.waitForResponse(r=>r.request().method()==="POST"&&r.url().endsWith("/jobs/restore"));
    await page.getByRole("button",{name:"从此恢复 →",exact:true}).and(page.locator(":enabled")).click();
    const next=(await(await restored).json()).job_ids[0];jobs.push(next);
    await expect.poll(async()=>Number((await(await request.get(`/api/v1/jobs/${next}`)).json()).metrics.input_rows)).toBeGreaterThan(Number(stopped.metrics.input_rows));
    await page.getByRole("button",{name:"保存并停止",exact:true}).click();
    await expect(page.getByText("已停止",{exact:true})).toBeVisible();
    const done=await(await request.get(`/api/v1/jobs/${next}`)).json();
    expect(done.metrics.watermark).toBeGreaterThanOrEqual(stopped.metrics.watermark);
    expect(done.metrics.late_rows).toBe("0");
    expect(new Set(done.placements.map((p:{process_id:number})=>p.process_id)).size).toBe(3);
    await page.getByRole("button",{name:"结果",exact:true}).click();
    await expect(page.getByRole("columnheader",{name:/window_start/})).toContainText("TIMESTAMP(3)");
    expect(done.rows.length).toBeGreaterThan(0);
    await page.getByRole("button",{name:"执行图",exact:true}).click();
    await expect(page.getByRole("button",{name:/Window/})).toBeVisible();
    await page.getByRole("button",{name:/Window/}).scrollIntoViewIfNeeded();
    await page.screenshot({path:"../../test-results/console-relational-time.png",fullPage:true});
    await page.setViewportSize({width:390,height:844});
    const node=page.getByRole("button",{name:/Window/});
    await node.scrollIntoViewIfNeeded();
    await expect(node).toBeInViewport({ratio:0.9});
    expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth+1)).toBeTruthy();
    await page.screenshot({path:"../../test-results/console-relational-time-mobile.png",fullPage:true});
    expect(errors).toEqual([]);
  } finally {
    for(const job of jobs)await request.post(`/api/v1/jobs/${job}/actions`,{data:{action:"cancel"}});
  }
});
