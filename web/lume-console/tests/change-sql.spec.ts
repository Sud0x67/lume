import {test,expect} from "@playwright/test";
import {readFileSync,writeFileSync,existsSync} from "node:fs";

test("outer SQL shows its recovery scope and completes Savepoint, Stop and restore",async({page,request})=>{
  test.skip(process.env.LUME_CHANGE_SQL_BROWSER!=="1","requires change_sql_browser.py");
  test.setTimeout(60000);
  const network=!!process.env.LUME_CHANGE_SQL_NETWORK_PIDS;
  const scope=network?"多 Source 关系变更恢复":"关系变更状态恢复";
  const jobs:string[]=[],errors:string[]=[];
  page.on("pageerror",error=>errors.push(error.message));
  try {
    await page.goto("/");
    const source=(name:string)=>`CREATE TABLE ${name}(id BIGINT,k AS id%4) WITH('connector'='datagen','rows-per-second'='20');`;
    await page.getByRole("textbox",{name:"SQL 编辑器"}).fill("SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='8388608';"+source("a")+source("b")+"SELECT COALESCE(a.k,b.k) AS bucket,COUNT(*) AS n FROM a FULL JOIN b ON a.k=b.k GROUP BY COALESCE(a.k,b.k)");
    await page.getByRole("button",{name:"◇ 执行计划",exact:true}).click();
    await expect(page.getByRole("region",{name:"物理执行计划"})).toContainText(network?"multi_source_stream":"single_task");
    const submitted=page.waitForResponse(r=>r.request().method()==="POST"&&r.url().endsWith("/statements"));
    await page.getByRole("button",{name:"▶ 运行 SQL"}).click();
    const job=(await(await submitted).json()).job_ids[0];expect(job).toBeTruthy();jobs.push(job);
    await expect.poll(async()=>Number((await(await request.get(`/api/v1/jobs/${job}`)).json()).metrics.input_rows)).toBeGreaterThan(16);
    await page.getByRole("button",{name:/作业管理/}).click();
    await page.getByRole("row").filter({has:page.getByText(job,{exact:true})}).click();
    await expect(page.getByText(scope,{exact:true})).toBeVisible();
    const graph=page.getByLabel("并行执行图"),join=graph.getByRole("button",{name:/Join/});
    await expect(join).toBeVisible();
    await page.getByRole("button",{name:"恢复点",exact:true}).click();
    await expect(page.getByText("当前保留全部恢复决定；周期点回收和手动释放尚未开放。",{exact:true})).toBeVisible();
    const saveResponse=page.waitForResponse(r=>r.request().method()==="POST"&&r.url().endsWith("/actions"));
    await page.getByRole("button",{name:"创建 Savepoint",exact:true}).click();
    const save=(await(await saveResponse).json()).id;
    await expect.poll(async()=>(await(await request.get(`/api/v1/operations/${save}`)).json()).state).toBe("succeeded");
    await page.getByRole("button",{name:"保存并停止",exact:true}).click();
    await expect(page.getByText("已停止",{exact:true})).toBeVisible();
    await expect(page.getByRole("button",{name:"释放保存点",exact:true})).toHaveCount(0);
    const stopped=await(await request.get(`/api/v1/jobs/${job}`)).json();
    if(process.env.LUME_CHANGE_SQL_REBOOT){
      const marker=process.env.LUME_CHANGE_SQL_REBOOT;
      const old=(await(await request.get('/api/v1/cluster')).json()).instance_id;
      writeFileSync(marker,JSON.stringify({job,save,origin:old}));
      await expect.poll(()=>existsSync(marker+'.done'),{timeout:20000}).toBeTruthy();
      const cluster=await(await request.get('/api/v1/cluster')).json();expect(cluster.instance_id).not.toBe(old);
      expect((await(await request.get(`/api/v1/operations/${save}`)).json()).state).toBe('succeeded');
      expect((await(await request.get(`/api/v1/jobs/${job}`)).json()).state).toBe('stopped');
      await page.reload();
      await page.getByRole("button",{name:/作业管理/}).click();
      await page.getByRole("row").filter({has:page.getByText(job,{exact:true})}).click();
      await expect(page.getByText(scope,{exact:true})).toBeVisible();
      await page.getByRole("button",{name:"恢复点",exact:true}).click();
    }
    const restored=page.waitForResponse(r=>r.request().method()==="POST"&&r.url().endsWith("/jobs/restore"));
    await page.getByRole("button",{name:"从此恢复 →",exact:true}).and(page.locator(":enabled")).click();
    const next=(await(await restored).json()).job_ids[0];jobs.push(next);
    await expect.poll(async()=>Number((await(await request.get(`/api/v1/jobs/${next}`)).json()).metrics.input_rows)).toBeGreaterThan(Number(stopped.metrics.input_rows)+8);
    await page.getByRole("button",{name:"保存并停止",exact:true}).click();
    await expect(page.getByText("已停止",{exact:true})).toBeVisible();
    const done=await(await request.get(`/api/v1/jobs/${next}`)).json();
    if(process.env.LUME_CHANGE_SQL_WORKER_PID){
      expect(done.placements).toHaveLength(1);
      expect(done.placements[0].process_id).toBe(Number(process.env.LUME_CHANGE_SQL_WORKER_PID));
    }
    if(network){
      const pids=JSON.parse(process.env.LUME_CHANGE_SQL_NETWORK_PIDS!);
      expect(done.placements).toHaveLength(3);
      expect(done.placements.map((p:{task_id:number})=>p.task_id).sort()).toEqual([0,1,2]);
      expect(done.placements.map((p:{process_id:number})=>p.process_id).sort()).toEqual(pids.sort());
    }
    const cut=JSON.parse(JSON.parse(readFileSync(done.checkpoints[done.checkpoints.length-1].location,"utf8")).payload);
    expect(cut.version).toBe(2);expect(cut.profile).toBe("sql_change_task");
    const [left,right]=cut.sources.inputs.map((s:{state:{offset:number}})=>s.state.offset);
    const counts=(n:number,k:number)=>Array.from({length:n},(_,i)=>i+1).filter(i=>i%4===k).length;
    const expected:string[]=[];
    for(let k=0;k<4;k++){const a=counts(left,k),b=counts(right,k),n=a&&b?a*b:a+b;if(n)expected.push(`${k},${n}`);}
    expect(done.rows.map((r:string[])=>r.join(",")).sort()).toEqual(expected.sort());
    await page.getByRole("button",{name:"结果",exact:true}).click();
    await expect(page.getByRole("columnheader",{name:/bucket/})).toContainText("BIGINT");
    await page.getByRole("button",{name:"执行图",exact:true}).click();
    if(process.env.LUME_CHANGE_SQL_WORKER_PID){
      await expect(page.getByText(`PID ${process.env.LUME_CHANGE_SQL_WORKER_PID}`,{exact:true})).toBeVisible();
    }
    if(network){
      for(const pid of JSON.parse(process.env.LUME_CHANGE_SQL_NETWORK_PIDS!)){
        await expect(page.getByText(`PID ${pid}`,{exact:true})).toBeVisible();
      }
    }
    await join.scrollIntoViewIfNeeded();
    const screenshot=process.env.LUME_CHANGE_SQL_SCREENSHOT||"console-change-sql";
    await page.screenshot({path:`../../test-results/${screenshot}.png`,fullPage:true});
    await page.setViewportSize({width:390,height:844});await join.scrollIntoViewIfNeeded();
    await expect(join).toBeInViewport({ratio:0.9});
    expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth+1)).toBeTruthy();
    await page.screenshot({path:`../../test-results/${screenshot}-mobile.png`,fullPage:true});
    expect(errors).toEqual([]);
  } finally {
    for(const job of jobs)await request.post(`/api/v1/jobs/${job}/actions`,{data:{action:"cancel"}});
  }
});
