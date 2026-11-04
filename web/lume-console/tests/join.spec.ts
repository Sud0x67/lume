import {test,expect} from "@playwright/test";
test("bounded Join shows both inputs, execution metrics and Final replay",async({page,request})=>{
  const errors:string[]=[];page.on("pageerror",error=>errors.push(error.message));
  await page.goto("/");
  await page.getByRole("textbox",{name:"SQL 编辑器"}).fill("SET 'execution.runtime-mode'='batch'; SELECT COALESCE(a.k,b.k) AS k,a.v AS left_value,b.v AS right_value FROM (VALUES (1,'a'),(2,'b')) AS a(k,v) FULL JOIN (VALUES (1,'x'),(3,'y')) AS b(k,v) ON a.k=b.k ORDER BY k");
  const run=page.getByRole("button",{name:"▶ 运行 SQL"});await expect(run).toBeEnabled();
  const submitted=page.waitForResponse(r=>r.request().method()==="POST"&&r.url().endsWith("/statements"));
  await run.click();const jobId=(await(await submitted).json()).job_ids[0];
  await expect(page.getByText("已完成",{exact:true})).toBeVisible();
  await expect(page.getByRole("cell",{name:"x",exact:true})).toBeVisible();
  await expect(page.getByRole("cell",{name:"y",exact:true})).toBeVisible();
  const job=await(await request.get(`/api/v1/jobs/${jobId}`)).json();
  const join=job.graph.nodes.find((n:{label:string})=>n.label==="Join");expect(join.inputs).toHaveLength(2);
  if(process.env.LUME_JOIN_WORKER_PID){
    const pid=Number(process.env.LUME_JOIN_WORKER_PID);
    expect(job.placement.process_id).toBe(pid);
    expect(job.graph.nodes.every((n:{worker_pid:number})=>n.worker_pid===pid)).toBeTruthy();
  }
  await page.getByRole("button",{name:/作业管理/}).click();
  await page.getByRole("row").filter({has:page.getByText(jobId,{exact:true})}).click();
  const graph=page.getByLabel("并行执行图");await expect(graph).toBeVisible();
  await expect(graph.locator(`path[data-to="${join.id}"]`)).toHaveCount(2);
  const details=page.getByRole("region",{name:"Join 执行详情"});
  await expect(details).toContainText("FULL · hash · completed");
  await expect(details).toContainText("左输入 2 行 · 右输入 2 行 · 输出 3 行");
  await page.screenshot({path:process.env.LUME_JOIN_WORKER_PID?"../../test-results/console-worker-join.png":"../../test-results/console-join.png",fullPage:true});
  await page.setViewportSize({width:390,height:844});await expect(details).toBeVisible();
  expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth+1)).toBeTruthy();
  await page.setViewportSize({width:1440,height:1000});
  await page.getByRole("button",{name:"恢复点",exact:true}).click();
  await expect(page.getByText("4 条记录",{exact:true})).toBeVisible();
  await page.getByRole("button",{name:"从此恢复 →",exact:true}).click();
  await expect(page.getByText("已完成",{exact:true})).toBeVisible();
  await page.getByRole("button",{name:"结果",exact:true}).click();
  await expect(page.getByRole("cell",{name:"y",exact:true})).toBeVisible();
  expect(errors).toEqual([]);
});
