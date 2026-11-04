import {test,expect} from '@playwright/test';
import {writeFileSync,existsSync} from 'node:fs';

test('partitioned SQL exposes real Owners and restores P3 to P5 through the Console',async({page,request})=>{
  test.skip(process.env.LUME_KEYED_BROWSER!=='1','requires keyed_worker_browser.py');
  test.setTimeout(150000);
  const jobs:string[]=[], errors:string[]=[];
  const evidence=process.env.LUME_KEYED_EVIDENCE!;
  const pids:number[]=JSON.parse(process.env.LUME_KEYED_PIDS!);
  page.on('pageerror',e=>errors.push(e.message));
  const getJob=async(id:string)=>{const j=await(await request.get(`/api/v1/jobs/${id}`)).json();expect(j.state,JSON.stringify(j.error)).not.toBe('failed');return j;};
  try{
    await page.goto('/');
    const ddl=['a','b'].map(n=>`CREATE TABLE ${n}(id BIGINT,k AS id%4,v AS CAST(1 AS BIGINT)) WITH('connector'='datagen','rows-per-second'='4');`).join('');
    const sql=process.env.LUME_KEYED_SQL || "SET 'parallelism.default'='3';SET 'lume.state.backend'='disk';SET 'lume.state.cache.bytes'='65536';SET 'lume.memory.limit'='201326592';"+ddl+'WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) SELECT COALESCE(q.k,b.k) AS bucket,COUNT(*) AS n,SUM(q.n) AS total FROM q FULL JOIN b ON q.k=b.k GROUP BY COALESCE(q.k,b.k)';
    await page.getByRole('textbox',{name:'SQL 编辑器'}).fill(sql);
    await page.getByRole('button',{name:'◇ 执行计划',exact:true}).click();
    await expect(page.getByRole('region',{name:'物理执行计划'})).toContainText('keyed_stages');
    const response=page.waitForResponse(r=>r.request().method()==='POST'&&r.url().endsWith('/statements'));
    await page.getByRole('button',{name:'▶ 运行 SQL',exact:true}).click();
    const job=(await(await response).json()).job_ids[0];jobs.push(job);
    await expect.poll(async()=>Number((await getJob(job)).metrics.input_rows),{timeout:45000}).toBeGreaterThan(8);
    await page.getByRole('button',{name:/作业管理/}).click();
    await page.getByRole('row').filter({has:page.getByText(job,{exact:true})}).click();
    await expect(page.getByText('分区状态与多 Stage 一致恢复',{exact:true})).toBeVisible();
    const graph=page.getByLabel('并行执行图');
    await expect(graph.getByRole('button',{name:/Stage \d+ · Owner \d+/})).toHaveCount(9);
    await expect(graph.getByRole('button',{name:/Stage \d+ · Route \d+/})).toHaveCount(4);
    await expect(graph.getByRole('button',{name:/Stage \d+ · Merge/})).toHaveCount(3);
    await expect(graph.getByRole('button',{name:/Hash RowOp Exchange/})).toHaveCount(21);
    const live=await getJob(job);
    expect(live.placements).toHaveLength(14);
    expect([...new Set(live.placements.map((p:{process_id:number})=>p.process_id))].sort()).toEqual([...pids].sort());
    for(const pid of pids)expect(await graph.getByText(`Worker PID ${pid}`,{exact:true}).count()).toBeGreaterThan(0);
    await expect(graph).not.toContainText('规划节点 · 未部署');
    await page.getByRole('button',{name:'恢复点',exact:true}).click();
    await expect(page.getByText('当前保留全部恢复决定；周期点回收和手动释放尚未开放。',{exact:true})).toBeVisible();
    await page.getByRole('button',{name:'保存并停止',exact:true}).click();
    await expect(page.getByText('已停止',{exact:true})).toBeVisible({timeout:45000});
    const stopped=await getJob(job), location=stopped.checkpoints[stopped.checkpoints.length-1].location;
    if(process.env.LUME_KEYED_KAFKA){
      const point=stopped.checkpoints[stopped.checkpoints.length-1];expect(point.source_partitions).toHaveLength(4);
      const row=page.getByRole('row').filter({hasText:`#${point.id} ·`});
      await row.getByText('4 个分区',{exact:true}).click();
      await expect(row.getByText(/下次 offset/)).toHaveCount(4);
      await row.scrollIntoViewIfNeeded();await page.screenshot({path:evidence+'/offsets.png',fullPage:true});
    }
    if(process.env.LUME_KEYED_REBOOT){
      const marker=process.env.LUME_KEYED_REBOOT;
      const cluster=await(await request.get('/api/v1/cluster')).json();
      expect(cluster.capabilities.durable_jobs).toBeTruthy();expect(cluster.capabilities.durable_sql).toBeTruthy();
      writeFileSync(marker,JSON.stringify({job,instance_id:cluster.instance_id}));
      await expect.poll(()=>existsSync(marker+'.done'),{timeout:45000}).toBeTruthy();
      const newer=await(await request.get('/api/v1/cluster')).json();expect(newer.instance_id).not.toBe(cluster.instance_id);
      const history=await getJob(job);expect(history.state).toBe('stopped');expect(history.rows).toEqual(stopped.rows);
      await page.reload();
    }
    await page.getByRole('button',{name:/作业管理/}).click();
    await page.getByRole('button',{name:'从恢复点恢复',exact:true}).click();
    await page.getByRole('textbox',{name:'恢复点路径',exact:true}).fill(location);
    await page.getByRole('spinbutton',{name:'恢复并行度（可选）',exact:true}).fill('5');
    const resuming=page.waitForResponse(r=>r.request().method()==='POST'&&r.url().endsWith('/jobs/restore'));
    await page.getByRole('button',{name:'恢复作业',exact:true}).click();
    const next=(await(await resuming).json()).job_id;jobs.push(next);
    await expect.poll(async()=>Number((await getJob(next)).metrics.input_rows),{timeout:60000}).toBeGreaterThan(Number(stopped.metrics.input_rows));
    await expect(graph.getByRole('button',{name:/Stage \d+ · Owner \d+/})).toHaveCount(15);
    await page.getByRole('button',{name:'恢复点',exact:true}).click();
    await page.getByRole('button',{name:'保存并停止',exact:true}).click();
    await expect(page.getByText('已停止',{exact:true})).toBeVisible({timeout:45000});
    const done=await getJob(next);expect(done.placements).toHaveLength(20);expect(done.key_groups).toBe(8);
    await page.getByRole('button',{name:'执行图',exact:true}).click();
    await page.screenshot({path:evidence+'/desktop.png',fullPage:true});
    await page.setViewportSize({width:390,height:844});
    const owner=graph.getByRole('button',{name:/Stage 2 · Owner 4/});await owner.scrollIntoViewIfNeeded();
    await expect(owner).toBeInViewport({ratio:.9});
    expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth+1)).toBeTruthy();
    await page.screenshot({path:evidence+'/mobile.png',fullPage:true});
    expect(errors).toEqual([]);
    writeFileSync(evidence+'/browser-result.json',JSON.stringify({status:'passed',live,stopped,done,page_errors:errors},null,2));
  }finally{for(const job of jobs)await request.post(`/api/v1/jobs/${job}/actions`,{data:{action:'cancel'}});}
});
