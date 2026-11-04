import {test,expect} from "@playwright/test";
test("an actual prior-instance request is retained but never replayed after restart",async({page,request})=>{
  const instance=process.env.LUME_CONTROL_OLD_INSTANCE;
  const location=process.env.LUME_CONTROL_OLD_PATH;
  test.skip(!instance||!location,"requires the real restart in control_acceptance.py");
  await page.addInitScript(({instance,location})=>{
    sessionStorage.setItem("lume.control-requests.v1",JSON.stringify([{key:"restore-once",instance_id:instance,path:"/jobs/restore",body:{location}}]));
  },{instance,location});
  let posts=0;page.on("request",request=>{if(request.method()==="POST"&&request.url().endsWith("/jobs/restore"))posts++;});
  await page.goto("/");
  await expect(page.getByRole("region",{name:"作业控制操作"})).toContainText("服务实例已改变");
  await expect(page.getByRole("button",{name:"重试原请求",exact:true})).toBeDisabled();
  await expect(page.getByRole("button",{name:"仅移除本地记录",exact:true})).toBeVisible();
  expect((await(await request.get("/api/v1/jobs")).json()).items).toHaveLength(0);
  await page.screenshot({path:"../../test-results/console-control-instance.png",fullPage:true});
  expect(posts).toBe(0);
  await page.getByRole("button",{name:"仅移除本地记录",exact:true}).click();
  await expect(page.getByRole("region",{name:"作业控制操作"})).toHaveCount(0);
});
