import {test,expect} from "@playwright/test";
test("a real automatic recovery shows same Job, fresh placements and previous attempt",async({page})=>{
  const id=process.env.LUME_RESTART_JOB;
  test.skip(!id,"requires restart_acceptance.py and real Worker SIGKILL");
  await page.goto("/");await page.getByRole("button",{name:/作业管理/}).click();
  await page.getByRole("row").filter({has:page.getByText(id!,{exact:true})}).click();
  await expect(page.getByText(/自动重启 #1/)).toBeVisible();
  await expect(page.getByText(/原 source · PID/)).toBeVisible();
  await expect(page.getByText(/原 compute · PID/)).toBeVisible();
  await expect(page.getByText("Arrow Exchange",{exact:true})).toBeVisible();
  await page.screenshot({path:"../../test-results/console-automatic-restart.png",fullPage:true});
});
