import {test,expect} from "@playwright/test";
test("independent Workers show actual process identities and reservations",async({page})=>{
  const configured=process.env.LUME_CLUSTER_PIDS;
  test.skip(!configured,"requires the real Worker pool in cluster_acceptance.py");
  const pids=JSON.parse(configured!) as number[];
  await page.goto("/");
  await expect(page.locator(".environment")).toHaveText("WORKER POOL");
  await page.getByRole("button",{name:/计算节点/}).click();
  for(const pid of pids)await expect(page.getByRole("heading",{name:`Worker · PID ${pid}`,exact:true})).toBeVisible();
  await expect(page.getByText(/^预留 \/ 容量/)).toHaveCount(2);
  await expect(page.getByText("1 / 1",{exact:true})).toHaveCount(1);
  await page.screenshot({path:"../../test-results/console-worker-pool.png",fullPage:true});
  await page.setViewportSize({width:390,height:844});
  await expect(page.getByRole("heading",{name:`Worker · PID ${pids[0]}`,exact:true})).toBeVisible();
  expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth)).toBe(true);
});
