#!/usr/bin/env python3
"""Owned five-Worker Console fixture; live reconnaissance precedes assertions."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from worker_stages_acceptance import fleet,ROOT,OUT
from change_task_acceptance import sha


def main():
    root=Path(tempfile.mkdtemp(prefix='worker-stages-browser-',dir=OUT)).resolve()
    with fleet(root/'fleet') as f:
        coor,url=f.coordinator(root/'coordinator')
        env={**os.environ,'LUME_TEST_URL':url,'LUME_WORKER_STAGES_BROWSER':'1','LUME_WORKER_STAGES_PIDS':json.dumps([p.pid for p in f.worker_processes]),'LUME_WORKER_STAGES_EVIDENCE':str(root)}
        recon="""import{chromium}from'playwright';import{writeFileSync}from'node:fs';const b=await chromium.launch();const p=await b.newPage({viewport:{width:1440,height:1000}});await p.goto(process.env.LUME_TEST_URL);await p.getByRole('textbox',{name:'SQL 编辑器'}).waitFor();writeFileSync(process.env.LUME_WORKER_STAGES_EVIDENCE+'/recon.txt',await p.locator('body').innerText());await p.screenshot({path:process.env.LUME_WORKER_STAGES_EVIDENCE+'/recon.png',fullPage:true});await b.close();"""
        subprocess.run(['node','--input-type=module','-e',recon],cwd=ROOT/'web/lume-console',env=env,check=True)
        marker=root/'ready.json';marker.write_text(json.dumps({'root':str(root),'url':url,'coordinator_pid':coor.pid,'worker_pids':[p.pid for p in f.worker_processes]}));print(marker,flush=True)
        while not (root/'proceed').exists():
            assert coor.poll() is None
            time.sleep(.05)
        log=OUT/'worker-stages-browser.log'
        with log.open('w') as out:subprocess.run(['npx','playwright','test','tests/worker-stages.spec.ts','--workers=1'],cwd=ROOT/'web/lume-console',env=env,stdout=out,stderr=out,check=True)
        workers=f.idle();report={'status':'passed','evidence_root':str(root),'binary_sha256':sha(ROOT/'target/debug/lume'),'coordinator_pid':coor.pid,'worker_pids':[p.pid for p in f.worker_processes],'idle':workers,'log':str(log),'log_sha256':sha(log)}
        (OUT/'worker-stages-browser-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print('worker stages Console passed',flush=True)


if __name__=='__main__':main()
