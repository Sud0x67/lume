#!/usr/bin/env python3
"""Real Console over durable native30, including same-origin Coordinator reboot."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
from durable_stages_acceptance import fleet,wait,ROOT,OUT
from change_task_acceptance import sha


def main():
    root=Path(tempfile.mkdtemp(prefix='admission-fencing-browser-',dir=OUT)).resolve()
    with fleet(root/'fleet') as f:
        p,url=f.coordinator(root/'coordinator',profile=30);marker=root/'reboot.json'
        env={**os.environ,'LUME_TEST_URL':url,'LUME_WORKER_STAGES_BROWSER':'1','LUME_WORKER_STAGES_PIDS':json.dumps([p.pid for p in f.worker_processes]),'LUME_WORKER_STAGES_EVIDENCE':str(root),'LUME_WORKER_STAGES_REBOOT':str(marker)}
        recon="""import{chromium}from'playwright';import{writeFileSync}from'node:fs';const b=await chromium.launch();const p=await b.newPage();await p.goto(process.env.LUME_TEST_URL);await p.getByRole('textbox',{name:'SQL 编辑器'}).waitFor();writeFileSync(process.env.LUME_WORKER_STAGES_EVIDENCE+'/recon.txt',await p.locator('body').innerText());await p.screenshot({path:process.env.LUME_WORKER_STAGES_EVIDENCE+'/recon.png',fullPage:true});await b.close();"""
        subprocess.run(['node','--input-type=module','-e',recon],cwd=ROOT/'web/lume-console',env=env,check=True)
        log=OUT/'admission-fencing-browser.log'
        with log.open('w') as out:
            test=subprocess.Popen(['npx','playwright','test','tests/worker-stages.spec.ts','--workers=1'],cwd=ROOT/'web/lume-console',env=env,stdout=out,stderr=out)
            try:
                def ready():
                    assert test.poll() is None,log.read_text()
                    return marker.exists()
                wait(ready,90);gate=json.loads(marker.read_text());p,killed=f.reboot(p,url);Path(str(marker)+'.done').write_text(json.dumps({'pid':p.pid,'url':url}))
                assert test.wait(timeout=90)==0,log.read_text()
            finally:
                if test.poll() is None:test.terminate();test.wait(timeout=15)
        idle=f.idle();report={'status':'passed','binary_sha256':f.main_sha,'evidence_root':str(root),'gate':gate,'coordinator_kill':killed,'new_coordinator_pid':p.pid,'worker_pids':[p.pid for p in f.worker_processes],'idle':idle,'log':str(log),'log_sha256':sha(log)}
        (OUT/'admission-fencing-browser-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print('native30 durable five Worker Console passed',flush=True)


if __name__=='__main__':main()
