#!/usr/bin/env python3
"""Real Kafka offset UI, same-address reboot and P3/P5 Console restore."""
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
import time
from keyed_worker_acceptance import Fleet,ROOT,OUT,sha
from durable_keyed_acceptance import coordinator
from keyed_kafka_acceptance import Broker,text,verify_job

def main():
    root=Path(tempfile.mkdtemp(prefix='keyed-kafka-browser-',dir=OUT));print('browser_root',root,flush=True)
    fixture=root/'kafka-fixture';shutil.copyfile(ROOT/'target/debug/examples/kafka_fixture',fixture);fixture.chmod(0o700)
    broker=Broker(root);f=None
    try:
        broker.start()
        for topic,start in [('browser_a',1),('browser_b',21)]:broker.topic(topic,2);broker.produce(topic,2,start,8)
        f=Fleet(root);coor,api=coordinator(f,root/'data')
        env={**os.environ,'LUME_TEST_URL':api.url,'LUME_KEYED_BROWSER':'1','LUME_KEYED_EVIDENCE':str(root),
             'LUME_KEYED_PIDS':json.dumps([p.pid for p in f.workers]),'LUME_KEYED_REBOOT':str(root/'reboot.json'),
             'LUME_KEYED_KAFKA':'1','LUME_KEYED_SQL':text(broker,'browser_a','browser_b')}
        recon="""import{chromium}from'playwright';import{writeFileSync}from'node:fs';const b=await chromium.launch();try{const p=await b.newPage({viewport:{width:1440,height:1000}});await p.goto(process.env.LUME_TEST_URL);await p.getByRole('textbox',{name:'SQL 编辑器'}).waitFor();writeFileSync(process.env.LUME_KEYED_EVIDENCE+'/recon.txt',await p.locator('body').innerText());await p.screenshot({path:process.env.LUME_KEYED_EVIDENCE+'/recon.png',fullPage:true});}finally{await b.close();}"""
        subprocess.run(['node','--input-type=module','-e',recon],cwd=ROOT/'web/lume-console',env=env,check=True)
        print('recon_ready',root,flush=True)
        while not (root/'proceed').exists():assert coor.poll() is None;time.sleep(.1)
        with (root/'playwright.log').open('w') as log:
            p=subprocess.Popen(['npx','playwright','test','tests/keyed-worker.spec.ts','--workers=1'],cwd=ROOT/'web/lume-console',env=env,stdout=log,stderr=log)
            rebooted=False
            while p.poll() is None:
                marker=root/'reboot.json'
                if marker.exists() and not rebooted:
                    for topic,start in [('browser_a',9),('browser_b',29)]:broker.produce(topic,2,start,2)
                    url=api.url;f.signal(coor,signal.SIGKILL);coor.wait(timeout=10)
                    coor,api=coordinator(f,root/'data',address=url.split('://',1)[1]);Path(str(marker)+'.done').write_text(json.dumps({'instance':api('/cluster')['instance_id']}));rebooted=True
                time.sleep(.1)
            assert p.returncode==0,(root,(root/'playwright.log').read_text());assert rebooted
        result=json.loads((root/'browser-result.json').read_text());verify_job(result['done'],broker.records)
        report={'status':'passed','root':str(root),'binary_sha256':f.digest,'producer_sha256':sha(fixture),'idle':f.idle(),'test_sha256':sha(ROOT/'web/lume-console/tests/keyed-worker.spec.ts')}
        (root/'summary.json').write_text(json.dumps(report,indent=2));print('passed Kafka Console',flush=True)
    finally:
        if f:f.close()
        broker.close()

if __name__=='__main__':main()
