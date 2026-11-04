#!/usr/bin/env python3
"""Real historical Worker rejection and native Coordinator configuration guards."""
import json
from pathlib import Path
import select
import signal
import subprocess
import tempfile
from worker_stages_acceptance import fleet,request,ROOT,OUT
from change_task_acceptance import sha


def main():
    root=Path(tempfile.mkdtemp(prefix='worker-stages-guards-',dir=OUT)).resolve();binary=ROOT/'target/debug/lume';old=OUT/'lume-pre-worker-stages';checks=[]
    with fleet(root/'fleet',workers=1) as f:
        cap=request(f.urls[0]+'/rpc/v29/info');assert cap['version']==29 and cap['owner_heartbeat'] and cap['raw_data_protocol']==21 and cap['change_data_protocol']==28
        for flag in [['--restart-attempts','1'],['--pipeline'],['--local']]:
            argv=[str(binary),'start','--change-stages','--worker',f.urls[0],*flag]
            p=subprocess.run(argv,cwd=ROOT,capture_output=True,text=True,timeout=15)
            assert p.returncode!=0 and p.stderr,p
            checks.append({'case':'incompatible-option','argv':argv,'returncode':p.returncode,'stderr':p.stderr})
        argv=[str(binary),'start','--change-stages','--worker',f.urls[0],'--worker',f.urls[0]]
        p=subprocess.run(argv,cwd=ROOT,capture_output=True,text=True,timeout=15);assert p.returncode!=0
        checks.append({'case':'duplicate-worker-origin','argv':argv,'returncode':p.returncode,'stderr':p.stderr});f.idle()
    log=(root/'historical-worker.log').open('w');argv=[str(old),'worker','--rpc-address','127.0.0.1:0','--slots','1'];p=subprocess.Popen(argv,cwd=ROOT,stdout=subprocess.PIPE,stderr=log,text=True)
    try:
        assert select.select([p.stdout],[],[],20)[0]
        line=p.stdout.readline().strip();assert line.startswith('Lume Worker http://'),line;url=line.split('Lume Worker ')[1]
        assert sha(Path('/proc')/str(p.pid)/'exe')==sha(old)
        new=[str(binary),'start','--change-stages','--worker',url]
        rejected=subprocess.run(new,cwd=ROOT,capture_output=True,text=True,timeout=15)
        assert rejected.returncode!=0 and request(url+'/rpc/v1/info')['active_tasks']==0
        checks.append({'case':'real-historical-worker-not-admitted','old_binary_sha256':sha(old),'pid':p.pid,'argv':new,'returncode':rejected.returncode,'stderr':rejected.stderr})
    finally:
        if p.poll() is None:p.send_signal(signal.SIGINT)
        p.wait(timeout=15);log.close()
    (OUT/'worker-stages-guards.json').write_text(json.dumps({'status':'passed','binary_sha256':sha(binary),'evidence_root':str(root),'checks':checks},indent=2)+'\n')
    print('Worker29 guards passed:',len(checks),flush=True)


if __name__=='__main__':main()
