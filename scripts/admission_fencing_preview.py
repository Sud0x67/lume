#!/usr/bin/env python3
"""Start a separately owned, hash-bound native30 five-Worker preview; never touch older previews."""
import json
from pathlib import Path
import select
import signal
import socket
import subprocess
import time
from worker_stages_acceptance import ROOT,OUT,Api,wait,verify
from change_task_acceptance import sha


def main():
    manifest=OUT/'admission-fencing-preview-fleet.json'
    assert not manifest.exists(),'preview already recorded; inspect its exact handles before replacement'
    for port in range(8191,8197):
        with socket.socket() as s:s.bind(('127.0.0.1',port))
    binary=sha(ROOT/'target/debug/lume');root=OUT/'admission-fencing-preview';root.mkdir(exist_ok=False)
    owned=[];success=False
    try:
        for i,port in enumerate([8192,8193,8194,8195,8196,8191]):
            args=['worker','--rpc-address',f'127.0.0.1:{port}','--slots','1'] if i<5 else ['start','--change-stages','--durable-jobs','--restart-attempts','3','--restart-delay-ms','100','--web-address','127.0.0.1:8191','--data-dir',str(root/'coordinator'),*[x for p in range(8192,8197) for x in ['--worker',f'http://127.0.0.1:{p}']]]
            argv=[str(ROOT/'target/debug/lume'),*args];err=(root/f'process-{i}.log').open('w')
            p=subprocess.Popen(argv,cwd=ROOT,stdout=subprocess.PIPE,stderr=err,text=True,start_new_session=True);owned.append(p)
            assert select.select([p.stdout],[],[],20)[0],argv
            line=p.stdout.readline().strip();assert line.endswith(f'http://127.0.0.1:{port}'),line
            proc=Path('/proc')/str(p.pid)
            assert sha(proc/'exe')==binary
            item={'pid':p.pid,'argv':argv,'start_ticks':(proc/'stat').read_text().split()[21],'executable_sha256':binary,'url':f'http://127.0.0.1:{port}'}
            (root/f'process-{i}.json').write_text(json.dumps(item,indent=2)+'\n')
            err.close()
        api=Api('http://127.0.0.1:8191')
        job=api.submit((ROOT/'examples/stream-change-stages.sql').read_text())
        done=wait(lambda:api.job(job,'succeeded'),120);verify(done)
        assert int(done['metrics']['input_rows'])==96 and sorted(done['rows'])==[[str(k),'12','144'] for k in range(4)]
        record={'status':'ready','binary_sha256':binary,'url':'http://127.0.0.1:8191','scope':'native Worker30 fenced change_stages; job7/SQL6; SQL subset only; shared local state, no HA consensus','example_job_id':job,'example_result':done,'processes':[json.loads((root/f'process-{i}.json').read_text()) for i in range(6)]}
        manifest.write_text(json.dumps(record,indent=2)+'\n');success=True
        print(json.dumps({'status':'ready','url':record['url'],'job':job}),flush=True)
    finally:
        if not success:
            for p in reversed(owned):
                if p.poll() is None:p.send_signal(signal.SIGINT)
            for p in owned:p.wait(timeout=15)


if __name__=='__main__':main()
