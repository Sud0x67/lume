#!/usr/bin/env python3
"""Owned real Worker processes and the production staged SQL runtime."""
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import tempfile
import urllib.request
from change_task_acceptance import ROOT, OUT, sha


def call(url,body=None):
    req=urllib.request.Request(url,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    with urllib.request.urlopen(req,timeout=10) as r:return json.load(r)


def main():
    root=Path(tempfile.mkdtemp(prefix='worker-stages-smoke-',dir=OUT)).resolve()
    workers=[];logs=[];urls=[]
    main_sha=sha(ROOT/'target/debug/lume');driver=ROOT/'target/debug/examples/staged_job'
    try:
        for i in range(5):
            log=(root/f'worker-{i}.log').open('w');logs.append(log)
            argv=[str(ROOT/'target/debug/lume'),'worker','--rpc-address','127.0.0.1:0','--slots','1']
            p=subprocess.Popen(argv,cwd=ROOT,stdout=subprocess.PIPE,stderr=log,text=True);workers.append(p)
            assert select.select([p.stdout],[],[],20)[0],('worker startup',i)
            line=p.stdout.readline().strip();assert line.startswith('Lume Worker http://'),line
            urls.append(line.split('Lume Worker ')[1]);print('worker',i,p.pid,urls[-1],flush=True)
        for name,rows in [('a','{"k":1,"v":10}\n{"k":1,"v":20}\n'),('b','{"k":1,"v":3}\n{"k":3,"v":4}\n{"k":2,"v":6}\n{"k":1,"v":9}\n')]: (root/f'{name}.json').write_text(rows)
        sql=''.join(f"CREATE TABLE {n}(k BIGINT,v BIGINT) WITH('connector'='filesystem','path'='{root/n}.json','format'='json');" for n in ['a','b'])+'WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) SELECT COALESCE(q.k,b.k) AS k,COUNT(*) AS n,SUM(q.n) AS total FROM q FULL JOIN b ON q.k=b.k GROUP BY COALESCE(q.k,b.k)'
        request=root/'request.json';request.write_text(json.dumps({'workers':urls,'sql':sql,'restore':None,'phase':''}))
        with (root/'run.log').open('w') as log:
            result=subprocess.run([str(driver),str(root),str(request)],cwd=ROOT,stdout=log,stderr=log)
        assert result.returncode==0,(root,(root/'run.log').read_text())
        result=json.loads((root/'result.json').read_text());assert result['status']=='passed' and result['input_rows']==6
        assert len(result['placements'])==5 and len({p['pid'] for p in result['placements']})==5
        assert [p['role'] for p in result['placements']]==['source','source','compute','compute','compute']
        expected=[[{'Int':1},{'Int':2},{'Int':60}],[{'Int':2},{'Int':1},'Null'],[{'Int':3},{'Int':1},'Null']]
        assert sorted(result['rows'],key=str)==sorted(expected,key=str),result
        for url in urls:
            info=call(url+'/rpc/v1/info');assert info['active_tasks']==0 and info['reserved_bytes']==0,info
        report={'status':'passed','root':str(root),'main_sha256':main_sha,'driver_sha256':sha(driver),'workers':[{'pid':p.pid,'url':u} for p,u in zip(workers,urls)],'result':result}
        (OUT/'worker-stages-smoke.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps({'status':'passed','root':str(root),'input_rows':result['input_rows'],'output_rows':result['output_rows']}),flush=True)
    finally:
        for p in workers:
            if p.poll() is None:p.send_signal(signal.SIGINT)
        for p in workers:
            try:p.wait(timeout=15)
            except subprocess.TimeoutExpired:
                assert p.poll() is None
                assert sha(Path('/proc')/str(p.pid)/'exe')==main_sha
                p.kill();p.wait(timeout=10)
        for log in logs:log.close()


if __name__=='__main__':main()
