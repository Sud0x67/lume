#!/usr/bin/env python3
"""Native CLI and pre-admission guards for unsupported multi-input layouts."""
import json
import pathlib
import select
import signal
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1]
BIN=str(ROOT/'target/debug/lume')


def call(base,path,body=None):
    request=urllib.request.Request(base+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:
        with urllib.request.urlopen(request,timeout=10) as response:
            return response.status,json.load(response)
    except urllib.error.HTTPError as error:
        return error.code,json.load(error)


def main():
    processes=[];checks=[]
    with tempfile.TemporaryDirectory(prefix='lume-native-join-') as directory:
        root=pathlib.Path(directory)
        def start(*args,prefix='Lume Console '):
            process=subprocess.Popen([BIN,*args],cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
            processes.append(process)
            assert select.select([process.stdout],[],[],20)[0],args
            line=process.stdout.readline().strip()
            assert line.startswith(prefix),(args,line,process.poll())
            return process,line.removeprefix(prefix)
        try:
            cli=subprocess.run([BIN,'sql','--file',str(ROOT/'examples/join-batch.sql')],cwd=root,capture_output=True,text=True,timeout=20)
            assert cli.returncode==0,(cli.stdout,cli.stderr)
            assert all(value in cli.stdout for value in ('Alice','Carol','10.00','20.00','7.00')),cli.stdout
            checks.append('documented native CLI example executes from another working directory')
            workers=[start('worker','--rpc-address','127.0.0.1:0',prefix='Lume Worker ')[1] for _ in range(2)]
            sql="SET 'execution.runtime-mode'='batch'; SELECT COUNT(*) FROM (VALUES (1)) AS a(k) CROSS JOIN (VALUES (2)) AS b(k)"
            for layout,flags in [('durable',['--durable-jobs']),('pipeline',['--pipeline']),('partitioned-batch',['--batch-stages','--batch-partitions','2','--batch-hash-key','k'])]:
                args=['start',*flags,'--worker',workers[0],'--worker',workers[1],'--web-address','127.0.0.1:0','--data-dir',str(root/layout)]
                coordinator,endpoint=start(*args)
                _,session=call(endpoint,'/api/v1/sql/sessions',{})
                _,receipt=call(endpoint,'/api/v1/sql/sessions/'+session['id']+'/statements',{'sql':sql})
                assert not receipt.get('job_ids'),(layout,receipt)
                assert receipt.get('error',receipt).get('code')=='UnsupportedFeature',(layout,receipt)
                _,jobs=call(endpoint,'/api/v1/jobs');assert not jobs['items'],(layout,jobs)
                for worker in workers:
                    _,info=call(worker,'/rpc/v1/info')
                    assert info['active_tasks']==0 and int(info['reserved_bytes'])==0 and info['admitted_tasks']==0,info
                checks.append(f'{layout} rejects relational input before Job admission or Worker reservation')
            report={'status':'passed','checks':checks,'workers':[call(w,'/rpc/v1/info')[1] for w in workers]}
            (ROOT/'test-results/native-join-acceptance.json').write_text(json.dumps(report,indent=2)+'\n')
            print(f'{len(checks)} native Join checks passed',flush=True)
        finally:
            for process in reversed(processes):
                if process.poll() is None:
                    process.send_signal(signal.SIGINT);process.wait(timeout=10)


if __name__=='__main__':main()
