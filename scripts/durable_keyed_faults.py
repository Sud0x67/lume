#!/usr/bin/env python3
"""Kill at real fsynced Worker32 SQL/control/decision boundaries, without edits."""
import concurrent.futures
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import tempfile
import time
import sys
import urllib.error
from keyed_worker_acceptance import Fleet, Api, ROOT, OUT, ObservationExpired, wait, sql, verify, sha, decision
from durable_keyed_acceptance import journal,ObservedApi
from durable_stages_acceptance import HOOK, call


class GatedFleet(Fleet):
    def start_env(self,args,environment):
        log=(self.root/f'process-{len(self.processes)}.log').open('w');self.logs.append(log)
        argv=[str(self.binary),*args]
        p=subprocess.Popen(argv,cwd=ROOT,env={**os.environ,**environment},stdout=subprocess.PIPE,stderr=log,text=True)
        self.processes.append(p)
        if not select.select([p.stdout],[],[],25)[0]:raise ObservationExpired('gated Coordinator startup')
        line=p.stdout.readline().strip();assert line.startswith('Lume Console '),line
        url=line.split('Lume Console ',1)[1]
        self.records.append({'pid':p.pid,'url':url,'argv':argv,'sha256':self.digest,'environment':environment,
                             'start_ticks':Path(f'/proc/{p.pid}/stat').read_text().rsplit(')',1)[1].split()[19]})
        self.save();return p,ObservedApi(url,p)

    def coordinator(self,data,hook=None,mode=None,address='127.0.0.1:0'):
        args=['start','--keyed-stages','--key-groups','8','--durable-jobs','--restart-attempts','3',
              '--restart-delay-ms','100','--web-address',address,'--data-dir',str(data)]
        for url in self.urls:args+=['--worker',url]
        env={'LD_PRELOAD':str(hook),'LUME_STAGE_CUT':mode,'LUME_STAGE_MARKER':str(data/'cut')} if mode else {}
        return self.start_env(args,env)


def main():
    root=Path(sys.argv[1]).resolve() if len(sys.argv)>1 else Path(tempfile.mkdtemp(prefix='durable-keyed-faults-',dir=OUT))
    print('faults_root',root,flush=True)
    hook=root/'gate.so';source=root/'gate.c'
    adapted=HOOK.replace('change-stage-release-','keyed-sql-release-').replace('change-stages-','keyed-sql-').replace('strncmp(name,"keyed-sql-",14)','strncmp(name,"keyed-sql-",10)')
    source.write_text(adapted)
    subprocess.run(['cc','-shared','-fPIC','-O2','-o',str(hook),str(source),'-ldl'],check=True)
    checks=json.loads((root/'checks-resume.json').read_text()) if (root/'checks-resume.json').exists() else []
    for mode in ['sql-transaction','savepoint-decision','stop-decision','cancel-intent','first-release']:
        if mode in {c['case'] for c in checks}:continue
        case=root/mode;case.mkdir()
        f=GatedFleet(case)
        try:
            data=case/'data';coor,api=f.coordinator(data,hook,mode)
            def observe(fn,seconds=60):
                while True:
                    try:return wait(fn,seconds)
                    except ObservationExpired:
                        assert coor.poll() is None,'observed Coordinator has exited'
                        print('still observing same live Coordinator',mode,coor.pid,flush=True)
            origin=api('/cluster')['instance_id'];session=api('/sql/sessions',{})['id']
            text=sql(case,'disk',generated=True).replace("'number-of-rows'='200'","'number-of-rows'='16'")
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
                submitted=executor.submit(call,api.url,'/sql/sessions/'+session+'/statements',{'sql':text},'script-key',origin,202)
                control=None;job=None
                if mode!='sql-transaction':
                    reply=submitted.result(timeout=30);job=reply['job_ids'][0]
                    if mode!='first-release':observe(lambda:api.job(job) if int(api.job(job)['metrics']['input_rows'])>=4 else None)
                    if mode!='first-release':
                        action='savepoint' if mode=='savepoint-decision' else 'cancel' if mode=='cancel-intent' else 'stop'
                        control=executor.submit(call,api.url,'/jobs/'+job+'/actions',{'action':action},'control-key',origin,202)
                def held():
                    assert coor.poll() is None,(mode,coor.returncode)
                    marker=data/'cut'
                    return marker.read_text() if marker.exists() and marker.read_text() else None
                location=observe(held,90);assert Path(location).is_file()
                frozen=sha(location);(case/'gate-observed.json').write_bytes(Path(location).read_bytes())
                if mode=='first-release':
                    d=decision(Path(location).parent/'keyed-sql-00000000000000000001.json')
                    assert all(p['state']['source']['cut']['delivered']==0 for p in d['prepared'] if 'source' in p['state'])
                    control=executor.submit(call,api.url,'/jobs/'+job+'/actions',{'action':'stop'},'control-key',origin,202)
                    control.result(timeout=15)
                    assert journal(data,job)['job']['stop'] is not None
                url=api.url
                f.signal(coor,signal.SIGKILL);coor.wait(timeout=10)
                coor,api=f.coordinator(data,address=url.split('://',1)[1])
                for pending in [submitted,control]:
                    if pending:
                        try:pending.result(timeout=10)
                        except (urllib.error.URLError,ConnectionError,TimeoutError,OSError):pass
                replay=call(api.url,'/sql/sessions/'+session+'/statements',{'sql':text},'script-key',origin,202)
                assert len(replay['job_ids'])==1
                recovered=replay['job_ids'][0];assert job is None or recovered==job
                target='stopped' if mode in ['stop-decision','first-release'] else 'cancelled' if mode=='cancel-intent' else 'succeeded'
                done=observe(lambda:api.job(recovered,target),120)
                if target!='cancelled':verify(done,True)
                if mode=='first-release':assert done['metrics']['input_rows']=='0' and done['metrics']['output_rows']=='0'
                if mode in ['savepoint-decision','stop-decision','first-release']:assert sha(location)==frozen
                if control:
                    action='stop' if mode in ['stop-decision','first-release'] else 'cancel' if mode=='cancel-intent' else 'savepoint'
                    original=call(api.url,'/jobs/'+recovered+'/actions',{'action':action},'control-key',origin,202)
                    op=api.operation(original['id']);assert op['state']=='succeeded'
                else:op=None
                checks.append({'case':mode,'job':done,'replay':replay,'control':op,'gate_path':location,'gate_sha256':frozen,'journal':journal(data,recovered),'idle':f.idle()})
                print('passed',mode,flush=True)
        except ObservationExpired as error:
            print('LIVE diagnostic hold',case,str(error),flush=True)
            while not (case/'STOP').exists():time.sleep(1)
            raise
        finally:
            f.close();(root/'checks.json').write_text(json.dumps(checks,indent=2))
    summary={'status':'passed','root':str(root),'binary_sha256':sha(ROOT/'target/debug/lume'),'cases':[c['case'] for c in checks],'hook_sha256':sha(hook),'full_goal_complete':False}
    (root/'summary.json').write_text(json.dumps(summary,indent=2));print(json.dumps(summary),flush=True)

if __name__=='__main__':main()
