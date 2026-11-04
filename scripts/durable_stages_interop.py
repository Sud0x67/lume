#!/usr/bin/env python3
"""Actual prior Worker29 interoperability, old Coordinator fencing and lost-cut guard."""
import json
from pathlib import Path
import select
import signal
import subprocess
import tempfile
from durable_stages_acceptance import DurableFleet,call,submitted,saved,job,journals,owned_kill,HOOK
from worker_stages_acceptance import wait,verify,sql,ROOT,OUT
from change_task_acceptance import sha

OLD=OUT/'lume-pre-durable-stages'


class HistoricalFleet(DurableFleet):
    def start(self,*args):
        assert args[0]=='worker'
        index=len(self.processes);log=(self.root/f'process-{index}.log').open('w');self.logs.append(log)
        argv=[str(OLD),*args];p=subprocess.Popen(argv,cwd=ROOT,stdout=subprocess.PIPE,stderr=log,text=True);self.processes.append(p)
        assert select.select([p.stdout],[],[],20)[0]
        line=p.stdout.readline().strip();assert line.startswith('Lume Worker '),line
        url=line.split('Lume Worker ')[1];(self.root/f'process-{index}.json').write_text(json.dumps({'pid':p.pid,'argv':argv,'url':url,'executable_sha256':sha(OLD)}));return p,url
    def close(self):
        for p in reversed(self.processes):
            if p.poll() is None:p.send_signal(signal.SIGINT)
        for p in self.processes:
            try:p.wait(timeout=15)
            except subprocess.TimeoutExpired:owned_kill(p,sha(p.args[0]))
        for log in self.logs:log.close()


def reject_old(f,root,needle):
    before={str(p):sha(p) for p in root.rglob('*.json')}
    args=[str(OLD),'start','--durable-jobs','--data-dir',str(root),'--web-address','127.0.0.1:0',*[v for u in f.urls for v in ['--worker',u]]]
    r=subprocess.run(args,cwd=ROOT,capture_output=True,text=True,timeout=30)
    assert r.returncode!=0 and needle in r.stderr,(r.returncode,r.stderr)
    assert before=={str(p):sha(p) for p in root.rglob('*.json')}
    return {'argv':args,'returncode':r.returncode,'stderr':r.stderr,'frozen_json_sha256':before}


def main():
    root=Path(tempfile.mkdtemp(prefix='durable-stages-interop-',dir=OUT)).resolve();checks=[]
    assert sha(OLD)==json.loads((OUT/'worker-stages-summary.json').read_text())['binary_sha256']
    f=HistoricalFleet(root/'old-workers')
    try:
        state=root/'state';p,url=f.coordinator(state)
        _,_,reply=submitted(url,sql(16,8));id=reply['job_ids'][0]
        wait(lambda:job(url,id) if int(job(url,id)['metrics']['input_rows'])>=4 else None)
        saved(url,id,'stop');stopped=wait(lambda:job(url,id,'stopped'));verify(stopped);f.idle()
        assert {p['process_id'] for p in stopped['placements']}=={p.pid for p in f.worker_processes}
        for worker in f.worker_processes:assert sha(Path('/proc')/str(worker.pid)/'exe')==sha(OLD)
        p.send_signal(signal.SIGINT);assert p.wait(timeout=15)==0
        rejected=reject_old(f,state,'journal version')
        p,url=f.coordinator(state);again=job(url,id);assert again['state']=='stopped' and again['rows']==stopped['rows']
        restore=call(url,'/jobs/restore',{'location':stopped['checkpoints'][-1]['location']},status=202);done=wait(lambda:job(url,restore['job_ids'][0],'succeeded'),120);verify(done);f.idle()
        checks.append({'case':'real-prior-worker29-and-journal-v6-fence','old_binary_sha256':sha(OLD),'stopped':stopped,'done':done,'rejected':rejected,'journals':journals(state,id)})
        clean=root/'session-only';co,url=f.coordinator(clean);sid=call(url,'/sql/sessions',{})['id']
        co.send_signal(signal.SIGINT);assert co.wait(timeout=15)==0
        rejected=reject_old(f,clean,'SQL registry version')
        co,url=f.coordinator(clean);assert call(url,'/sql/sessions/'+sid)['id']==sid
        checks.append({'case':'sql-v5-fence-before-job-publication','rejected':rejected,'session':sid})
    finally:f.close()
    # A committed initial cut was recorded before release. Its disappearance
    # must fail recovery, never silently start fresh from the pinned selection.
    source=root/'cut.c';source.write_text(HOOK);hook=root/'cut.so';subprocess.run(['cc','-shared','-fPIC','-o',str(hook),str(source),'-ldl'],check=True,capture_output=True)
    f=DurableFleet(root/'missing-fleet')
    try:
        state=root/'missing-state';co,url=f.coordinator(state,hook,'first-release');_,_,reply=submitted(url,sql(16,8));id=reply['job_ids'][0]
        marker=state/'cut';wait(lambda:marker.exists() and marker.read_text(),45)
        owned_kill(co,f.main_sha)
        point=state/'checkpoints'/id/'staged-change-task/change-stages-00000000000000000001.json';original=point.read_bytes();digest=sha(point);point.unlink()
        try:
            newer,url=f.coordinator(state);failed=wait(lambda:job(url,id,'failed'),45)
            assert failed['error']['code']=='Validation' and 'decision is missing' in failed['error']['message'],failed
            record=journals(state,id);assert len(record['job']['intents'])==5 and not record['job']['restarts'];f.idle()
            checks.append({'case':'recorded-decision-loss-never-reselects','missing':str(point),'original_sha256':digest,'failed':failed,'journal':record})
        finally:point.write_bytes(original);assert sha(point)==digest
    finally:f.close()
    report={'status':'passed','binary_sha256':sha(ROOT/'target/debug/lume'),'evidence_root':str(root),'checks':checks}
    (OUT/'durable-stages-interop.json').write_text(json.dumps(report,indent=2)+'\n');print('durable staged interop and guards passed:',len(checks),flush=True)


if __name__=='__main__':main()
