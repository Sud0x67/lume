#!/usr/bin/env python3
"""Frozen Worker32 durable SQL, same-Job recovery and original native receipts."""
import json
from pathlib import Path
import signal
import urllib.error
import tempfile
import time
from keyed_worker_acceptance import Fleet, Api, ROOT, OUT, ObservationExpired, wait, sql, verify, decision, request, sha
from durable_stages_acceptance import call

class ObservedApi(Api):
    def __init__(self,url,process=None):
        super().__init__(url);self.process=process
    def __call__(self,path,body=None,status=200,key=None):
        while True:
            try:return super().__call__(path,body,status,key)
            except (TimeoutError,urllib.error.URLError):
                if self.process is not None:assert self.process.poll() is None,'observed Coordinator has exited'
                if body is not None:raise ObservationExpired(f'uncertain POST {path}; inspect this same fleet')
                print('transient GET observation; polling same resource',path,flush=True)
                time.sleep(.1)
    def operation(self,op_id):
        while True:
            try:return super().operation(op_id)
            except ObservationExpired:
                if self.process is not None:assert self.process.poll() is None,'observed Coordinator has exited'
                print('still observing same operation',op_id,flush=True)


def coordinator(f, data, attempts=5, address='127.0.0.1:0'):
    args=['start','--keyed-stages','--key-groups','8','--durable-jobs','--restart-attempts',str(attempts),
          '--restart-delay-ms','100','--web-address',address,'--data-dir',str(data)]
    for url in f.urls: args+=['--worker',url]
    p,url=f.start(*args)
    return p,ObservedApi(url,p)


def journal(data,job):
    path=data/'checkpoints'/job/'durable-job.json'
    e=json.loads(path.read_text())
    assert e['version']==8 and e['job']['layout']=='keyed_stages' and e['job']['admission_profile']==32
    assert e['job']['key_groups']==8 and e['job']['config']['parallelism'] in (3,5)
    import hashlib
    encoded=json.dumps([8,'ticketed_keyed_stages',e['job'],e['controls']],separators=(',',':'),ensure_ascii=False).encode()
    assert hashlib.sha256(encoded).hexdigest()==e['sha256']
    registry=json.loads((data/'checkpoints/sql-registry.json').read_text())
    assert registry['version']==7 and registry['registry']['key_groups']==8
    encoded=json.dumps([7,'ticketed_keyed_sql',registry['registry']],separators=(',',':'),ensure_ascii=False).encode()
    assert hashlib.sha256(encoded).hexdigest()==registry['sha256']
    return e


def main():
    root=Path(tempfile.mkdtemp(prefix='durable-keyed-',dir=OUT))
    print('acceptance_root',root,flush=True)
    f,checks=None,[]
    try:
        f=Fleet(root)
        data=root/'data'
        coor,api=coordinator(f,data)
        cap=api('/cluster')['capabilities']
        assert cap['durable_jobs'] and cap['durable_sql'] and cap['durable_controls'] and cap['key_groups']==8
        session=api('/sql/sessions',{})['id']
        origin=api('/cluster')['instance_id']
        text=sql(root,'disk',generated=True).replace("'number-of-rows'='200',",'')
        reply=call(api.url,'/sql/sessions/'+session+'/statements',{'sql':text},'script-key',origin,202)
        assert len(reply['job_ids'])==1,reply
        job=reply['job_ids'][0]
        wait(lambda:api.job(job) if int(api.job(job)['metrics']['input_rows'])>=10 else None)
        point=api.snapshot(job,'savepoint')
        before=api.job(job);journal(data,job)
        (root/'before-owner-death.json').write_text(json.dumps(before,indent=2))
        old_url=api.url
        f.signal(coor,signal.SIGKILL);coor.wait(timeout=10)
        coor,api=coordinator(f,data,address=old_url.split('://',1)[1])
        assert api.url==old_url and api('/cluster')['instance_id']!=origin
        after=wait(lambda:api.job(job) if api.job(job)['state']=='running' and int(api.job(job)['metrics']['input_rows'])>int(before['metrics']['input_rows']) else None,90)
        assert after['restart_count']==1 and after['restart_policy']['attempts']==5
        assert len(after['placements'])==14
        replay=call(api.url,'/sql/sessions/'+session+'/statements',{'sql':text},'script-key',origin,202)
        assert replay['id']==reply['id'] and replay['job_ids']==[job]
        assert api('/operations/'+point['id'])['state']=='succeeded'
        assert api('/operations/'+point['id'])['snapshot_id']==point['snapshot_id']
        checks.append({'case':'same-job-coordinator-recovery-and-original-sql-savepoint-receipts','before':before,'after':after,'submission':reply,'replay':replay,'savepoint':point})
        print('passed',checks[-1]['case'],flush=True)

        api.snapshot(job,'savepoint')
        before=api.job(job)
        old_attempts={p['attempt_id'] for p in before['placements']}
        victim=f.workers[3]
        f.signal(victim,signal.SIGKILL);victim.wait(timeout=10)
        replacement,_=f.start('worker','--rpc-address',f.urls[3].split('://',1)[1],'--slots','8','--memory-bytes','2147483648')
        f.workers[3]=replacement
        def restarted():
            j=api.job(job)
            return j if j['state']=='running' and j['restart_count']==2 and replacement.pid in {p['process_id'] for p in j['placements']} and int(j['metrics']['input_rows'])>int(before['metrics']['input_rows']) else None
        after=wait(restarted,120)
        assert not old_attempts & {p['attempt_id'] for p in after['placements']}
        checks.append({'case':'same-job-automatic-whole-graph-restart-after-worker-replacement','before':before,'after':after})
        print('passed',checks[-1]['case'],flush=True)

        stop=api.snapshot(job,'stop')
        stopped=wait(lambda:api.job(job,'stopped'),90)
        verify(stopped,True);f.idle();journal(data,job)
        last=stopped['checkpoints'][-1]['location']
        old_url=api.url
        f.signal(coor,signal.SIGKILL);coor.wait(timeout=10)
        coor,api=coordinator(f,data,attempts=0,address=old_url.split('://',1)[1])
        history=api.job(job)
        assert history['state']=='stopped' and history['restart_count']==2 and history['restart_policy']['attempts']==5
        assert api('/operations/'+stop['id'])['state']=='succeeded'
        assert api('/operations/'+point['id'])['snapshot_id']==point['snapshot_id']
        verify(history,True);idle=f.idle()
        checks.append({'case':'terminal-stop-history-reboot-without-new-workers-or-budget-reset','before':stopped,'after':history,'idle':idle,'stop':stop})
        print('passed',checks[-1]['case'],flush=True)

        # The zero CLI budget above tests persistence of the *existing* job.
        # A newly restored job must be admitted with its own nonzero budget.
        old_url=api.url
        f.signal(coor,signal.SIGKILL);coor.wait(timeout=10)
        coor,api=coordinator(f,data,attempts=5,address=old_url.split('://',1)[1])
        origin=api('/cluster')['instance_id']
        body={'location':last,'parallelism':5}
        restore=call(api.url,'/jobs/restore',body,'restore-p5',origin,202)
        api.operation(restore['id'])
        newjob=restore['job_id']
        wait(lambda:api.job(newjob) if int(api.job(newjob)['metrics']['input_rows'])>int(stopped['metrics']['input_rows']) else None,90)
        before=api.job(newjob)
        api.snapshot(newjob,'savepoint')
        old_url=api.url
        f.signal(coor,signal.SIGKILL);coor.wait(timeout=10)
        coor,api=coordinator(f,data,address=old_url.split('://',1)[1])
        wait(lambda:api.job(newjob) if api.job(newjob)['state']=='running' and int(api.job(newjob)['metrics']['input_rows'])>int(before['metrics']['input_rows']) else None,90)
        replay=call(api.url,'/jobs/restore',body,'restore-p5',origin,202)
        assert replay['id']==restore['id'] and replay['job_id']==newjob
        call(api.url,'/jobs/restore',{'location':last,'parallelism':3},'restore-p5',origin,409)
        api.snapshot(newjob,'stop')
        done=wait(lambda:api.job(newjob,'stopped'),90)
        d=verify(done,True)
        assert len(done['placements'])==20 and d['round']['parallelism']==5
        assert journal(data,newjob)['job']['config']['parallelism']==5
        checks.append({'case':'p5-restored-job-and-control-key-survive-owner-reboot','before':before,'after':done,'restore':restore,'replay':replay})
        print('passed',checks[-1]['case'],flush=True)
        summary={'status':'passed','root':str(root),'binary_sha256':f.digest,'cases':[c['case'] for c in checks],
                 'idle':f.idle(),'same_job_recovery_delivered':True,'automatic_restart_delivered':True,'full_goal_complete':False}
        (root/'summary.json').write_text(json.dumps(summary,indent=2))
        print(json.dumps(summary),flush=True)
    except ObservationExpired as error:
        (root/'observation-expired.json').write_text(json.dumps({'error':str(error)}))
        print('LIVE diagnostic hold; inspect fleet.json; create STOP after diagnosis',root,flush=True)
        while not (root/'STOP').exists(): time.sleep(1)
        raise
    finally:
        (root/'checks.json').write_text(json.dumps(checks,indent=2))
        if f:f.close()

if __name__=='__main__':main()
