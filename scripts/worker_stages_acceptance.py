#!/usr/bin/env python3
"""Real Worker29 processes, native SQL API, global Stop/restore and admission guards."""
import collections
import contextlib
import json
from pathlib import Path
import select
import signal
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from change_task_acceptance import ROOT, OUT, sha, physical


def wait(fn,timeout=60):
    until=time.monotonic()+timeout
    while time.monotonic()<until:
        result=fn()
        if result:return result
        time.sleep(.03)
    raise AssertionError(('observation deadline',fn))


def request(url,body=None,status=200):
    req=urllib.request.Request(url,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:
        with urllib.request.urlopen(req,timeout=15) as r:
            value=json.load(r);assert r.status==status,(r.status,value);return value
    except urllib.error.HTTPError as e:
        value=json.load(e);assert e.code==status,(url,e.code,value);return value


class Fleet:
    def __init__(self,root,workers=5,slots=2):
        self.root=root;root.mkdir(parents=True,exist_ok=True);self.processes=[];self.logs=[];self.urls=[];self.worker_processes=[];self.main_sha=sha(ROOT/'target/debug/lume')
        for i in range(workers):
            p,url=self.start('worker','--rpc-address','127.0.0.1:0','--slots',str(slots));self.worker_processes.append(p);self.urls.append(url)
    def start(self,*args):
        log=(self.root/f'process-{len(self.processes)}.log').open('w');self.logs.append(log)
        argv=[str(ROOT/'target/debug/lume'),*args];p=subprocess.Popen(argv,cwd=ROOT,stdout=subprocess.PIPE,stderr=log,text=True);self.processes.append(p)
        assert select.select([p.stdout],[],[],20)[0],('startup',argv,p.poll())
        line=p.stdout.readline().strip();prefix='Lume Worker ' if args[0]=='worker' else 'Lume Console ';assert line.startswith(prefix),line
        url=line[len(prefix):]
        (self.root/f'process-{len(self.processes)-1}.json').write_text(json.dumps({'pid':p.pid,'url':url,'argv':argv}))
        return p,url
    def coordinator(self,root,urls=None,profile=29):
        argv=['start','--change-stages','--change-stages-version',str(profile),'--data-dir',str(root),'--web-address','127.0.0.1:0']
        for url in urls or self.urls:argv+=['--worker',url]
        return self.start(*argv)
    def idle(self):
        def check():
            infos=[request(u+'/rpc/v1/info') for u in self.urls]
            return infos if all(i['active_tasks']==0 and i['reserved_bytes']==0 for i in infos) else None
        return wait(check,30)
    def close(self):
        for p in reversed(self.processes):
            if p.poll() is None:p.send_signal(signal.SIGINT)
        for p in self.processes:
            try:p.wait(timeout=15)
            except subprocess.TimeoutExpired:
                assert p.poll() is None and sha(Path('/proc')/str(p.pid)/'exe')==self.main_sha
                p.kill();p.wait(timeout=10)
        for log in self.logs:log.close()


@contextlib.contextmanager
def fleet(root,**kw):
    f=Fleet(root,**kw)
    try:yield f
    finally:f.close()


def payload(path):
    e=json.loads(Path(path).read_text());import hashlib
    assert e['profile']=='sql_change_stages_manifest' and hashlib.sha256(e['payload'].encode()).hexdigest()==e['sha256']
    d=json.loads(e['payload']);assert d['version']==1 and d['profile']=='sql_change_stages';return d


def expected(a,b):
    result=collections.Counter()
    for k in range(4):
        left=sum(i%4==k for i in range(1,a+1));right=sum(i%4==k for i in range(1,b+1))
        if left and right:result[(k,right,left*right)]=1
        elif left:result[(k,1,left)]=1
        elif right:result[(k,right,None)]=1
    return result


def verify(job):
    d=payload(job['checkpoints'][-1]['location']);a,b=[s['cut']['state']['offset'] for s in d['sources']]
    rows,count=physical(job['output_files']);assert rows==expected(a,b),(rows,expected(a,b),d)
    assert count==int(job['metrics']['output_rows'])==d['stages'][-1]['state']['emitted']
    assert int(job['metrics']['input_rows'])==a+b
    assert collections.Counter(tuple(None if v is None else int(v) for v in row) for row in job['rows'])==rows
    return d


def sql(rows=48,rate=8,interval=None):
    settings="SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='8388608';"
    if interval:settings+=f"SET 'execution.checkpointing.interval'='{interval} ms';"
    ddl=''.join(f"CREATE TABLE {n}(id BIGINT,k AS id%4,v AS CAST(1 AS BIGINT)) WITH('connector'='datagen','number-of-rows'='{rows}','rows-per-second'='{rate}');" for n in ['a','b'])
    return settings+ddl+'WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) SELECT COALESCE(q.k,b.k) AS k,COUNT(*) AS n,SUM(q.n) AS total FROM q FULL JOIN b ON q.k=b.k GROUP BY COALESCE(q.k,b.k)'


class Api:
    def __init__(self,url):self.url=url
    def __call__(self,path,body=None,status=200):return request(self.url+'/api/v1'+path,body,status)
    def submit(self,text):
        session=self('/sql/sessions',{});op=self('/sql/sessions/'+session['id']+'/statements',{'sql':text},202);assert len(op['job_ids'])==1,op;return op['job_ids'][0]
    def job(self,id,state=None):
        j=self('/jobs/'+id)
        if state!='failed':assert j['state']!='failed',j
        return j if state is None or j['state']==state else None
    def saved(self,id,kind):
        reply=self('/jobs/'+id+'/actions',{'action':kind},202)
        operation_id=reply.get('id',reply.get('operation_id'));assert operation_id,reply
        def poll():
            op=self('/operations/'+operation_id);assert op['state'] not in ['failed','cancelled'],op
            return op if op['state'] in ['succeeded','completed'] else None
        op=wait(poll,90);return op


def operations(root):
    checks=[]
    with fleet(root/'fleet') as f:
        coor,url=f.coordinator(root/'coordinator');api=Api(url)
        cap=api('/cluster')['capabilities'];assert cap['execution_layout']=='change_stages' and cap['checkpoint_scope']=='multi_stage_change_aligned' and cap['distributed'] and not cap['savepoint_disposal']
        before=[request(u+'/rpc/v1/info') for u in f.urls]
        explain=api('/sql/explain',{'sql':sql(120,4)})['plans'][0]
        assert explain['execution']['layout']=='change_stages' and len(explain['nodes'])==5 and len(explain['execution']['edges'])==4
        assert [request(u+'/rpc/v1/info') for u in f.urls]==before
        id=api.submit(sql(120,4))
        wait(lambda:api.job(id) if int(api.job(id)['metrics']['input_rows'])>=8 else None)
        live=api.job(id);assert live['checkpoint_scope']=='multi_stage_change_aligned';assert len(live['placements'])==5 and len({p['process_id'] for p in live['placements']})==5
        assert [p['role'] for p in sorted(live['placements'],key=lambda p:p['task_id'])]==['source','source','compute','compute','compute']
        assert len([n for n in live['graph']['nodes'] if n['label']=='RowOp Exchange'])==2 and len([n for n in live['graph']['nodes'] if n['label']=='Arrow Exchange'])==2
        manual=api.saved(id,'savepoint');stop=api.saved(id,'stop');stopped=wait(lambda:api.job(id,'stopped'),90);d=verify(stopped);assert d['round']['kind']=='stop'
        assert sum(s['cut']['state']['offset'] for s in d['sources'])<240
        locations=[p['location'] for p in stopped['checkpoints']];assert len(locations)>=3
        f.idle();restore=api('/jobs/restore',{'location':stopped['checkpoints'][-1]['location']},202);resumed=wait(lambda:api.job(restore['job_ids'][0]),30)
        wait(lambda:api.job(resumed['id']) if int(api.job(resumed['id'])['metrics']['input_rows'])>int(stopped['metrics']['input_rows']) else None,45)
        again=api.saved(resumed['id'],'stop');again=wait(lambda:api.job(resumed['id'],'stopped'),90);verify(again);f.idle()
        checks.append({'case':'public-stop-restore','live':live,'savepoint_operation':manual,'stop_operation':stop,'stopped':stopped,'restored':again,'coordinator_pid':coor.pid})
        # A short independent job reaches Final, and terminal replay deploys no Source tasks.
        id=api.submit(sql(16,8,300));done=wait(lambda:api.job(id,'succeeded'),90);verify(done);assert int(done['metrics']['input_rows'])==32
        hashes={p:sha(p) for p in done['output_files']};replay=api('/jobs/restore',{'location':done['checkpoints'][-1]['location']},202);terminal=wait(lambda:api.job(replay['job_ids'][0],'succeeded'),30)
        assert terminal['rows']==done['rows'] and terminal['output_files']==done['output_files'] and not terminal['placements']
        assert [n['label'] for n in terminal['graph']['nodes']]==['Reconcile'];assert hashes=={p:sha(p) for p in done['output_files']};f.idle()
        checks.append({'case':'public-final-and-replay','done':done,'replay':terminal,'output_sha256':hashes})
        guard_coor,guard_url=f.coordinator(root/'resource-guard',f.urls[:2]);guard=Api(guard_url);id=guard.submit(sql(16,8));failed=wait(lambda:guard.job(id,'failed'),30);assert failed['error']['code']=='ResourceExhausted' and not failed['placements'] and not failed['checkpoints'],failed
        assert not list((root/'resource-guard').rglob('source-genesis'));f.idle();checks.append({'case':'pre-input-resource-guard','job':failed})
        return {'checks':checks,'origins':f.urls,'processes':[{'pid':p.pid,'argv':p.args} for p in f.processes]}


def main():
    root=Path(tempfile.mkdtemp(prefix='worker-stages-api-',dir=OUT)).resolve()
    value=operations(root)
    report={'status':'passed','binary_sha256':sha(ROOT/'target/debug/lume'),'evidence_root':str(root),**value}
    (OUT/'worker-stages-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps({'status':'passed','cases':len(report['checks']),'evidence_root':str(root)}),flush=True)


if __name__=='__main__':main()
