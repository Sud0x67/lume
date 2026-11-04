#!/usr/bin/env python3
"""Owned Worker29 Coordinator/Worker SIGKILL with explicit whole-graph recovery."""
import collections
import json
from pathlib import Path
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import http.server
import threading
import socket
from worker_stages_acceptance import fleet,wait,request,payload,expected,sql,ROOT,OUT
from change_task_acceptance import sha,physical,scalar

DRIVER=ROOT/'target/debug/examples/staged_job'


def owned_kill(p,digest):
    assert p.poll() is None
    proc=Path('/proc')/str(p.pid)
    assert sha(proc/'exe')==digest
    assert (proc/'cmdline').read_bytes().split(b'\0')[:-1]==[str(a).encode() for a in p.args]
    p.kill();assert p.wait(timeout=15)==-9


def run(root,f,**kw):
    root.mkdir(parents=True)
    q=root/'request.json';q.write_text(json.dumps({'workers':f.urls,**kw}))
    log=(root/'run.log').open('w');f.logs.append(log)
    p=subprocess.Popen([str(DRIVER),str(root),str(q)],cwd=ROOT,stdout=log,stderr=log)
    f.processes.append(p)
    return p


def result(root,p,status='passed'):
    wait(lambda: p.poll() is not None,90)
    r=json.loads((root/'result.json').read_text());assert r['status']==status,(root,r)
    assert (p.returncode==0)==(status=='passed'),r
    if status=='passed':
        d=payload(r['points'][-1]['location']);a,b=[s['cut']['state']['offset'] for s in d['sources']]
        rows,count=physical(r['files']);assert rows==expected(a,b),(root,rows,expected(a,b))
        assert collections.Counter(tuple(map(scalar,row)) for row in r['rows'])==rows
        assert count==r['output_rows'] and a+b==r['input_rows']
    return r


def reject(url,body,allow_io=False):
    req=urllib.request.Request(url,data=json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:
        urllib.request.urlopen(req,timeout=10)
        raise AssertionError(('unexpected success',url))
    except urllib.error.HTTPError as e:
        value=json.load(e)
        assert 400<=e.code<500 or allow_io and e.code==500 and value['code']=='Io',(e.code,value)
        return {'status':e.code,'error':value}


def guards(f,gate):
    d=payload(gate['location']);ps=d['round']['participants'];owner=d['round']['coordinator_id']
    p=gate['placements'][0];identity={'worker_instance':ps[0]['worker_instance'],'coordinator_id':owner}
    url=p['worker']+f"/rpc/v29/tasks/{p['attempt']}"
    checks=[]
    checks.append(reject(url+'/release',{'identity':identity,'location':gate['location']},allow_io=True))
    wrong={**d['round'],'coordinator_id':'foreign-owner','epoch':2}
    checks.append(reject(url+'/round',{'identity':identity,'round':wrong}))
    future={**d['round'],'epoch':4}
    checks.append(reject(url+'/round',{'identity':identity,'round':future}))
    terminal={**d['round'],'epoch':2,'kind':'final'}
    checks.append(reject(url+'/round',{'identity':identity,'round':terminal}))
    checks.append(reject(url+'/status',{'identity':{**identity,'worker_instance':'old-instance'},'ack':0,'cancel':False}))
    old=p['worker']+f"/rpc/v1/tasks/{p['attempt']}/exchange"
    checks.append(reject(old,{'identity':identity,'ack':0,'cancel':False,'command':{'id':2,'kind':'stop'},'callback_error':None}))
    # Wrong consumer binding must fail before any output is acknowledged.
    binding={'job_id':d['spec']['job_id'],'edge_id':'change-0-2','coordinator_id':owner,'producer_instance':ps[0]['worker_instance'],'producer_attempt':ps[0]['attempt_id'],'consumer_instance':ps[2]['worker_instance'],'consumer_attempt':'foreign-attempt'}
    checks.append(reject(url+'/pull',{'binding':binding,'ack':0,'credit_bytes':1024}))
    return checks


class LostRelease(http.server.BaseHTTPRequestHandler):
    def log_message(self,*args):pass
    def do_GET(self):self.forward()
    def do_POST(self):self.forward()
    def forward(self):
        data=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None
        req=urllib.request.Request(self.server.target+self.path,data=data,headers={'Content-Type':'application/json'},method=self.command)
        try:
            with urllib.request.urlopen(req,timeout=20) as response:status,body,kind=response.status,response.read(),response.headers.get('Content-Type','application/json')
        except urllib.error.HTTPError as response:status,body,kind=response.code,response.read(),'application/json'
        with self.server.drop_lock:
            drop=self.path.endswith('/release') and not self.server.dropped and status==200
            if drop:self.server.dropped={'path':self.path,'body':json.loads(data),'status':status,'reply':json.loads(body)}
        if drop:
            self.connection.shutdown(socket.SHUT_RDWR);self.connection.close();return
        self.send_response(status);self.send_header('Content-Type',kind);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)


def main():
    root=Path(tempfile.mkdtemp(prefix='worker-stages-faults-',dir=OUT)).resolve()
    checks=[];driver_sha=sha(DRIVER)
    with fleet(root/'fleet') as f:
        for phase in ['genesis_decided','decided','committed','reported']:
            case=root/phase;p=run(case,f,sql=sql(24,8,300),phase=phase)
            def gate_ready():
                assert p.poll() is None,(case,(case/'run.log').read_text())
                try:return json.loads((case/'gate.json').read_text())
                except (FileNotFoundError,json.JSONDecodeError):return None
            gate=wait(gate_ready,60);assert gate['pid']==p.pid and gate['phase']==phase
            assert len(gate['placements'])==5 and len({q['pid'] for q in gate['placements']})==5
            extra={}
            if phase=='genesis_decided':
                extra['rejections']=guards(f,gate)
                # The callback blocks its owner, not the independent heartbeat.
                start=time.monotonic();observations=[]
                while time.monotonic()-start<6:
                    infos=[request(u+'/rpc/v1/info') for u in f.urls]
                    assert all(i['active_tasks']==1 for i in infos),infos
                    observations.append({'elapsed':time.monotonic()-start,'active':[i['active_tasks'] for i in infos]})
                    time.sleep(.15)
                extra['heartbeat_observations']=observations
                assert all(s['cut']['state']['offset']==0 for s in payload(gate['location'])['sources'])
            owned_kill(p,driver_sha);idle=f.idle()
            resumed=root/(phase+'-restored');rp=run(resumed,f,restore=gate['location'])
            r=result(resumed,rp);assert r['input_rows']==48 and not r['stopped'];f.idle()
            assert len({q['pid'] for q in r['placements']})==5
            checks.append({'case':'coordinator-'+phase,'gate':gate,'idle_after_lease':idle,'restored':r,**extra})
            print('Coordinator',phase,'passed',flush=True)
        # Before first input, the queued Stop cannot be overtaken by release1.
        case=root/'zero-stop';p=run(case,f,sql=sql(24,8),phase='zero-stop');r=result(case,p)
        assert r['input_rows']==0 and r['output_rows']==0 and r['stopped'];f.idle()
        resumed=root/'zero-restored';p=run(resumed,f,restore=r['points'][-1]['location']);rr=result(resumed,p);assert rr['input_rows']==48;f.idle()
        checks.append({'case':'zero-stop-and-restore','stopped':r,'restored':rr});print('zero Stop passed',flush=True)
        # Fail one real Source and one stateful intermediate Compute in turn.
        for role,task in [('source',0),('compute',3)]:
            case=root/('worker-'+role);p=run(case,f,sql=sql(24,8,300),phase='decided')
            def ready():
                assert p.poll() is None,(case,(case/'run.log').read_text())
                try:return json.loads((case/'gate.json').read_text())
                except (FileNotFoundError,json.JSONDecodeError):return None
            gate=wait(ready);placement=next(q for q in gate['placements'] if q['task_id']==task)
            index=next(i for i,u in enumerate(f.urls) if u==placement['worker']);worker=f.worker_processes[index]
            assert worker.pid==placement['pid'] and placement['role']==role
            old_instance=request(f.urls[index]+'/rpc/v1/info')['instance_id']
            owned_kill(worker,f.main_sha);owned_kill(p,driver_sha)
            address=f.urls[index].split('://')[1]
            replacement,url=f.start('worker','--rpc-address',address,'--slots','2');assert url==f.urls[index]
            f.worker_processes[index]=replacement
            assert request(url+'/rpc/v1/info')['instance_id']!=old_instance
            f.idle()
            resumed=root/('worker-'+role+'-restored');rp=run(resumed,f,restore=gate['location']);r=result(resumed,rp)
            assert r['input_rows']==48 and not r['stopped'];f.idle()
            checks.append({'case':'worker-'+role,'killed_pid':worker.pid,'replacement_pid':replacement.pid,'old_instance':old_instance,'gate':gate,'restored':r});print('Worker',role,'passed',flush=True)
        # The Worker accepts release1, but its response is lost. Repeat exactly
        # the same receipt rather than creating a new transaction or Attempt.
        target=f.urls[0];server=http.server.ThreadingHTTPServer(('127.0.0.1',0),LostRelease)
        server.target=target;server.dropped=None;server.drop_lock=threading.Lock()
        thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        try:
            f.urls[0]=f'http://127.0.0.1:{server.server_port}'
            case=root/'lost-release-reply';p=run(case,f,sql=sql(16,8,300));r=result(case,p)
            assert r['input_rows']==32 and server.dropped is not None;f.idle()
            checks.append({'case':'lost-release-reply','dropped':server.dropped,'result':r})
            print('lost release response passed',flush=True)
        finally:
            f.urls[0]=target;server.shutdown();server.server_close();thread.join(timeout=10)
        report={'status':'passed','evidence_root':str(root),'binary_sha256':f.main_sha,'driver_sha256':driver_sha,'checks':checks,'processes':[{'pid':p.pid,'argv':p.args,'returncode':p.poll()} for p in f.processes]}
    assert sha(DRIVER)==driver_sha
    (OUT/'worker-stages-faults.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({'status':'passed','cases':len(checks),'evidence_root':str(root)}),flush=True)


if __name__=='__main__':main()
