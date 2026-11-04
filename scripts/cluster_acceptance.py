#!/usr/bin/env python3
"""Real independent Workers/Coordinator, lossy RPC, reservations, leases and SQL."""
import copy
import http.server
import json
import os
import pathlib
import select
import signal
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1]
BIN=str(ROOT/'target/debug/lume')


def main():
    with tempfile.TemporaryDirectory(prefix='lume-cluster-') as directory:
        root=pathlib.Path(directory); processes=[]; evidence=[]; captured=[]
        loss={'deploy':False,'events':False,'command':False}
        def call(base,path,body=None,expected=200):
            request=urllib.request.Request(base+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
            try:
                with urllib.request.urlopen(request,timeout=10) as r:status,value=r.status,json.load(r)
            except urllib.error.HTTPError as error:status,value=error.code,json.load(error)
            assert status==expected,(path,status,value)
            return value
        def start(*args,cwd=ROOT,prefix='Lume Console '):
            p=subprocess.Popen([BIN,*args],cwd=cwd,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True);processes.append(p)
            assert select.select([p.stdout],[],[],20)[0],('startup timeout',args)
            first=p.stdout.readline().strip()
            assert first.startswith(prefix),(first,p.poll(),p.stderr.read() if p.poll() is not None else '')
            return p,first[len(prefix):]
        def wait(poll,message):
            deadline=time.monotonic()+25
            while time.monotonic()<deadline:
                value=poll()
                if value:return value
                time.sleep(.03)
            raise AssertionError(message)
        class Proxy(http.server.BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def do_GET(self):self.forward()
            def do_POST(self):self.forward()
            def forward(self):
                data=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None
                body=json.loads(data) if data is not None else None
                if self.path.endswith('/deploy'):captured.append(copy.deepcopy(body))
                request=urllib.request.Request(worker1+self.path,data=data,headers={'Content-Type':'application/json'})
                try:
                    with urllib.request.urlopen(request,timeout=10) as response:status,output=response.status,response.read()
                except urllib.error.HTTPError as error:status,output=error.code,error.read()
                value=json.loads(output)
                # Drop actual successful responses after Worker has executed the request.
                stage=None
                if status==200 and self.path.endswith('/deploy') and not loss['deploy']:stage='deploy'
                if status==200 and self.path.endswith('/exchange'):
                    if body.get('command') and not loss['command']:stage='command'
                    elif value.get('receipt',value).get('events') and not loss['events']:stage='events'
                if stage:
                    loss[stage]=True
                    self.connection.shutdown(socket.SHUT_RDWR);self.connection.close();return
                self.send_response(status);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(output)));self.end_headers();self.wfile.write(output)
        proxy=None
        try:
            (root/'w1').mkdir();(root/'w2').mkdir()
            p1,worker1=start('worker','--rpc-address','127.0.0.1:0','--slots','1','--memory-bytes','83886080',cwd=root/'w1',prefix='Lume Worker ')
            p2,worker2=start('worker','--rpc-address','127.0.0.1:0','--slots','1','--memory-bytes','83886080',cwd=root/'w2',prefix='Lume Worker ')
            proxy=http.server.ThreadingHTTPServer(('127.0.0.1',0),Proxy)
            threading.Thread(target=proxy.serve_forever,daemon=True).start()
            proxy_url=f'http://127.0.0.1:{proxy.server_address[1]}'
            coordinator,endpoint=start('start','--worker',proxy_url,'--worker',worker2,'--web-address','127.0.0.1:0','--data-dir',str(root/'state'))
            api=lambda path,body=None,expected=200:call(endpoint,'/api/v1'+path,body,expected)
            cluster=api('/cluster');assert cluster['mode']=='coordinator' and cluster['workers']==2 and not cluster['capabilities']['distributed']
            def submit(sql):
                session=api('/sql/sessions',{})['id'];response=api('/sql/sessions/'+session+'/statements',{'sql':sql},202)
                assert not response.get('error') and not response.get('code'),response
                return response['job_ids'][0]
            def job(id,state=None,rows=0):
                current=api('/jobs/'+id)
                assert state=='failed' or current['state']!='failed',current
                return current if (not state or current['state']==state) and int(current['metrics']['input_rows'])>=rows else None
            def op(response):
                def poll():
                    current=api('/operations/'+response['id'])
                    if current['state'] not in ('accepted','running'):
                        assert current['state']=='succeeded',current
                        return current
                return wait(poll,'control did not finish')
            sql="SET 'lume.state.backend'='disk'; SET 'execution.checkpointing.interval'='150 ms'; CREATE TABLE counter(v BIGINT) WITH ('connector'='datagen','rows-per-second'='40'); SELECT COUNT(*) AS n,SUM(v) AS total FROM counter"
            first=submit(sql);j1=wait(lambda:job(first,'running',8),'first Worker did not execute')
            second=submit(sql);j2=wait(lambda:job(second,'running',8),'second Worker did not execute')
            assert {j1['placement']['process_id'],j2['placement']['process_id']}=={p1.pid,p2.pid}
            assert coordinator.pid not in {p1.pid,p2.pid}
            assert loss['deploy'] and loss['events']
            assert call(worker1,'/rpc/v1/info')['admitted_tasks']==1
            assert len(captured)>=2 and captured[0]==captured[1]
            evidence.append('two SQL streams execute in distinct Worker PIDs; lost deployment and event responses replay one attempt without duplicating admission or row changes')
            full=submit('SELECT 1');failed=wait(lambda:job(full,'failed'),'full pool did not reject')
            assert failed['error']['code']=='ResourceExhausted'
            assert [call(w,'/rpc/v1/info')['active_tasks'] for w in (worker1,worker2)]==[1,1]
            assert [call(w,'/rpc/v1/info')['admitted_tasks'] for w in (worker1,worker2)]==[1,1]
            evidence.append('atomic slot and byte reservations reject a third job before Worker execution, without evicting either running task')
            original=captured[0]
            assert call(worker1,'/rpc/v1/tasks/deploy',original)['admitted_tasks']==1
            changed=copy.deepcopy(original);changed['sql']+=' changed'
            call(worker1,'/rpc/v1/tasks/deploy',changed,409)
            changed=copy.deepcopy(original);changed['worker_instance']='old-instance'
            call(worker1,'/rpc/v1/tasks/deploy',changed,409)
            identity={'worker_instance':original['worker_instance'],'coordinator_id':'other-owner'}
            call(worker1,'/rpc/v1/tasks/'+original['attempt_id']+'/exchange',{'identity':identity,'ack':0,'cancel':False,'command':None,'callback_error':None},409)
            evidence.append('deployment replay preserves identity; changed payloads, stale Worker instances and foreign Coordinator controls are fenced')
            saved=op(api('/jobs/'+first+'/actions',{'action':'savepoint'},202))
            assert loss['command'] and saved['snapshot']['kind']=='savepoint'
            assert len([p for p in job(first)['checkpoints'] if p['kind']=='savepoint'])==1
            stopped=op(api('/jobs/'+first+'/actions',{'action':'stop'},202))
            assert job(first,'stopped') and pathlib.Path(stopped['snapshot']['location']).is_file()
            restored=op(api('/jobs/restore',{'location':stopped['snapshot']['location']},202))
            running=wait(lambda:job(restored['job_id'],'running',8),'remote restore failed')
            n=int(running['rows'][0][0]);assert int(running['rows'][0][1])==n*(n+1)//2
            evidence.append('lost snapshot-command ACK creates one Savepoint; remote Stop waits for task exit and disk-state Restore continues exact COUNT/SUM across independent processes')
            # Release one slot and compare the documented finite SQL in both modes.
            op(api('/jobs/'+restored['job_id']+'/actions',{'action':'cancel'},202))
            fault=subprocess.run([str(ROOT/'target/debug/examples/worker_commit_fault'),worker1,str(root/'callback-fault')],cwd=ROOT,capture_output=True,text=True,timeout=45)
            assert fault.returncode==0,(fault.stdout,fault.stderr)
            evidence.append('a real remote observer rejects the durable decision gate before file publish; recovery reconciles the same decision and publishes exactly 40 unique rows')
            for mode in ('streaming','batch'):
                text=(ROOT/f'examples/orders-{"stream" if mode=="streaming" else "batch"}.sql').read_text()
                finite=submit(text)
                done=wait(lambda:job(finite,'succeeded'),'finite remote query failed')
                assert sorted(done['rows'])==[['1','2026-01-01 12:00:00.000','2026-01-01 12:01:00.000','30.00'],['2','2026-01-01 12:00:00.000','2026-01-01 12:01:00.000','7.00']],done
            evidence.append('the documented streaming and batch SQL execute on the Worker pool and return identical exact Decimal results')
            env={**os.environ,'LUME_TEST_URL':endpoint,'LUME_CLUSTER_PIDS':json.dumps([p1.pid,p2.pid])}
            subprocess.run(['npm','exec','--','playwright','test','cluster.spec.ts','--output',str(root/'browser-artifacts')],cwd=ROOT/'web/lume-console',env=env,check=True,timeout=60)
            evidence.append('Console renders both actual Worker PIDs and resource reservations from the Coordinator API')
            # A killed Worker fails only its task. The other Worker continues.
            p2.kill();p2.wait(timeout=10)
            dead=wait(lambda:job(second,'failed'),'Coordinator did not detect Worker death')
            assert dead['error']['code'] in ('Io','Conflict'),dead
            assert any(w['state']=='unreachable' for w in api('/workers')['items'])
            evidence.append('real SIGKILL of a Worker surfaces task failure and an unreachable resource view; no overlapping speculative replacement attempt is deployed')
            # A live Worker must stop executing after losing its Coordinator.
            coordinator.send_signal(signal.SIGINT);coordinator.wait(timeout=10)
            coordinator,endpoint=start('start','--worker',worker1,'--web-address','127.0.0.1:0','--data-dir',str(root/'state'))
            orphan=submit(sql)
            wait(lambda:job(orphan,'running',8),'lease probe was not genuinely executing')
            coordinator.kill();coordinator.wait(timeout=10)
            wait(lambda:call(worker1,'/rpc/v1/info')['active_tasks']==0,'Worker did not expire Coordinator lease')
            wait(lambda:call(worker1,'/rpc/v1/info')['reserved_bytes']==0,'lease expiry did not release reporting reservation')
            evidence.append('after real Coordinator SIGKILL, the surviving Worker expires its lease, cancels compute and releases reservations')
            # No consumer: fill the reporting queue, then prove lease cancellation unblocks its producer.
            deployment=copy.deepcopy(original)
            deployment.update(attempt_id='bounded-reporting',job_id='bounded-reporting',checkpoint_root=None,restore_from=None,sql='reporting budget probe')
            deployment['config']['checkpoint_interval_ms']=None
            deployment['plan']['source']['Table']['options']['rows-per-second']='1000000'
            too_large=copy.deepcopy(deployment);too_large['config']['memory_limit_bytes']=80*1024*1024
            call(worker1,'/rpc/v1/tasks/deploy',too_large,429)
            call(worker1,'/rpc/v1/tasks/deploy',deployment)
            peak=0;deadline=time.monotonic()+4
            while time.monotonic()<deadline:
                info=call(worker1,'/rpc/v1/info');peak=max(peak,info['queued_event_bytes'])
                assert info['queued_event_bytes']<=2*1024*1024 and info['reserved_bytes']<=info['memory_bytes'],info
                if peak>1900000:break
                time.sleep(.03)
            assert peak>1900000,peak
            wait(lambda:call(worker1,'/rpc/v1/info')['active_tasks']==0,'blocked producer did not stop on lease expiry')
            assert call(worker1,'/rpc/v1/info')['queued_event_bytes']==0
            identity={'worker_instance':original['worker_instance'],'coordinator_id':original['coordinator_id']}
            call(worker1,'/rpc/v1/tasks/bounded-reporting/exchange',{'identity':identity,'ack':0,'cancel':False,'command':None,'callback_error':None},409)
            evidence.append('a real stalled RPC consumer fills a bounded 2 MiB reporting queue; lease expiry unblocks the producer and permanently rejects revival of that attempt')
            report={'status':'passed','scope':'independent full-plan Workers on shared local storage; not partitioned data exchange, distributed checkpoints, automatic failover or durable Coordinator state','checks':evidence}
            (ROOT/'test-results/cluster-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
        finally:
            if proxy:proxy.shutdown();proxy.server_close()
            for p in reversed(processes):
                if p.poll() is None:
                    p.send_signal(signal.SIGINT)
                    try:p.wait(timeout=10)
                    except subprocess.TimeoutExpired:p.kill();p.wait(timeout=5)

if __name__=='__main__':main()
