#!/usr/bin/env python3
"""Real v11 Worker Join deployment, loss/replay, paths, capabilities and recovery."""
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
    processes=[];proxies=[];captured=[];checks=[]
    with tempfile.TemporaryDirectory(prefix='lume-worker-join-') as directory:
        root=pathlib.Path(directory)
        def call(base,path,body=None,expected=200):
            request=urllib.request.Request(base+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
            try:
                with urllib.request.urlopen(request,timeout=10) as response:status,data=response.status,response.read()
            except urllib.error.HTTPError as error:status,data=error.code,error.read()
            try:value=json.loads(data)
            except ValueError:value={'body':data.decode(errors='replace')}
            if expected is not None:assert status==expected,(path,status,value)
            return value if expected is not None else (status,value)
        def start(*args,cwd=ROOT,prefix='Lume Console '):
            process=subprocess.Popen([BIN,*args],cwd=cwd,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
            processes.append(process)
            assert select.select([process.stdout],[],[],20)[0],args
            line=process.stdout.readline().strip();assert line.startswith(prefix),(args,line,process.poll())
            return process,line.removeprefix(prefix)
        def wait(poll,timeout=30):
            until=time.monotonic()+timeout
            while time.monotonic()<until:
                value=poll()
                if value:return value
                time.sleep(.02)
            raise AssertionError('condition not observed before deadline')
        def proxy(worker,legacy=False,no_computed=False,lose_deploy=False):
            control={'lost':False,'block_control':False}
            class Forward(http.server.BaseHTTPRequestHandler):
                def log_message(self,*args):pass
                def do_GET(self):self.forward()
                def do_POST(self):self.forward()
                def forward(self):
                    data=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None
                    if legacy and self.path.startswith('/rpc/v11/'):
                        self.send_response(404);self.end_headers();return
                    if control['block_control'] and self.path.endswith('/exchange'):
                        self.send_response(503);self.end_headers();return
                    if self.path=='/rpc/v11/tasks/deploy':captured.append(json.loads(data))
                    request=urllib.request.Request(worker+self.path,data=data,headers={'Content-Type':'application/json'})
                    try:
                        with urllib.request.urlopen(request,timeout=10) as response:status,output=response.status,response.read()
                    except urllib.error.HTTPError as error:status,output=error.code,error.read()
                    if self.path=='/rpc/v5/info' and no_computed:
                        value=json.loads(output);value['computed_columns']=False;output=json.dumps(value).encode()
                    if self.path=='/rpc/v11/tasks/deploy' and status==200 and lose_deploy and not control['lost']:
                        control['lost']=True;self.connection.shutdown(socket.SHUT_RDWR);self.connection.close();return
                    self.send_response(status);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(output)));self.end_headers();self.wfile.write(output)
            server=http.server.ThreadingHTTPServer(('127.0.0.1',0),Forward);proxies.append(server)
            threading.Thread(target=server.serve_forever,daemon=True).start()
            return f'http://127.0.0.1:{server.server_address[1]}',control
        try:
            for name in ('w1','w2','coordinator','restarted'):(root/name).mkdir()
            p1,w1=start('worker','--rpc-address','127.0.0.1:0',cwd=root/'w1',prefix='Lume Worker ')
            p2,w2=start('worker','--rpc-address','127.0.0.1:0',cwd=root/'w2',prefix='Lume Worker ')
            legacy,_=proxy(w1,legacy=True);modern,loss=proxy(w2,lose_deploy=True)
            def coordinator(cwd):return start('start','--worker',legacy,'--worker',modern,'--web-address','127.0.0.1:0','--data-dir',str(root/'state'),cwd=cwd)
            coordinator_process,endpoint=coordinator(root/'coordinator')
            def api(path,body=None,expected=200):return call(endpoint,'/api/v1'+path,body,expected)
            def submit(sql):
                session=api('/sql/sessions',{})['id']
                receipt=api('/sql/sessions/'+session+'/statements',{'sql':sql},202)
                assert not receipt.get('error') and len(receipt.get('job_ids',[]))==1,receipt
                return receipt['job_ids'][0]
            def job(job_id,state='succeeded'):
                value=api('/jobs/'+job_id)
                assert state=='failed' or value['state']!='failed',value
                return value if value['state']==state else None
            def operation(body):
                def finished():
                    value=api('/operations/'+body['id'])
                    if value['state'] in ('accepted','running'):return None
                    assert value['state']=='succeeded',value
                    return value
                return wait(finished)
            def idle(worker):
                value=call(worker,'/rpc/v1/info')
                return value if value['active_tasks']==0 and int(value['reserved_bytes'])==0 else None
            sql="SET 'execution.runtime-mode'='batch';SELECT a.k,CAST('12345678901234567890.12' AS DECIMAL(38,2)) AS d,b.v FROM (VALUES (1),(2)) AS a(k) FULL JOIN (VALUES (1,'x'),(3,'y')) AS b(k,v) ON a.k=b.k ORDER BY a.k,b.v"
            first=submit(sql);done=wait(lambda:job(first))
            assert done['placement']['process_id']==p2.pid and done['placement']['process_id']!=coordinator_process.pid,done
            assert done['metrics']['input_rows']=='4' and done['metrics']['output_rows']=='3',done
            assert all(n['worker_pid']==p2.pid for n in done['graph']['nodes']),done
            assert done['joins'][0]['algorithm']=='hash' and done['joins'][0]['phase']=='completed',done
            assert len(captured)==2 and captured[0]==captured[1] and loss['lost']
            assert call(w1,'/rpc/v1/info')['admitted_tasks']==0
            assert call(w2,'/rpc/v1/info')['admitted_tasks']==1
            wait(lambda:idle(w2))
            checks.append('mixed pool selects only the capable Worker; lost v11 deployment response replays one attempt and preserves exact wide Decimal rows, graph PID and Join resources')
            original=copy.deepcopy(captured[0]);before=call(w2,'/rpc/v1/info')['admitted_tasks']
            for index,kind in enumerate(('version','mode','schema','predicate','parallelism','memory','retention','stale-instance')):
                bad=copy.deepcopy(original);bad['attempt_id']=f'bad-{index}'
                if kind=='version':bad['version']=12
                elif kind=='mode':bad['config']['mode']='Streaming'
                elif kind=='schema':bad['plan']['input']['schema']=[]
                elif kind=='predicate':
                    # The concrete JSON expression shape is observed from a typed literal in the plan.
                    bad['plan']['input']['kind']['join']['condition']=bad['plan']['kernel']['projection'][1]['expr']
                elif kind=='parallelism':bad['config']['parallelism']=2
                elif kind=='memory':bad['config']['memory_limit_bytes']=1024*1024
                elif kind=='retention':bad['checkpoint_retain']=0
                else:bad['worker_instance']='old-instance'
                status,value=call(w2,'/rpc/v11/tasks/deploy',bad,expected=None)
                assert 400<=status<500,(kind,status,value)
                assert call(w2,'/rpc/v1/info')['admitted_tasks']==before,(kind,value)
            status,_=call(w2,'/rpc/v1/tasks/deploy',original,expected=None);assert 400<=status<500
            foreign={'worker_instance':original['worker_instance'],'coordinator_id':'foreign'}
            call(w2,'/rpc/v11/tasks/'+original['attempt_id']+'/resources',foreign,409)
            checks.append('v11 rejects future versions, wrong mode/schema/predicate/config/identity before admission; frozen v1 rejects the full relational plan and resource ownership remains fenced')
            left=root/'coordinator/left.jsonl';right=root/'coordinator/right.jsonl'
            left.write_text('{"k":1}\n{"k":2}\n');right.write_text('{"k":1}\n{"k":3}\n')
            file_sql="SET 'execution.runtime-mode'='batch';CREATE TABLE l(k INT,v AS k+1) WITH ('connector'='filesystem','path'='left.jsonl','format'='json');CREATE TABLE r(k INT) WITH ('connector'='filesystem','path'='right.jsonl','format'='json');SELECT l.v,r.k FROM l JOIN (SELECT k FROM r) AS r ON l.v=r.k"
            file_job=submit(file_sql);files=wait(lambda:job(file_job));assert files['rows']==[['3','3']],files
            last=captured[-1]
            def paths(plan):
                if 'wire_version' not in plan:
                    source=plan['source']
                    return [source['Table']['options']['path']] if 'Table' in source else []
                def visit(node):
                    kind=node['kind']
                    if 'kernel' in kind:return paths(kind['kernel']['plan'])
                    return visit(kind['join']['left'])+visit(kind['join']['right'])
                return visit(plan['input'])
            assert paths(last['plan'])==[str(left),str(right)],last
            checks.append('all nested file paths resolve against the Coordinator directory; computed Source capability and results survive a Worker with a different cwd')
            no_cap,_=proxy(w1,no_computed=True)
            _,restricted=start('start','--worker',no_cap,'--web-address','127.0.0.1:0','--data-dir',str(root/'restricted'))
            sess=call(restricted,'/api/v1/sql/sessions',{})['id']
            code,rejected=call(restricted,'/api/v1/sql/sessions/'+sess+'/statements',{'sql':file_sql},None)
            assert code==422 and not rejected['job_ids'] and rejected.get('error',rejected)['code']=='UnsupportedFeature',rejected
            assert call(w1,'/rpc/v1/info')['admitted_tasks']==0
            checks.append('computed-column requirements recurse through nested relational leaves and reject missing capabilities before Job/Worker admission')
            # Real gated decision failure, with sources deleted before two remote replays.
            fault=subprocess.run([str(ROOT/'target/debug/examples/worker_join_fault'),w2,str(root/'fault')],cwd=ROOT,capture_output=True,text=True,timeout=45)
            assert fault.returncode==0,(fault.stdout,fault.stderr)
            checks.append('remote CPF6 decision callback failure cannot publish; deleting both inputs then replaying twice publishes exactly one file with three exact Decimal rows')
            # Terminal recovery is independent of both source files and Coordinator memory.
            location=files['checkpoints'][-1]['location'];left.unlink();right.unlink()
            wait(lambda:idle(w1));wait(lambda:idle(w2))
            coordinator_process.send_signal(signal.SIGINT);coordinator_process.wait(timeout=10)
            coordinator_process,endpoint=coordinator(root/'restarted')
            restored=operation(api('/jobs/restore',{'location':location},202))
            replay=wait(lambda:job(restored['job_id']));assert replay['rows']==files['rows'] and replay['joins']==[] and [n['label'] for n in replay['graph']['nodes']]==['Finalize'],replay
            checks.append('fresh Coordinator from a different cwd reads a v11 descriptor and replays Final without sources or fake Join recomputation')
            # A long private Source must remain cancellable and publish no root rows.
            slow="SET 'execution.runtime-mode'='batch';CREATE TABLE s(k BIGINT) WITH ('connector'='datagen','number-of-rows'='100000','rows-per-second'='40');SELECT COUNT(*) FROM s CROSS JOIN (VALUES (1)) AS b(k)"
            slow_id=submit(slow);wait(lambda:job(slow_id,'running'))
            operation(api('/jobs/'+slow_id+'/actions',{'action':'cancel'},202));cancelled=wait(lambda:job(slow_id,'cancelled'))
            assert cancelled['checkpoints']==[] and cancelled['rows']==[],cancelled
            wait(lambda:idle(w2))
            checks.append('Cancel interrupts private relational materialization, emits no partial user rows or Final and releases Worker reservations')
            # Resource polls cannot substitute for the control owner lease.
            lease_id=submit(slow);wait(lambda:job(lease_id,'running'))
            request=captured[-1];identity={'worker_instance':request['worker_instance'],'coordinator_id':request['coordinator_id']}
            loss['block_control']=True
            until=time.monotonic()+9
            while time.monotonic()<until:
                call(w2,'/rpc/v11/tasks/'+request['attempt_id']+'/resources',identity)
                if call(w2,'/rpc/v1/info')['active_tasks']==0:break
                time.sleep(.1)
            assert call(w2,'/rpc/v1/info')['active_tasks']==0
            failed=wait(lambda:job(lease_id,'failed'));assert failed['error']['code']=='Io',failed
            loss['block_control']=False;wait(lambda:idle(w2))
            checks.append('readonly Join resource polling does not renew the control lease; control loss terminates the actual kernel and releases bytes')
            # Reuse the real Console test with an actual Worker expectation.
            env={**os.environ,'LUME_TEST_URL':endpoint,'LUME_JOIN_WORKER_PID':str(p2.pid)}
            subprocess.run(['npm','exec','--','playwright','test','join.spec.ts','--output',str(root/'browser-artifacts')],cwd=ROOT/'web/lume-console',env=env,check=True,timeout=60)
            checks.append('real Console runs and restores a Join on the selected Worker, draws both edges and displays actual PID and operator counters')
            final=[wait(lambda w=w:idle(w)) for w in (w1,w2)]
            report={'status':'passed','checks':checks,'worker_pids':[p1.pid,p2.pid],'workers':final}
            (ROOT/'test-results/worker-join-acceptance.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
            print(f'{len(checks)} real Worker Join checks passed',flush=True)
        finally:
            for process in reversed(processes):
                if process.poll() is None:process.send_signal(signal.SIGINT);process.wait(timeout=10)
            for server in proxies:server.shutdown();server.server_close()


if __name__=='__main__':main()
