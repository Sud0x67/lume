"""Two bounded Kafka inputs and transactional CPF7 recovery on actual Workers."""
import http.server
import json
import pathlib
import select
import shutil
import signal
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1]
BIN=str(ROOT/'target/debug/lume')


def run(root,brokers,topic,produce,stages=False,parallelism=1,broadcast=False,parallel_distinct=False):
    evidence=[]
    prefix="parallel-distinct" if parallel_distinct else "shared-cte"
    protocol=17 if parallel_distinct else 16
    derived=20 if parallel_distinct else 40
    def call(base,path,body=None,expected=200):
        request=urllib.request.Request(base+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
        try:
            with urllib.request.urlopen(request,timeout=15) as response:code,value=response.status,json.load(response)
        except urllib.error.HTTPError as error:code,value=error.code,json.load(error)
        assert code==expected,(path,code,value)
        return value
    for mode in ('normal','decision','committed'):
        work=root/(prefix+'-'+mode);work.mkdir()
        left,right,output,markers=[f'{prefix}-{mode}-{s}' for s in ('left','right','output','markers')]
        for name in (left,output):topic(name)
        topic(markers,partitions=1,compact=True)
        produce(left,2,1,20)
        processes=[];servers=[];deployments=[];injected=threading.Event();injection_lock=threading.Lock()
        def start(*args,worker=False):
            log=(work/f'process-{len(processes)}.log').open('w')
            process=subprocess.Popen([BIN,*args],cwd=ROOT,stdout=subprocess.PIPE,stderr=log,text=True)
            log.close();processes.append(process)
            assert select.select([process.stdout],[],[],20)[0],args
            line=process.stdout.readline().strip();prefix='Lume Worker ' if worker else 'Lume Console '
            assert line.startswith(prefix),(args,line,process.poll())
            return process,line.removeprefix(prefix)
        class Proxy(http.server.BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def do_GET(self):self.forward()
            def do_POST(self):self.forward()
            def forward(self):
                data=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None
                if self.path=='/rpc/v11/tasks/deploy':deployments.append(json.loads(data))
                if self.path==f'/rpc/v{protocol}/tasks/deploy':
                    body=json.loads(data);deployments.append(body['base'])
                    if parallel_distinct:assert body['profile']==6
                    action=body['action']
                    if stages and mode=='normal' and isinstance(action,dict) and action.get('execute',{}).get('stage')==7 and not injected.is_set():
                        injected.set();parent=action['execute']['inputs'][0];base=body['base']
                        folder=pathlib.Path(base['checkpoint_root'])/base['job_id']/'relations'/f'stage-{parent["stage"]}-{parent["attempt"]}'
                        sealed=json.loads(json.loads((folder/'sealed.json').read_text())['payload'])
                        if stages:
                            (folder/sealed['data']['table']['file']).write_bytes(b'corrupt')
                            while sealed['inputs']:
                                parent=sealed['inputs'][0];folder=folder.parent/f'stage-{parent["stage"]}-{parent["attempt"]}'
                                sealed=json.loads(json.loads((folder/'sealed.json').read_text())['payload'])
                            (folder/sealed['data']['table']['file']).write_bytes(b'corrupt')
                        else:
                            (folder/sealed['file']['file']).write_bytes(b'corrupt')
                        produce(left,2,101,10)
                request=urllib.request.Request(self.server.upstream+self.path,data=data,headers={'Content-Type':'application/json'})
                try:
                    with urllib.request.urlopen(request,timeout=15) as response:code,raw=response.status,response.read()
                except urllib.error.HTTPError as error:code,raw=error.code,error.read()
                except (urllib.error.URLError,OSError) as error:code,raw=502,json.dumps({'code':'Io','message':str(error)}).encode()
                if code==200 and mode!='normal' and self.path.endswith('/exchange'):
                    response=json.loads(raw);events=response.get('receipt',response).get('events',[])
                    kind='decided' if mode=='decision' else 'committed'
                    with injection_lock:
                        if not injected.is_set() and any(e['event']['type']==kind for e in events):
                            self.server.worker.kill();self.server.worker.wait(timeout=5);injected.set()
                            try:self.connection.shutdown(socket.SHUT_RDWR)
                            except OSError:pass
                            self.connection.close();return
                self.send_response(code);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(raw)));self.end_headers()
                try:self.wfile.write(raw)
                except (BrokenPipeError,ConnectionResetError):pass
        try:
            victim,origin=start('worker','--rpc-address','127.0.0.1:0',worker=True)
            proxy=http.server.ThreadingHTTPServer(('127.0.0.1',0),Proxy);proxy.upstream=origin;proxy.worker=victim;servers.append(proxy)
            threading.Thread(target=proxy.serve_forever,daemon=True).start()
            url=f'http://127.0.0.1:{proxy.server_address[1]}'
            coordinator,endpoint=start('start',*(['--batch-stages',*(['--batch-broadcast'] if broadcast else [])] if stages else []),'--worker',url,'--web-address','127.0.0.1:0','--data-dir',str(work/'coordinator'))
            def api(path,body=None,expected=200):return call(endpoint,'/api/v1'+path,body,expected)
            def submit(sql):
                session=api('/sql/sessions',{})['id'];receipt=api('/sql/sessions/'+session+'/statements',{'sql':sql},202)
                assert not receipt.get('error') and len(receipt.get('job_ids',[]))==1,receipt
                return receipt['job_ids'][0]
            def finished(id,state='succeeded'):
                until=time.monotonic()+60
                while time.monotonic()<until:
                    value=api('/jobs/'+id)
                    assert state=='failed' or value['state']!='failed',value
                    if value['state']==state:return value
                    time.sleep(.025)
                raise AssertionError((mode,'terminal state not observed',id,value))
            def source(name,table):return f"CREATE TABLE {table}(id BIGINT) WITH ('connector'='kafka','topic'='{name}','properties.bootstrap.servers'='{brokers}','format'='json','scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset','properties.isolation.level'='read_committed');"
            sink=f"CREATE TABLE o(id BIGINT) WITH ('connector'='kafka','topic'='{output}','properties.bootstrap.servers'='{brokers}','format'='json','sink.delivery-guarantee'='exactly-once','sink.transactional-id-prefix'='lume-{mode}-cte','lume.kafka.commit-marker-topic'='{markers}');"
            sql="SET 'execution.runtime-mode'='batch';"+(f"SET 'parallelism.default'='{parallelism}';" if parallelism>1 else "")+source(left,'l')+sink+"INSERT INTO o WITH c AS (SELECT id FROM l) SELECT id FROM c UNION ALL SELECT id FROM c"
            if parallel_distinct:sql=sql.replace('UNION ALL','UNION')
            id=submit(sql);first=finished(id,'succeeded' if mode=='normal' else 'failed')
            assert first['placement']['process_id']==victim.pid,first
            if mode!='normal':assert injected.is_set() and victim.poll() is not None
            deployed=deployments[0]
            location=pathlib.Path(deployed['checkpoint_root'])/deployed['job_id']/'checkpoint-00000000000000000001.json'
            payload=json.loads(json.loads(location.read_text())['payload'])
            assert payload['version']==8 and payload['terminal'],payload
            assert payload['config']['parallelism']==parallelism,payload['config']
            if parallel_distinct:
                reducers=[s for s in first['relational_stages'] if s['label']=='Partition Distinct']
                assert len(reducers)==4 and all(s['phase']=='completed' for s in reducers),first
            cut=payload['relation_cut'];assert cut['version']==3 and cut['rows']==derived and cut['input_rows']==20,cut
            assert [s['state']['offset'] for s in cut['inputs']]==[20],cut
            assert {s['state']['kafka']['topic'] for s in cut['inputs']}=={left},cut
            assert all(len(s['state']['kafka']['partitions'])==2 for s in cut['inputs']),cut
            # Later records cannot move any of the recorded per-input boundaries.
            produce(left,2,31,10)
            coordinator.send_signal(signal.SIGINT);coordinator.wait(timeout=10)
            shutil.rmtree(location.parent/'relations')
            replacement,new_origin=start('worker','--rpc-address','127.0.0.1:0',worker=True)
            coordinator,endpoint=start('start',*(['--batch-stages'] if stages else []),'--worker',new_origin,'--web-address','127.0.0.1:0','--data-dir',str(work/'recovered'))
            for _ in range(2):
                restored=api('/jobs/restore',{'location':str(location)},202)['job_ids'][0]
                replay=finished(restored)
                assert replay['joins']==[] and replay['metrics']['input_rows']=='20' and replay['metrics']['output_rows']==str(derived),replay
                point=replay['checkpoints'][-1];assert point['source_offset']=='20' and len(point['source_partitions'])==2,point
                assert len({p['source'] for p in point['source_partitions']})==1,point
                assert replay['placement']['process_id']==replacement.pid,replay
            read="SET 'execution.runtime-mode'='batch';"+source(output,'result')+'SELECT id FROM result ORDER BY id'
            result=finished(submit(read));assert result['rows']==[[str(n)] for n in range(1,21) for _ in range(1 if parallel_distinct else 2)],result
            until=time.monotonic()+10
            while time.monotonic()<until:
                info=call(new_origin,'/rpc/v1/info')
                if info['active_tasks']==0 and int(info['reserved_bytes'])==0:break
                time.sleep(.025)
            assert info['active_tasks']==0 and int(info['reserved_bytes'])==0,info
            if parallel_distinct:
                evidence.append(f'real v17 parallel DISTINCT ({mode}): four private reducers, corrupt shared producer recomputation with frozen Kafka stops or actual Worker SIGKILL at final decision/commit; CPF8 retains one 20-row/two-partition cut and 20 unique derived rows; fresh Worker/Coordinator replays twice without private artifacts, ignores later records, and read_committed contains ids 1..20 exactly once')
            else:
                evidence.append(f'real v16 shared CTE ({mode}): '+('corrupt common producer and consumer recomputed with original Kafka stops' if mode=='normal' else f'actual Worker SIGKILL at {mode} gate')+'; CPF8 retains one 20-row/two-partition cut and 40 derived rows; fresh Worker/Coordinator replays twice without private artifacts, ignores later records, and read_committed contains ids 1..20 exactly twice (UNION ALL multiplicity), with no duplicate transaction publication')
        finally:
            for process in reversed(processes):
                if process.poll() is None:process.send_signal(signal.SIGINT);process.wait(timeout=10)
            for server in servers:server.shutdown();server.server_close()
    return evidence
