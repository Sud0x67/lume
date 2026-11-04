"""Actual Coordinator loss with latest-start Kafka input and transactional output."""
import http.server,json,pathlib,select,signal,subprocess,threading,time,urllib.error,urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1];BIN=str(ROOT/'target/debug/lume')
def run(root,brokers,topic,produce,close_sessions=False):
    evidence=[]
    def call(url,path,body=None,status=200,method=None,key=None,instance=None):
        headers={'Content-Type':'application/json'}
        if key:headers['Idempotency-Key']=key
        if instance:headers['Lume-Instance-Id']=instance
        req=urllib.request.Request(url+path,data=None if body is None else json.dumps(body).encode(),headers=headers,method=method)
        try:
            with urllib.request.urlopen(req,timeout=15) as response:code,data=response.status,json.load(response)
        except urllib.error.HTTPError as error:code,data=error.code,json.load(error)
        assert code==status,(path,code,data);return data
    for layout in ('whole','pipeline'):
        for mode in ('initial','decision'):
            work=root/f'coordinator-{layout}-{mode}';work.mkdir();processes=[];servers=[];case={'armed':True,'gate':threading.Event(),'release':threading.Event(),'cut':None,'admissions':set()}
            input_topic=f'coordinator-in-{layout}-{mode}';output=f'coordinator-out-{layout}-{mode}';markers=f'coordinator-markers-{layout}-{mode}'
            topic(input_topic);topic(output);topic(markers,partitions=1,compact=True);produce(input_topic,2,-20,20)
            def start(*args,worker=False):
                handle=(work/f'process-{len(processes)}.log').open('w');p=subprocess.Popen([BIN,*args],cwd=ROOT,stdout=subprocess.PIPE,stderr=handle,text=True);handle.close();processes.append(p)
                assert select.select([p.stdout],[],[],20)[0],args;line=p.stdout.readline().strip();prefix='Lume Worker ' if worker else 'Lume Console ';assert line.startswith(prefix),(line,args);return p,line[len(prefix):]
            def stop(p,kill=False):
                if p.poll() is None:p.send_signal(signal.SIGKILL if kill else signal.SIGINT);p.wait(timeout=15)
            def wait(poll,message,seconds=50):
                until=time.monotonic()+seconds
                while time.monotonic()<until:
                    value=poll()
                    if value:return value
                    time.sleep(.025)
                raise AssertionError(message)
            class Proxy(http.server.BaseHTTPRequestHandler):
                def log_message(self,*_):pass
                def do_GET(self):self.forward()
                def do_POST(self):self.forward()
                def forward(self):
                    data=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None
                    try:
                        req=urllib.request.Request(self.server.upstream+self.path,data=data,headers={'Content-Type':'application/json'})
                        with urllib.request.urlopen(req,timeout=15) as response:code,raw=response.status,response.read()
                    except urllib.error.HTTPError as error:code,raw=error.code,error.read()
                    except (urllib.error.URLError,OSError) as error:code,raw=502,json.dumps({'code':'Io','message':str(error)}).encode()
                    if code==200 and self.path=='/rpc/v7/tasks/deploy':
                        body=json.loads(data);base=body['base'] if body['layout']=='whole' else body['stage']['base'];case['admissions'].add(base['attempt_id'])
                    if code==200 and case['armed'] and self.path.endswith('/exchange'):
                        reply=json.loads(raw)
                        for frame in reply.get('receipt',reply).get('events',[]):
                            event=frame['event'];payload=event.get('payload',{})
                            if event['type']=='decided' and isinstance(payload,dict) and payload.get('source_offset')==(0 if mode=='initial' else 20):
                                case['armed']=False;case['cut']=payload;case['gate'].set();case['release'].wait(25);self.connection.close();return
                    try:self.send_response(code);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw)
                    except OSError:pass
            try:
                origins=[]
                for _ in range(2 if layout=='pipeline' else 1):
                    _,upstream=start('worker','--rpc-address','127.0.0.1:0',worker=True);proxy=http.server.ThreadingHTTPServer(('127.0.0.1',0),Proxy);proxy.upstream=upstream;servers.append(proxy);threading.Thread(target=proxy.serve_forever,daemon=True).start();origins.append(f'http://127.0.0.1:{proxy.server_address[1]}')
                def coordinator(reboot=False):
                    args=['start','--durable-jobs','--restart-attempts','100' if reboot else '2','--restart-delay-ms','50','--web-address','127.0.0.1:0','--data-dir',str(work/'state')]
                    if layout=='pipeline':args+=['--pipeline']
                    for origin in origins:args+=['--worker',origin]
                    return start(*args)
                process,url=coordinator();api=lambda path,body=None,status=200:call(url,'/api/v1'+path,body,status)
                def submit(sql):
                    session=api('/sql/sessions',{})['id'];origin=api('/cluster')['instance_id']
                    receipt=call(url,'/api/v1/sql/sessions/'+session+'/statements',{'sql':sql},202,key='original',instance=origin);assert not receipt.get('error'),receipt
                    if close_sessions:
                        closed=call(url,'/api/v1/sql/sessions/'+session,method='DELETE',instance=origin);assert closed['state']=='closed' and closed['tables']==[]
                        if 'INSERT INTO output' in sql:case['closed_sql']=(session,origin,sql,receipt)
                    return receipt['job_ids'][0]
                def job_when(job,predicate):
                    def poll():
                        result=api('/jobs/'+job);assert result['state']!='failed',result;return result if predicate(result) else None
                    return wait(poll,'Kafka durable job did not reach condition: '+job)
                sql=f"SET 'execution.checkpointing.interval'='100 ms';CREATE TABLE events(id BIGINT) WITH ('connector'='kafka','topic'='{input_topic}','properties.bootstrap.servers'='{brokers}','format'='json','scan.startup.mode'='latest-offset');CREATE TABLE output(id BIGINT) WITH ('connector'='kafka','topic'='{output}','properties.bootstrap.servers'='{brokers}','format'='json','sink.delivery-guarantee'='exactly-once','sink.transactional-id-prefix'='lume-coordinator-{layout}-{mode}','lume.kafka.commit-marker-topic'='{markers}');INSERT INTO output SELECT id FROM events"
                job=submit(sql)
                if mode=='decision':job_when(job,lambda j:bool(j['checkpoints']));produce(input_topic,2,1,20)
                assert case['gate'].wait(25),(layout,mode,'commit cut not reached')
                cut=json.loads(json.loads(pathlib.Path(case['cut']['location']).read_text())['payload']);partitions=cut['state']['source']['kafka']['partitions'];expected_offset=10 if mode=='initial' else 20
                assert len(partitions)==2 and all(p['next_offset']==expected_offset for p in partitions),partitions
                stop(process,kill=True);case['release'].set()
                produce(input_topic,2,1 if mode=='initial' else 21,20)
                process,url=coordinator(True)
                if close_sessions:
                    sid,origin,text,receipt=case['closed_sql'];closed=api('/sql/sessions/'+sid);assert closed['state']=='closed' and closed['tables']==[]
                    replay=call(url,'/api/v1/sql/sessions/'+sid+'/statements',{'sql':text},202,key='original',instance=origin);assert replay['id']==receipt['id'] and replay['job_ids']==[job]
                resumed=job_when(job,lambda j:j['restart_count']==1 and j['restarts'][0]['ready_at'] is not None)
                assert resumed['restart_policy']['attempts']==2,resumed
                if mode=='initial':job_when(job,lambda j:int(j['metrics']['input_rows'])==20);produce(input_topic,2,21,20)
                job_when(job,lambda j:any(p['source_offset']=='40' for p in j['checkpoints']))
                api('/jobs/'+job+'/actions',{'action':'stop'},202);stopped=job_when(job,lambda j:j['state']=='stopped');assert stopped['metrics']['input_rows']=='40',stopped
                before=len(case['admissions']);stop(process,kill=True);process,url=coordinator(True);assert api('/jobs/'+job)['state']=='stopped' and len(case['admissions'])==before
                read=f"SET 'execution.runtime-mode'='batch';CREATE TABLE result(id BIGINT) WITH ('connector'='kafka','topic'='{output}','properties.bootstrap.servers'='{brokers}','format'='json','scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset','properties.isolation.level'='read_committed');SELECT id FROM result ORDER BY id"
                result=job_when(submit(read),lambda j:j['state']=='succeeded');assert result['rows']==[[str(n)] for n in range(1,41)],result
                evidence.append(f'{layout} durable Coordinator {mode}: actual SIGKILL, original latest offsets pinned at 10 per partition, same Job and original two-restart budget; input during downtime retained, transactional output exactly 40 unique read_committed rows, stopped history reboot deploys nothing')
                if close_sessions:evidence[-1]+='; SQL session closed before fault, Catalog absent after restart, exact original SQL/key/instance replays the same admitted job'
                print('Kafka durable Coordinator',layout,mode,'passed',flush=True)
            finally:
                for p in reversed(processes):
                    try:stop(p)
                    except subprocess.TimeoutExpired:p.kill();p.wait(timeout=5)
                for server in servers:server.shutdown();server.server_close()
    return evidence
