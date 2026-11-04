#!/usr/bin/env python3
"""A SQL job spans two real Workers; Arrow stays off the Coordinator data path."""
import copy,hashlib,http.server,json,os,pathlib,select,signal,socket,subprocess,tempfile,threading,time,urllib.request,urllib.error
ROOT=pathlib.Path(__file__).resolve().parents[1]
BIN=str(ROOT/'target/debug/lume')

def main():
    with tempfile.TemporaryDirectory(prefix='lume-pipeline-') as directory:
        root=pathlib.Path(directory);processes=[];proxies=[];deployments=[];packets=[];evidence=[]
        mode={'drop':True,'dropped':False,'delay':0,'corrupt':False,'corrupted':False}
        def call(base,path,body=None,expected=200,raw=False):
            req=urllib.request.Request(base+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
            try:
                with urllib.request.urlopen(req,timeout=12) as r:status,data=r.status,r.read()
            except urllib.error.HTTPError as e:status,data=e.code,e.read()
            value=data if raw else json.loads(data)
            assert status==expected,(path,status,value)
            return value
        def start(*args,prefix='Lume Console '):
            p=subprocess.Popen([BIN,*args],cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True);processes.append(p)
            assert select.select([p.stdout],[],[],20)[0],('startup timed out',args)
            first=p.stdout.readline().strip();assert first.startswith(prefix),(args,first,p.poll())
            return p,first[len(prefix):]
        def stop(p,kill=False):
            if p.poll() is None:
                p.send_signal(signal.SIGKILL if kill else signal.SIGINT)
                try:p.wait(timeout=10)
                except subprocess.TimeoutExpired:p.kill();p.wait(timeout=5);raise AssertionError('process failed to stop')
        def wait(poll,message,timeout=35):
            until=time.monotonic()+timeout
            while time.monotonic()<until:
                result=poll()
                if result:return result
                time.sleep(.03)
            raise AssertionError(message)
        class Proxy(http.server.BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def do_GET(self):self.forward()
            def do_POST(self):self.forward()
            def forward(self):
                data=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None
                body=json.loads(data) if data is not None else None
                if self.path=='/rpc/v2/tasks/deploy':deployments.append((self.server.index,copy.deepcopy(body)))
                req=urllib.request.Request(self.server.upstream+self.path,data=data,headers={'Content-Type':'application/json'})
                try:
                    with urllib.request.urlopen(req,timeout=10) as r:status,output,content_type=r.status,r.read(),r.headers.get('content-type','application/json')
                except urllib.error.HTTPError as e:status,output,content_type=e.code,e.read(),'application/json'
                except (urllib.error.URLError,OSError) as e:status,output,content_type=502,json.dumps({'code':'Io','message':str(e)}).encode(),'application/json'
                if status==200 and self.path.endswith('/pull'):
                    size=int.from_bytes(output[:4],'little');packet=json.loads(output[4:4+size]);payload=output[4+size:]
                    packets.append({'index':self.server.index,'binding':packet['binding'],'sequence':packet['sequence'],'kind':packet['kind'],'batch_last':packet['batch_last'],'sha256':packet['sha256'],'ack':body['ack'],'bytes':len(output)})
                    if packet['kind']=='data':
                        if mode['drop'] and not mode['dropped']:
                            mode['dropped']=True;self.connection.shutdown(socket.SHUT_RDWR);self.connection.close();return
                        if mode['corrupt']:
                            mode['corrupt']=False;mode['corrupted']=True
                            altered=bytearray(payload);altered[4:8]=(4*1024*1024).to_bytes(4,'little')
                            packet['sha256']=hashlib.sha256(altered).hexdigest();header=json.dumps(packet).encode();output=len(header).to_bytes(4,'little')+header+altered
                        if mode['delay']:time.sleep(mode['delay'])
                try:
                    self.send_response(status);self.send_header('content-type',content_type);self.send_header('content-length',str(len(output)));self.end_headers();self.wfile.write(output)
                except OSError:pass
        try:
            workers=[];urls=[]
            for index in range(2):
                p,url=start('worker','--rpc-address','127.0.0.1:0','--slots','1','--memory-bytes','83886080',prefix='Lume Worker ');workers.append(p);urls.append(url)
                proxy=http.server.ThreadingHTTPServer(('127.0.0.1',0),Proxy);proxy.index=index;proxy.upstream=url;proxies.append(proxy);threading.Thread(target=proxy.serve_forever,daemon=True).start()
            origins=[f'http://127.0.0.1:{p.server_address[1]}' for p in proxies]
            def coordinator():return start('start','--pipeline','--pipeline-version','2','--worker',origins[0],'--worker',origins[1],'--web-address','127.0.0.1:0','--data-dir',str(root/'state'))
            process,endpoint=coordinator()
            def api(path,body=None,expected=200):return call(endpoint,'/api/v1'+path,body,expected)
            def submit(sql,expected=202):
                session=api('/sql/sessions',{})['id'];receipt=api('/sql/sessions/'+session+'/statements',{'sql':sql},expected)
                if expected==202:assert len(receipt['job_ids'])==1,receipt;return receipt['job_ids'][0]
                return receipt
            def job(id,state=None,rows=0):
                j=api('/jobs/'+id)
                assert state in ('failed','cancelled') or j['state']!='failed',j
                return j if (not state or j['state']==state) and int(j['metrics']['input_rows'])>=rows else None
            def finish(id,state='succeeded'):return wait(lambda:job(id,state),'job did not finish: '+id)
            def cancel(id):
                operation=api('/jobs/'+id+'/actions',{'action':'cancel'},202)
                result=wait(lambda: (x if (x:=api('/operations/'+operation['id']))['state'] not in ('accepted','running') else None),'cancel operation did not finish')
                assert result['state']=='succeeded',result
                return finish(id,'cancelled')
            def free():
                wait(lambda:all(call(u,'/rpc/v1/info')['active_tasks']==0 and call(u,'/rpc/v1/info')['reserved_bytes']==0 for u in urls),'Workers retained active tasks or buffers')
            assert api('/cluster')['capabilities']['distributed'] and not api('/cluster')['capabilities']['checkpoint']
            done=finish(submit('SELECT 1 AS v'))
            assert done['rows']==[['1']] and {p['process_id'] for p in done['placements']}=={p.pid for p in workers}
            assert mode['dropped']
            data=[p for p in packets if p['binding']['job_id']==done['id'] and p['kind']=='data'];assert len(data)>=2 and data[0]['sequence']==data[1]['sequence'] and data[0]['sha256']==data[1]['sha256']
            assert any(n['label']=='Arrow Exchange' for n in done['graph']['nodes'])
            empty=finish(submit('SELECT 1 AS v LIMIT 0'));assert empty['rows']==[] and len(empty['checkpoints'])==1,empty
            evidence.append('one SQL job executes Source and Compute in distinct Worker PIDs; an actual lost Arrow response replays the same frame and preserves the singleton row exactly once')
            for suffix in ('stream','batch'):
                result=finish(submit((ROOT/f'examples/orders-{suffix}.sql').read_text()))
                assert sorted(result['rows'])==[['1','2026-01-01 12:00:00.000','2026-01-01 12:01:00.000','30.00'],['2','2026-01-01 12:00:00.000','2026-01-01 12:01:00.000','7.00']],result
            evidence.append('the unchanged documented streaming and batch window SQL traverse Worker-to-Worker Arrow and return exact matching Decimal results')
            records=root/'wide.jsonl';n=2048
            with records.open('w') as f:
                for id in range(1,n+1):f.write(json.dumps({'id':id,'payload':'中🌊'*700,'ts':'2026-01-01 00:00:20' if id<=1024 else '2026-01-01 00:00:01'},ensure_ascii=False)+'\n')
            ddl=f"CREATE TABLE events(id BIGINT,payload STRING,ts TIMESTAMP(3),WATERMARK FOR ts AS ts - INTERVAL '0' SECOND) WITH ('connector'='filesystem','path'='{records}','format'='json'); "
            # Mix event-time order inside ONE original Source batch. Splitting must
            # not turn the latter half of that batch into late data.
            mixed=root/'mixed.jsonl'
            with mixed.open('w') as f:
                for id in range(1024):f.write(json.dumps({'id':id,'payload':'x'*6000,'ts':'2026-01-01 00:00:20' if id<512 else '2026-01-01 00:00:01'})+'\n')
            window_sql=ddl.replace(str(records),str(mixed))+"SELECT window_start,window_end,COUNT(*) AS n FROM TABLE(TUMBLE(TABLE events,DESCRIPTOR(ts),INTERVAL '10' SECOND)) GROUP BY window_start,window_end"
            results=[]
            for mode_name in ('streaming','batch'):
                result=finish(submit(f"SET 'execution.runtime-mode'='{mode_name}';"+window_sql));results.append(sorted(result['rows']))
                assert result['metrics']['late_rows']=='0',result
                assert int(result['exchanges'][0]['produced_frames'])>3
            assert results==[[['2026-01-01 00:00:00.000','2026-01-01 00:00:10.000','512'],['2026-01-01 00:00:20.000','2026-01-01 00:00:30.000','512']]]*2,results
            assert any(not p['batch_last'] for p in packets)
            evidence.append('large Arrow batches really split; out-of-order timestamps within the original batch keep zero late drops and the same two 512-row windows in streaming and batch')
            mode['delay']=.08
            result=finish(submit(ddl+'SELECT COUNT(*) AS n,SUM(id) AS total,COUNT(DISTINCT id) AS unique_ids FROM events'))
            assert result['rows']==[[str(n),str(n*(n+1)//2),str(n)]],result
            network=result['exchanges'][0];assert int(network['backpressure_ms'])>200 and network['pending_bytes']=='0',network
            assert all(p['bytes']<=256*1024+64*1024+4 for p in packets)
            mode['delay']=0
            evidence.append('a real slow data consumer triggers byte-credit backpressure; 2048 wide Unicode records remain unique and exact, and every binary frame stays within declared bounds')
            output=root/'output'
            sink_sql=ddl+f"CREATE TABLE output(id BIGINT) WITH ('connector'='filesystem','path'='{output}','format'='json'); INSERT INTO output SELECT id FROM events"
            result=finish(submit("SET 'execution.runtime-mode'='batch';"+sink_sql))
            physical=lambda:sorted(int(json.loads(line)['id']) for path in output.glob('*.json') for line in path.read_text().splitlines())
            assert physical()==list(range(1,n+1)) and len(result['checkpoints'])==1 and result['checkpoints'][0]['kind']=='final'
            assert not result['recovery_supported'] and not result['checkpoints'][0]['restorable']
            restored=subprocess.run([BIN,'job','restore','--from',result['checkpoints'][0]['location']],cwd=ROOT,capture_output=True,text=True,timeout=20)
            assert restored.returncode==0,(restored.stdout,restored.stderr)
            assert physical()==list(range(1,n+1))
            evidence.append('pipeline batch file output retains a durable Final decision with real Source progress; offline terminal replay publishes no duplicate among 2048 physical rows')
            mode['corrupt']=True
            bad=finish(submit(ddl+'SELECT COUNT(*) FROM events'),'failed')
            assert mode['corrupted'] and bad['error']['code']=='Io' and not bad['checkpoints'],bad
            free()
            evidence.append('an oversized IPC metadata declaration with a recomputed payload hash is rejected before Arrow decode and cannot produce a false EOF or successful final snapshot')
            before=[call(u,'/rpc/v1/info')['admitted_tasks'] for u in urls]
            receipt=submit("SET 'execution.checkpointing.interval'='1 s'; SELECT 1",422)
            assert receipt['job_ids']==[] and before==[call(u,'/rpc/v1/info')['admitted_tasks'] for u in urls]
            mode['delay']=2
            blocked=submit(ddl+'SELECT COUNT(*) FROM events')
            j=wait(lambda: (x if (x:=job(blocked))['exchanges'] and int(x['exchanges'][0]['pending_bytes'])>1900000 else None),'Source did not become credit blocked')
            source=next(p for p in j['placements'] if p['role']=='source');index,deployment=next((i,d) for i,d in deployments if d['base']['attempt_id']==source['attempt_id']);binding=deployment['stage']['binding']
            wrong=copy.deepcopy(binding);wrong['consumer_attempt']='foreign-attempt'
            call(origins[index],f"/rpc/v2/tasks/{source['attempt_id']}/pull",{'binding':wrong,'ack':0,'credit_bytes':2097152},409)
            call(origins[index],f"/rpc/v2/tasks/{source['attempt_id']}/pull",{'binding':binding,'ack':999999,'credit_bytes':2097152},409)
            call(origins[index],f"/rpc/v2/tasks/{source['attempt_id']}/pull",{'binding':binding,'ack':0,'credit_bytes':0},400)
            api('/jobs/'+blocked+'/actions',{'action':'savepoint'},422)
            start_time=time.monotonic();cancel(blocked);assert time.monotonic()-start_time<5
            mode['delay']=0;free()
            evidence.append('foreign readers, forged ACKs and invalid credits cannot advance the queue; unsupported snapshots reject before admission, and cancellation releases both credit-blocked stages in under five seconds')
            live=submit("CREATE TABLE counter(v BIGINT) WITH ('connector'='datagen','rows-per-second'='40'); SELECT COUNT(*) AS n,SUM(v) AS total FROM counter")
            wait(lambda:job(live,'running',4),'live pipeline did not execute')
            env={**os.environ,'LUME_TEST_URL':endpoint,'LUME_PIPELINE_JOB':live,'LUME_PIPELINE_PIDS':json.dumps([p.pid for p in workers])}
            subprocess.run(['npm','exec','--','playwright','test','pipeline.spec.ts','--output',str(root/'browser-artifacts')],cwd=ROOT/'web/lume-console',env=env,check=True,timeout=60)
            cancel(live);free()
            evidence.append('Console renders the actual two-Worker execution graph, credit metrics and snapshot capability boundary')
            # Consumer slot rejection must retire a Source that was already deployed.
            stop(process)
            blocker,blocker_url=start('start','--worker',origins[1],'--web-address','127.0.0.1:0','--data-dir',str(root/'blocker'))
            session=call(blocker_url,'/api/v1/sql/sessions',{})['id'];r=call(blocker_url,'/api/v1/sql/sessions/'+session+'/statements',{'sql':"CREATE TABLE c(v BIGINT) WITH ('connector'='datagen','rows-per-second'='40'); SELECT COUNT(*) FROM c"},202)
            wait(lambda:call(urls[1],'/rpc/v1/info')['active_tasks']==1,'blocker did not reserve slot')
            process,endpoint=coordinator();before=[call(u,'/rpc/v1/info')['admitted_tasks'] for u in urls]
            rejected=finish(submit('SELECT 1'),'failed');assert rejected['error']['code']=='ResourceExhausted',rejected
            wait(lambda:call(urls[0],'/rpc/v1/info')['active_tasks']==0 and call(urls[0],'/rpc/v1/info')['reserved_bytes']==0,'partial deployment leaked its Source reservation')
            assert call(urls[0],'/rpc/v1/info')['admitted_tasks']==before[0]+1 and call(urls[1],'/rpc/v1/info')['admitted_tasks']==before[1]
            stop(blocker);free()
            evidence.append('when Compute admission rejects after Source admission, the graph cancels its partial deployment and releases Source slot and buffers without affecting the other job')
            mode['delay']=2
            doomed=submit(ddl+'SELECT COUNT(*) FROM events');j=wait(lambda:(x if (x:=job(doomed))['exchanges'] and int(x['exchanges'][0]['pending_bytes'])>1900000 else None),'fault job never became blocked')
            source=next(p for p in j['placements'] if p['role']=='source');dead_index=next(i for i,p in enumerate(workers) if p.pid==source['process_id']);stop(workers[dead_index],kill=True)
            failed=finish(doomed,'failed');assert failed['error']['code'] in ('Io','Conflict'),failed
            survivor=1-dead_index;wait(lambda:call(urls[survivor],'/rpc/v1/info')['active_tasks']==0,'failed graph did not cancel surviving stage')
            mode['delay']=0
            old_binding=next(d['stage']['binding'] for _,d in reversed(deployments) if d['base']['attempt_id']==source['attempt_id'])
            workers[dead_index],_=start('worker','--rpc-address',urls[dead_index].removeprefix('http://'),'--slots','1','--memory-bytes','83886080',prefix='Lume Worker ')
            call(origins[dead_index],f"/rpc/v2/tasks/{source['attempt_id']}/pull",{'binding':old_binding,'ack':0,'credit_bytes':2097152},409)
            evidence.append('real Source Worker SIGKILL fails the graph and retires Compute; restarting that port cannot revive an old data-channel binding')
            stop(process);process,endpoint=coordinator();mode['delay']=2
            orphan=submit(ddl+'SELECT COUNT(*) FROM events');wait(lambda:(x if (x:=job(orphan))['exchanges'] and int(x['exchanges'][0]['pending_bytes'])>1900000 else None),'orphan not genuinely blocked')
            stop(process,kill=True);mode['delay']=0
            free()
            evidence.append('real Coordinator SIGKILL while credits are exhausted expires both task leases, wakes blocked producers and releases every slot and reporting/data reservation')
            report={'status':'passed','scope':'one Source and one Compute Task on distinct Workers, point-to-point ordered Arrow credits and durable terminal output; no distributed nonterminal checkpoints, key partitioning, multi-input alignment or automatic restart','checks':evidence}
            (ROOT/'test-results/pipeline-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
        finally:
            for p in reversed(processes):
                if p.poll() is None:stop(p)
            for proxy in proxies:proxy.shutdown();proxy.server_close()

if __name__=='__main__':main()
