#!/usr/bin/env python3
"""Computed-column SQL, actual placements, physical sinks and v4 recovery."""
import csv,datetime,hashlib,http.server,json,os,pathlib,select,signal,subprocess,tempfile,threading,time,urllib.error,urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1];BIN=str(ROOT/'target/debug/lume')
def request(url,path,body=None):
    r=urllib.request.Request(url+'/api/v1'+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:
        with urllib.request.urlopen(r,timeout=15) as response:return response.status,json.load(response)
    except urllib.error.HTTPError as e:return e.code,json.load(e)
def api(url,path,body=None):
    code,value=request(url,path,body);assert code in (200,202),(path,code,value);return value
def submit(url,sql):
    session=api(url,'/sql/sessions',{})['id'];r=api(url,'/sql/sessions/'+session+'/statements',{'sql':sql});assert not r.get('error') and r.get('job_ids'),r;return session,r['job_ids'][0]
def wait(poll,message,seconds=40):
    until=time.monotonic()+seconds
    while time.monotonic()<until:
        r=poll()
        if r:return r
        time.sleep(.02)
    raise AssertionError(message)
def done(url,id):
    j=api(url,'/jobs/'+id);assert j['state']!='failed',j;return j if j['state']=='succeeded' else None
def main():
    with tempfile.TemporaryDirectory(prefix='lume-computed-') as directory:
        root=pathlib.Path(directory);processes=[];servers=[];checks=[]
        def start(*args,worker=False):
            p=subprocess.Popen([BIN,*args],cwd=ROOT,stdout=subprocess.PIPE,stderr=open(root/f'process-{len(processes)}.log','w'),text=True);processes.append(p)
            assert select.select([p.stdout],[],[],20)[0],args;line=p.stdout.readline().strip();prefix='Lume Worker ' if worker else 'Lume Console ';assert line.startswith(prefix),(args,line);return p,line[len(prefix):]
        def stop(p,kill=False):
            if p.poll() is None:p.send_signal(signal.SIGKILL if kill else signal.SIGINT);p.wait(timeout=12)
        def worker():return start('worker','--rpc-address','127.0.0.1:0','--slots','1','--memory-bytes',str(64*1024*1024),worker=True)
        source=root/'input.csv';start_time=datetime.datetime(2025,1,1)
        def fixture(path,count):
            with path.open('w',newline='') as f:
                w=csv.writer(f);w.writerow(['id','qty','price','raw_ts'])
                for i in range(count):w.writerow([i+1,2,f'{i%5+1}.00',(start_time+datetime.timedelta(seconds=i)).isoformat(sep=' ',timespec='milliseconds')])
        fixture(source,40)
        def ddl(path=source):return f"CREATE TABLE events(event_time AS CAST(raw_ts AS TIMESTAMP(3)),twice AS price*qty*2,id BIGINT,qty BIGINT,amount AS price*qty,price DECIMAL(18,2),raw_ts STRING,WATERMARK FOR event_time AS event_time) WITH ('connector'='filesystem','format'='csv','path'='{path}','csv.ignore-first-line'='true');"
        window="SELECT window_start,window_end,COUNT(*) AS n,SUM(amount) AS total FROM TABLE(TUMBLE(TABLE events,DESCRIPTOR(event_time),INTERVAL '10' SECOND)) GROUP BY window_start,window_end"
        def verify(output,count=40):
            actual=[json.loads(line) for f in output.glob('*.json') for line in f.read_text().splitlines()]
            assert len(actual)==count
            for i,row in enumerate(sorted(actual,key=lambda r:int(r['id']))):assert row=={'id':str(i+1),'amount':f'{2*(i%5+1)}.00','twice':f'{4*(i%5+1)}.00','event_time':(start_time+datetime.timedelta(seconds=i)).isoformat(sep=' ',timespec='milliseconds')},row
        try:
            for layout in ('local','worker','v2','v3','batch'):
                workers=[];args=['--local'] if layout=='local' else ['--pipeline','--pipeline-version',layout[1:]] if layout in ('v2','v3') else ['--batch-stages'] if layout=='batch' else []
                for _ in range(0 if layout=='local' else 2 if layout in ('v2','v3') else 1):
                    p,url=worker();workers.append(p);args+=['--worker',url]
                p,url=start('start',*args,'--web-address','127.0.0.1:0','--data-dir',str(root/('state-'+layout)))
                for mode in ('batch',) if layout=='batch' else ('streaming','batch'):
                    prefix=f"SET 'execution.runtime-mode'='{mode}';SET 'lume.memory.limit'='4194304';"
                    output=root/f'output-{layout}-{mode}'
                    sink=f"CREATE TABLE output(id BIGINT,decor AS id+1,amount DECIMAL(38,2),twice DECIMAL(38,2),event_time TIMESTAMP(3),audit AS CAST(id AS STRING)) WITH ('connector'='filesystem','format'='json','path'='{output}');"
                    session,id=submit(url,prefix+ddl()+sink+'INSERT INTO output SELECT id,amount,twice,event_time FROM events')
                    j=wait(lambda:done(url,id),'computed query did not finish');verify(output)
                    assert j['metrics']['input_rows']=='40' and j['metrics']['output_rows']=='40'
                    catalog=api(url,'/sql/sessions/'+session)
                    assert sum(f['computed'] for t in catalog['tables'] for f in t['schema'])==5,catalog
                    graph=j['graph']['nodes'];index=next(i for i,n in enumerate(graph) if n['label']=='ComputedColumns')
                    if layout in ('v2','v3','batch'):
                        source_pid=next(x['process_id'] for x in j['placements'] if x['role']=='source');assert graph[index]['worker_pid']==source_pid,j
                        assert graph[index+1]['label'] in ('Arrow Exchange','Blocking Shuffle') and graph[index+1]['inputs']==[graph[index]['id']],graph
                    _,window_id=submit(url,prefix+ddl()+window);w=wait(lambda:done(url,window_id),'derived-time window did not finish');assert len(w['rows'])==4 and all(r[2:] == ['10','60.00'] for r in w['rows']),w
                    if layout=='v3' and mode=='streaming':
                        subprocess.run(['npm','exec','--','playwright','test','computed.spec.ts','--output',str(root/'browser')],cwd=ROOT/'web/lume-console',env={**os.environ,'LUME_TEST_URL':url,'LUME_COMPUTED_JOB':id,'LUME_COMPUTED_SESSION':session},check=True,timeout=60)
                    if layout!='v2':
                        hidden=source.with_suffix('.hidden');source.rename(hidden)
                        try:
                            replay=api(url,'/jobs/restore',{'location':j['checkpoints'][-1]['location']})['job_ids'][0];wait(lambda:done(url,replay),'computed Final replay failed');verify(output)
                        finally:hidden.rename(source)
                    checks.append({'layout':layout,'mode':mode,'computed_source_before_exchange':True,'physical_sink_columns':4,'physical_rows':40,'derived_windows':4,'v4_final_replay':layout!='v2'})
                    print(layout,mode,'computed passed',flush=True)
                stop(p)
                for w in workers:stop(w)
            # Real partial v4 commit, then restore through two Worker processes.
            recovery_source=root/'recovery.csv';fixture(recovery_source,1600);output=root/'recovery-output';data=root/'recovery-state';script=root/'recovery.sql'
            recovery_sql="SET 'lume.memory.limit'='4194304';SET 'lume.state.backend'='disk';SET 'execution.checkpointing.interval'='1 ms';"+ddl(recovery_source)+f"CREATE TABLE output(ws TIMESTAMP(3),we TIMESTAMP(3),n BIGINT,total DECIMAL(38,2)) WITH ('connector'='filesystem','format'='json','path'='{output}');INSERT INTO output "+window
            script.write_text(recovery_sql)
            fault=subprocess.Popen([str(ROOT/'target/debug/examples/sort_fault'),str(script),str(data),'decided'],cwd=ROOT,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=open(root/'recovery-fault.log','w'),text=True);processes.append(fault)
            assert select.select([fault.stdout],[],[],25)[0],'computed checkpoint did not reach a decision';assert fault.stdout.readline().startswith('READY decided');stop(fault,True)
            location=max(data.rglob('checkpoint-*.json'));saved=json.loads(json.loads(location.read_text())['payload']);assert saved['version']==4 and not saved['terminal'] and 0<saved['state']['source']['offset']<1600,saved
            assert not list(output.glob('*.json'))
            workers=[worker(),worker()];args=['start','--pipeline','--web-address','127.0.0.1:0','--data-dir',str(data)]
            for _,origin in workers:args+=['--worker',origin]
            p,url=start(*args);restored=api(url,'/jobs/restore',{'location':str(location)})['job_ids'][0];j=wait(lambda:done(url,restored),'computed partial recovery failed',60)
            rows=[json.loads(line) for f in output.glob('*.json') for line in f.read_text().splitlines()];assert len(rows)==160 and len({r['ws'] for r in rows})==160 and all(r['n']=='10' and r['total']=='60.00' for r in rows),rows[:3]
            assert j['metrics']['input_rows']=='1600' and len({x['process_id'] for x in j['placements']})==2,j
            checks.append({'fault':'actual-kernel-sigkill-after-partial-decision','restored_layout':'v3','source_offset':saved['state']['source']['offset'],'physical_windows':160,'physical_input_events':1600,'version':4})
            stop(p)
            for w,_ in workers:stop(w)
            print('computed partial v4 recovery passed',flush=True)

            # Feature-suppressing proxy represents a Worker that supports old
            # plan/transport DTOs but does not advertise this Source operator.
            old,origin=worker();new1,url1=worker();new2,url2=worker()
            class Old(http.server.BaseHTTPRequestHandler):
                deployments=0
                def log_message(self,*args):pass
                def do_GET(self):self.forward()
                def do_POST(self):self.forward()
                def forward(self):
                    payload=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None
                    if self.path.endswith('/tasks/deploy'):Old.deployments+=1
                    r=urllib.request.Request(origin+self.path,data=payload,headers={'Content-Type':'application/json'})
                    try:
                        with urllib.request.urlopen(r,timeout=15) as response:code,body=response.status,response.read()
                    except urllib.error.HTTPError as e:code,body=e.code,e.read()
                    if self.path=='/rpc/v5/info':v=json.loads(body);v.pop('computed_columns',None);body=json.dumps(v).encode()
                    self.send_response(code);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
            proxy=http.server.ThreadingHTTPServer(('127.0.0.1',0),Old);servers.append(proxy);threading.Thread(target=proxy.serve_forever,daemon=True).start();old_url=f'http://127.0.0.1:{proxy.server_address[1]}'
            p,url=start('start','--worker',old_url,'--web-address','127.0.0.1:0','--data-dir',str(root/'old-only'))
            session=api(url,'/sql/sessions',{})['id'];code,rejected=request(url,'/sql/sessions/'+session+'/statements',{'sql':ddl()+'SELECT amount FROM events'})
            assert code==422 and not rejected['job_ids'] and rejected['code']=='UnsupportedFeature',rejected
            assert not api(url,'/jobs')['items'] and Old.deployments==0
            stop(p)
            for layout in ('worker','pipeline','batch'):
                args=['start']+(['--pipeline'] if layout=='pipeline' else ['--batch-stages'] if layout=='batch' else [])
                for address in (old_url,url1,url2):args+=['--worker',address]
                p,url=start(*args,'--web-address','127.0.0.1:0','--data-dir',str(root/('mixed-'+layout)))
                _,id=submit(url,"SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='4194304';"+ddl()+'SELECT amount FROM events');j=wait(lambda:done(url,id),'computed mixed pool failed')
                assert len(j['rows'])==40 and all(x['process_id']!=old.pid for x in j['placements']),j
                stop(p)
            assert Old.deployments==0
            for w in (old,new1,new2):stop(w)
            checks.append({'capabilities':'absent advertisement rejected before admission; mixed whole/pipeline/batch pools deploy only to capable Workers','incompatible_worker_deployments':Old.deployments})
            print('computed Worker capability gating passed',flush=True)
            report={'status':'passed','scope':'computed physical/logical columns in local, whole Worker, v2/v3 Forward and blocking batch; derived windows, physical Sink projection, explicit capability negotiation and frozen v4 recovery; not all scalar functions, metadata/processing-time columns or complete nullability','checks':checks}
            (ROOT/'test-results/computed-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
        finally:
            for p in reversed(processes):stop(p)
            for s in servers:s.shutdown();s.server_close()
if __name__=='__main__':main()
