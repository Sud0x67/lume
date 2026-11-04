#!/usr/bin/env python3
"""Real same-Job durable whole/v3 recovery, initial zero cut, Stop and Cancel.
Every fault is an actual Coordinator SIGKILL; output is checked in physical files.
"""
import datetime,decimal,http.server,json,os,pathlib,select,signal,socket,subprocess,tempfile,threading,time,urllib.error,urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1];BIN=str(ROOT/'target/debug/lume');ROWS=3072

def main():
    with tempfile.TemporaryDirectory(prefix='lume-coordinator-') as directory:
        root=pathlib.Path(directory);processes=[];servers=[];checks=[]
        def call(url,path,body=None,status=200):
            req=urllib.request.Request(url+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
            try:
                with urllib.request.urlopen(req,timeout=15) as response:code,data=response.status,response.read()
            except urllib.error.HTTPError as error:code,data=error.code,error.read()
            result=json.loads(data);assert code==status,(path,code,result);return result
        def start(*args,cwd=ROOT,worker=False):
            log=root/f'process-{len(processes)}.log';handle=open(log,'w')
            process=subprocess.Popen([BIN,*args],cwd=cwd,stdout=subprocess.PIPE,stderr=handle,text=True);handle.close();processes.append(process)
            assert select.select([process.stdout],[],[],20)[0],('startup timeout',args)
            line=process.stdout.readline().strip();prefix='Lume Worker ' if worker else 'Lume Console '
            assert line.startswith(prefix),(line,log.read_text(),args)
            return process,line[len(prefix):]
        def stop(process,kill=False):
            if process.poll() is None:process.send_signal(signal.SIGKILL if kill else signal.SIGINT);process.wait(timeout=15)
        def wait(poll,message,seconds=45):
            until=time.monotonic()+seconds
            while time.monotonic()<until:
                value=poll()
                if value:return value
                time.sleep(.025)
            raise AssertionError(message)
        class Proxy(http.server.BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def do_GET(self):self.forward()
            def do_POST(self):self.forward()
            def forward(self):
                case=self.server.case;data=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None;body=json.loads(data) if data else None
                deployment=None;role=None
                if self.path=='/rpc/v7/tasks/deploy':
                    deployment=body['base'] if body['layout']=='whole' else body['stage']['base'];role='whole' if body['layout']=='whole' else body['stage']['stage']['role']
                    job=deployment['job_id'];attempt=deployment['attempt_id'];path=pathlib.Path(deployment['checkpoint_root'])/job/'durable-job.json';saved=json.loads(path.read_text())['job']
                    assert any(i['attempt']==attempt and i['identity']['coordinator_id']==deployment['coordinator_id'] for i in saved['intents']),saved
                    case['deployments'].setdefault(attempt,{'job':job,'role':role,'reconcile':body['options']['reconcile_only']})
                # This cut proves Stop was durable before any Worker accepted it.
                if case['armed'] and case['mode']=='stop-pending' and self.path.endswith('/exchange'):
                    command=body.get('command') if body else None
                    if command and command.get('snapshot',{}).get('kind')=='stop':
                        case['armed']=False;case['gate'].set();case['release'].wait(20);self.connection.close();return
                try:
                    req=urllib.request.Request(self.server.upstream+self.path,data=data,headers={'Content-Type':'application/json'})
                    with urllib.request.urlopen(req,timeout=15) as response:code,output=response.status,response.read()
                except urllib.error.HTTPError as error:code,output=error.code,error.read()
                except (urllib.error.URLError,OSError) as error:code,output=502,json.dumps({'code':'Io','message':str(error)}).encode()
                if code==200 and deployment:case['accepted'].setdefault(attempt,case['deployments'][attempt])
                if code==200 and case['armed'] and self.path.endswith('/exchange'):
                    reply=json.loads(output);events=reply.get('receipt',reply).get('events',[])
                    for frame in events:
                        event=frame['event'];kind=event['type'];payload=event.get('payload',{});
                        if not isinstance(payload,dict):continue
                        offset=payload.get('source_offset');cut=None
                        if case['mode'] in ('initial','budget') and kind=='decided' and offset==0:cut=payload
                        elif case['mode'] in ('periodic','state') and kind=='decided' and 0<(offset or 0)<ROWS:cut=payload
                        elif case['mode'] in ('stop-decided','final') and kind=='decided' and payload.get('kind')==('stop' if case['mode']=='stop-decided' else 'final'):cut=payload
                        elif case['mode']=='cancel' and kind=='metrics' and 0<payload.get('input_rows',0):cut=payload
                        elif case['mode']=='restore-gate' and kind=='restored':cut=payload
                        if cut is not None:
                            case['cut']=cut;case['armed']=False;case['gate'].set();case['release'].wait(20);self.connection.close();return
                try:self.send_response(code);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(output)));self.end_headers();self.wfile.write(output)
                except OSError:pass
        def scenario(layout,mode,limit=3):
            work=root/f'{layout}-{mode}';work.mkdir();inputs=work/'inputs';inputs.mkdir();source=inputs/'first.json';output=work/'output';state=work/'state';elsewhere=work/'elsewhere';elsewhere.mkdir()
            source.write_text(''.join(json.dumps({'id':n,'pad':'流🦀'*60,'raw_ts':(datetime.datetime(2025,1,1)+datetime.timedelta(seconds=n//10)).isoformat(sep=' ',timespec='milliseconds'),'amount':'0.10'},ensure_ascii=False)+'\n' for n in range(ROWS)))
            case={'mode':mode,'armed':True,'gate':threading.Event(),'release':threading.Event(),'deployments':{},'accepted':{}}
            workers=[];origins=[]
            for _ in range(2 if layout=='pipeline' else 1):
                worker,upstream=start('worker','--rpc-address','127.0.0.1:0','--slots','2','--memory-bytes','33554432',worker=True);workers.append(worker)
                proxy=http.server.ThreadingHTTPServer(('127.0.0.1',0),Proxy);proxy.upstream=upstream;proxy.case=case;servers.append(proxy);threading.Thread(target=proxy.serve_forever,daemon=True).start();origins.append(f'http://127.0.0.1:{proxy.server_address[1]}')
            def coordinator(reboot=False):
                args=['start','--durable-jobs','--restart-attempts',str(100 if reboot else limit),'--restart-delay-ms','50','--web-address','127.0.0.1:0','--data-dir',str(state)]
                if layout=='pipeline':args+=['--pipeline']
                for origin in origins:args+=['--worker',origin]
                return start(*args,cwd=elsewhere if reboot else ROOT)
            process,url=coordinator();api=lambda path,body=None,status=200:call(url,'/api/v1'+path,body,status)
            session=api('/sql/sessions',{})['id']
            sql=f"SET 'lume.memory.limit'='4194304';CREATE TABLE events(id BIGINT,pad STRING) WITH ('connector'='filesystem','format'='json','path'='{os.path.relpath(inputs,ROOT)}');CREATE TABLE output(id BIGINT) WITH ('connector'='filesystem','format'='json','path'='{os.path.relpath(output,ROOT)}');INSERT INTO output SELECT id FROM events"
            if mode=='periodic':sql="SET 'execution.checkpointing.interval'='1 ms';"+sql
            if mode=='state':
                sql=f"SET 'lume.memory.limit'='4194304';SET 'lume.state.backend'='disk';SET 'execution.checkpointing.interval'='1 ms';CREATE TABLE events(id BIGINT,raw_ts STRING,amount DECIMAL(18,2),et AS CAST(raw_ts AS TIMESTAMP(3)),WATERMARK FOR et AS et) WITH ('connector'='filesystem','format'='json','path'='{inputs}');CREATE TABLE output(window_start TIMESTAMP(3),c BIGINT,total DECIMAL(38,2)) WITH ('connector'='filesystem','format'='json','path'='{output}');INSERT INTO output SELECT window_start,COUNT(*),SUM(amount) FROM TABLE(TUMBLE(TABLE events,DESCRIPTOR(et),INTERVAL '1' SECOND)) GROUP BY window_start,window_end"
            if mode in ('stop-pending','stop-decided','cancel'):
                sql=f"SET 'lume.memory.limit'='4194304';CREATE TABLE events(id BIGINT) WITH ('connector'='datagen','number-of-rows'='200','rows-per-second'='100');CREATE TABLE output(id BIGINT) WITH ('connector'='filesystem','format'='json','path'='{output}');INSERT INTO output SELECT id FROM events"
            receipt=api('/sql/sessions/'+session+'/statements',{'sql':sql},202);assert not receipt.get('error'),receipt;job=receipt['job_ids'][0]
            if mode.startswith('stop-'):
                wait(lambda:(v if (v:=api('/jobs/'+job))['checkpoints'] else None),'initial checkpoint was not ready')
                api('/jobs/'+job+'/actions',{'action':'stop'},202)
            assert case['gate'].wait(20),(layout,mode,'fault cut not reached')
            view=api('/jobs/'+job);created=view['created_at'];journal=state/'checkpoints'/job/'durable-job.json';saved=json.loads(journal.read_text())['job'];assert saved['outcome'] is None
            if mode=='cancel':
                api('/jobs/'+job+'/actions',{'action':'cancel'},202);assert json.loads(journal.read_text())['job']['cancelled']
            if mode.startswith('stop-'):assert saved['stop']['kind']=='stop',saved
            stop(process,kill=True);case['release'].set();prior=set(case['accepted'])
            if mode in ('initial','periodic','state','budget'):(inputs/'later.json').write_text('{"id":999999,"pad":"exclude-later-file"}\n')
            if mode=='final':source.rename(source.with_suffix('.hidden'))
            if mode=='budget':case['mode']='restore-gate';case['armed']=True;case['gate']=threading.Event();case['release']=threading.Event()
            process,url=coordinator(True)
            if mode=='budget':
                assert case['gate'].wait(20),'second Coordinator did not reach restored cut'
                assert json.loads(journal.read_text())['job']['restarts'][0]['number']==1
                stop(process,kill=True);case['release'].set();prior=set(case['accepted']);process,url=coordinator(True)
            def terminal():
                value=api('/jobs/'+job);return value if value['state'] in ('failed','succeeded','stopped','cancelled') else None
            result=wait(terminal,f'{layout}/{mode}: recovery did not finish')
            if result['state']=='failed' and mode!='budget':print('logs',[(p.name,p.read_text()) for p in root.glob('process-*.log')],flush=True)
            assert result['id']==job and result['created_at']==created and result['restart_policy']['attempts']==limit,result
            new=[v for a,v in case['accepted'].items() if a not in prior]
            if mode=='budget':
                assert result['state']=='failed' and result['restart_count']==1 and not new and 'budget exhausted' in result['error']['message'],result
            elif mode=='cancel':
                assert result['state']=='cancelled' and new and all(v['reconcile'] for v in new),result
            elif mode.startswith('stop-'):
                assert result['state']=='stopped',result
                point=result['checkpoints'][-1];assert point['kind']=='stop'
                expected=case.get('cut',{}).get('source_offset','0') if mode=='stop-decided' else '0'
                assert point['source_offset']==str(expected),(point,case)
                assert result['metrics']['input_rows']==str(expected),result
                if mode=='stop-decided':assert all(v['reconcile'] for v in new),new
            else:
                assert result['state']=='succeeded',result
                rows=[json.loads(line) for path in output.glob('*.json') for line in path.read_text().splitlines()]
                if mode=='state':
                    rows.sort(key=lambda row:row['window_start']);assert len(rows)==(ROWS+9)//10 and len({row['window_start'] for row in rows})==len(rows),rows
                    for index,row in enumerate(rows):
                        count=min(10,ROWS-index*10);assert int(row['c'])==count and decimal.Decimal(row['total'])==decimal.Decimal('0.10')*count,row
                else:
                    physical=[int(row['id']) for row in rows];assert sorted(physical)==list(range(ROWS)),(len(physical),len(set(physical)),physical[:10])
                assert result['metrics']['input_rows']==str(ROWS)
                if mode=='final':assert result['restart_count']==0 and all(v['reconcile'] for v in new),result
                else:assert result['restart_count']==1,result
            # Terminal history survives another reboot with no new deployment.
            before=len(case['accepted']);stop(process,kill=True);process,url=coordinator(True);again=api('/jobs/'+job)
            assert again['state']==result['state'] and again['created_at']==created and len(case['accepted'])==before,again
            if layout=='pipeline' and mode=='periodic':
                subprocess.run(['npm','exec','--','playwright','test','coordinator.spec.ts','--output',str(work/'browser')],cwd=ROOT/'web/lume-console',env={**os.environ,'LUME_TEST_URL':url,'LUME_DURABLE_JOB':job},check=True,timeout=60)
            if mode=='stop-decided':
                case['mode']='restore-gate';case['armed']=True;case['gate']=threading.Event();case['release']=threading.Event()
                restored=api('/jobs/restore',{'location':result['checkpoints'][-1]['location']},202);restored_id=restored['job_id']
                assert case['gate'].wait(20),'explicit Stop restore did not reach readiness'
                stop(process,kill=True);case['release'].set();process,url=coordinator(True)
                resumed=wait(lambda:(v if (v:=api('/jobs/'+restored_id))['state'] in ('failed','succeeded') else None),'Stop baseline was not resumed after Coordinator loss')
                assert resumed['state']=='succeeded' and resumed['restart_count']==1,resumed
                physical=[int(json.loads(line)['id']) for path in output.glob('*.json') for line in path.read_text().splitlines()]
                assert sorted(physical)==list(range(1,201)),(len(physical),physical[:10])
                old=api('/jobs/'+job);assert old['state']=='stopped' and not old['checkpoints'][-1]['restorable'],old
                checks.append({'layout':layout,'fault':'restored-stop-baseline','state':resumed['state'],'same_job':True,'restart_count':resumed['restart_count'],'physical_unique_rows':200})
            stop(process)
            for worker in workers:stop(worker)
            checks.append({'layout':layout,'fault':mode,'state':result['state'],'same_job':True,'restart_count':result['restart_count'],'original_restart_limit':limit,'new_admissions':new})
            print(layout,mode,'passed',flush=True)
        try:
            for layout in ('whole','pipeline'):
                for mode in ('initial','periodic','state','final','stop-pending','stop-decided','cancel','budget'):scenario(layout,mode,1 if mode=='budget' else 0 if mode=='final' else 3)
            report={'status':'passed','scope':'opt-in durable whole/v3 jobs on shared local storage; real Coordinator SIGKILL, zero cut, latest decision, persistent Stop/Cancel and shared retry budget; HA excluded; SQL/control registry replay is verified separately','checks':checks}
            (ROOT/'test-results/coordinator-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
        finally:
            for process in reversed(processes):
                try:stop(process)
                except subprocess.TimeoutExpired:process.kill();process.wait(timeout=5)
            for server in servers:server.shutdown();server.server_close()
if __name__=='__main__':main()
