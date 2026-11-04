#!/usr/bin/env python3
"""Actual Coordinator SIGKILL/reboot with durable admission, stage facts and Final.
No injected engine state, fabricated completion, or new Job resubmission.
"""
import csv,http.server,json,os,pathlib,select,signal,socket,subprocess,tempfile,threading,time,urllib.error,urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1];BIN=str(ROOT/'target/debug/lume');ROWS=2048

def main():
    with tempfile.TemporaryDirectory(prefix='lume-batch-coordinator-') as temporary:
        root=pathlib.Path(temporary);processes=[];servers=[];checks=[]
        def call(url,path,body=None,status=200):
            req=urllib.request.Request(url+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
            try:
                with urllib.request.urlopen(req,timeout=12) as response:code,data=response.status,response.read()
            except urllib.error.HTTPError as error:code,data=error.code,error.read()
            value=json.loads(data);assert code==status,(path,code,value);return value
        def start(*args,cwd=ROOT,worker=False):
            log=root/f'process-{len(processes)}.log';handle=open(log,'w')
            process=subprocess.Popen([BIN,*args],cwd=cwd,stdout=subprocess.PIPE,stderr=handle,text=True);handle.close();processes.append(process)
            assert select.select([process.stdout],[],[],20)[0],('startup timeout',args)
            line=process.stdout.readline().strip();prefix='Lume Worker ' if worker else 'Lume Console '
            assert line.startswith(prefix),(line,log.read_text(),args)
            return process,line[len(prefix):]
        def stop(process,kill=False):
            if process.poll() is None:process.send_signal(signal.SIGKILL if kill else signal.SIGINT);process.wait(timeout=12)
        def wait(poll,message,seconds=40):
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
                case=self.server.case;data=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None
                body=json.loads(data) if data else None;role=None
                if self.path=='/rpc/v5/tasks/deploy':
                    role=body['stage']['role'];job=body['base']['job_id'];attempt=body['base']['attempt_id']
                    journal=pathlib.Path(body['base']['checkpoint_root'])/job/'batch-graph.json'
                    graph=json.loads(journal.read_text())['graph']
                    assert any(i['attempt']==attempt and i['identity']['coordinator_id']==body['base']['coordinator_id'] for i in graph['intents']),graph
                    case['durable_dispatches']+=1;case['attempts'][attempt]=role;case['job']=job
                    if case['armed'] and (role=='consume' and case['mode'] in ('sealed','missing','budget','worker') or role=='produce' and case['mode']=='admission'):
                        case['armed']=False;case['gate'].set();case['release'].wait(20)
                        self.connection.close();return
                    case['forwarded'].setdefault(attempt,role)
                try:
                    req=urllib.request.Request(self.server.upstream+self.path,data=data,headers={'Content-Type':'application/json'})
                    with urllib.request.urlopen(req,timeout=12) as response:code,output=response.status,response.read()
                except urllib.error.HTTPError as error:code,output=error.code,error.read()
                except (urllib.error.URLError,OSError) as error:code,output=502,json.dumps({'code':'Io','message':str(error)}).encode()
                if code==200 and self.path=='/rpc/v5/tasks/deploy':case['accepted'].setdefault(attempt,role)
                if code==200 and case['armed'] and case['mode'] in ('decision','cancel-final','cancel','source') and self.path.endswith('/exchange'):
                    events=json.loads(output);events=events.get('receipt',events).get('events',[])
                    role=case['attempts'].get(self.path.split('/')[-2]);kind='decided' if case['mode'] in ('decision','cancel-final') else 'metrics'
                    if role==('consume' if case['mode'] in ('decision','cancel-final') else 'produce') and any(e['event']['type']==kind for e in events):
                        case['armed']=False;case['gate'].set();case['release'].wait(20);self.connection.close();return
                try:self.send_response(code);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(output)));self.end_headers();self.wfile.write(output)
                except OSError:pass
        def scenario(mode,retries=2):
            work=root/mode;inputs=work/'inputs';inputs.mkdir(parents=True);source=inputs/'first.csv';output=work/'output';state=work/'state';elsewhere=work/'elsewhere';elsewhere.mkdir()
            with source.open('w',newline='') as handle:
                writer=csv.writer(handle);writer.writerow(['id','pad'])
                for i in range(ROWS):writer.writerow([i,'流🦀'*90])
            worker,upstream=start('worker','--rpc-address','127.0.0.1:0','--slots','1','--memory-bytes','16777216',worker=True)
            case={'mode':mode,'armed':True,'gate':threading.Event(),'release':threading.Event(),'attempts':{},'forwarded':{},'accepted':{},'durable_dispatches':0}
            proxy=http.server.ThreadingHTTPServer(('127.0.0.1',0),Proxy);proxy.case=case;proxy.upstream=upstream;servers.append(proxy);threading.Thread(target=proxy.serve_forever,daemon=True).start()
            origin=f'http://127.0.0.1:{proxy.server_address[1]}'
            def coordinator(reboot=False):
                return start('start','--batch-stages','--worker',origin,'--batch-retries',str(100 if reboot else retries),'--web-address','127.0.0.1:0','--data-dir',str(state),cwd=elsewhere if reboot else ROOT)
            process,url=coordinator();session=call(url,'/api/v1/sql/sessions',{})['id']
            # Relative connector paths are admitted in the original working directory.
            sql=f"SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='4194304';CREATE TABLE events(id BIGINT,pad STRING) WITH ('connector'='filesystem','format'='csv','csv.ignore-first-line'='true','path'='{os.path.relpath(inputs,ROOT)}');CREATE TABLE output(id BIGINT) WITH ('connector'='filesystem','format'='json','path'='{os.path.relpath(output,ROOT)}');INSERT INTO output SELECT id FROM events ORDER BY id DESC"
            if mode=='cancel':sql="SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='4194304';CREATE TABLE events(id BIGINT) WITH ('connector'='datagen','number-of-rows'='200','rows-per-second'='10');SELECT * FROM events"
            receipt=call(url,f'/api/v1/sql/sessions/{session}/statements',{'sql':sql},202);assert not receipt.get('error'),receipt;job=receipt['job_ids'][0]
            assert case['gate'].wait(20),(mode,'fault cut not reached')
            journal=state/'checkpoints'/job/'batch-graph.json';graph=json.loads(journal.read_text())['graph'];assert graph['outcome'] is None
            initial_created=call(url,'/api/v1/jobs/'+job)['created_at']
            if mode in ('cancel','cancel-final'):
                call(url,'/api/v1/jobs/'+job+'/actions',{'action':'cancel'},202)
                graph=json.loads(journal.read_text())['graph'];assert graph['cancelled'] and graph['outcome'] is None
            stop(process,kill=True);case['release'].set()
            if mode in ('sealed','decision','cancel-final','worker'):source.rename(source.with_suffix('.hidden'))
            if mode=='worker':
                stop(worker,kill=True)
                worker,upstream=start('worker','--rpc-address','127.0.0.1:0','--slots','1','--memory-bytes','16777216',worker=True)
                proxy.upstream=upstream
            if mode=='missing':
                next(journal.parent.glob('shuffle/data-*.lshuf')).unlink()
                (inputs/'later.csv').write_text('id,pad\n999999,exclude-new-file\n')
            if mode=='budget':
                case['armed']=True;case['gate']=threading.Event();case['release']=threading.Event()
            process,url=coordinator(True)
            if mode=='budget':
                assert case['gate'].wait(20),'second Compute cut was not reached'
                second=json.loads(journal.read_text())['graph'];assert second['retries']==1 and second['retry_limit']==1,second
                stop(process,kill=True);case['release'].set();process,url=coordinator(True)
            def terminal():
                view=call(url,'/api/v1/jobs/'+job);return view if view['state'] in ('failed','cancelled','succeeded') else None
            view=wait(terminal,f'{mode}: recovered job did not terminate')
            assert view['id']==job and view['created_at']==initial_created and view['batch_recovery']['retry_limit']==retries,view
            roles=list(case['accepted'].values());counts={role:roles.count(role) for role in ('produce','consume','restore_final')}
            if mode=='budget':
                assert view['state']=='failed' and counts['consume']==0 and view['batch_recovery']['retries']==1 and view['batch_recovery']['retry_limit']==1,view
                assert 'exhausted' in view['error']['message'] and not list(output.glob('*.json')),view
            elif mode=='cancel':
                assert view['state']=='cancelled' and counts['consume']==0 and counts['produce']==1,view
                assert not list(state.rglob('*.lshuf'))
            else:
                if view['state']!='succeeded':
                    print('process diagnostics',[(p.name,p.read_text()) for p in root.glob('process-*.log')],flush=True)
                assert view['state']=='succeeded',view
                files=list(output.glob('*.json'));assert len(files)==1,files
                assert [int(json.loads(line)['id']) for line in files[0].read_text().splitlines()]==list(range(ROWS-1,-1,-1))
                assert view['metrics']['input_rows']==str(ROWS) and len(view['checkpoints'])==1,view
                if mode in ('sealed','worker'):assert counts=={'produce':1,'consume':1,'restore_final':0},counts
                if mode=='source':assert counts['produce']==2 and view['batch_recovery']['generation']==2,view
                if mode=='missing':assert counts['produce']==2 and view['batch_recovery']['generation']==2,view
                if mode in ('decision','cancel-final'):assert counts=={'produce':1,'consume':1,'restore_final':1} and view['batch_recovery']['retries']==0,(counts,view)
                assert not list(state.rglob('*.lshuf'))
                # A second reboot rehydrates terminal history without deploying again.
                before=case['durable_dispatches'];created=view['created_at'];files_before={f.name:f.read_bytes() for f in files}
                stop(process,kill=True);process,url=coordinator(True);view=call(url,'/api/v1/jobs/'+job)
                assert view['state']=='succeeded' and view['created_at']==created and len(view['checkpoints'])==1,view
                assert case['durable_dispatches']==before and {f.name:f.read_bytes() for f in output.glob('*.json')}==files_before
                if mode=='sealed':
                    duplicate=subprocess.run([BIN,'start','--batch-stages','--worker',origin,'--web-address','127.0.0.1:0','--data-dir',str(state)],cwd=ROOT,capture_output=True,text=True,timeout=15)
                    assert duplicate.returncode!=0 and 'already owns' in duplicate.stderr,duplicate
                    subprocess.run(['npm','exec','--','playwright','test','batch-coordinator.spec.ts','--output',str(work/'browser')],cwd=ROOT/'web/lume-console',env={**os.environ,'LUME_TEST_URL':url,'LUME_DURABLE_BATCH_JOB':job},check=True,timeout=60)
                if mode=='admission':
                    stop(process);good=journal.read_bytes();bad=json.loads(good);bad['sha256']='0'*64;journal.write_text(json.dumps(bad))
                    damaged=subprocess.run([BIN,'start','--batch-stages','--worker',origin,'--web-address','127.0.0.1:0','--data-dir',str(state)],cwd=ROOT,capture_output=True,text=True,timeout=15)
                    assert damaged.returncode!=0 and 'checksum' in damaged.stderr,damaged
                    journal.write_bytes(good);process,url=coordinator(True);assert call(url,'/api/v1/jobs/'+job)['state']=='succeeded'
            stop(process);stop(worker)
            checks.append({'mode':mode,'state':view['state'],'same_job_id':True,'stage_deployments':counts,'durable_dispatches':case['durable_dispatches'],'retries':view['batch_recovery']['retries'],'retry_limit':view['batch_recovery']['retry_limit']})
            print(mode,'passed',counts,flush=True)
        try:
            for mode in ('sealed','missing','decision','cancel-final','worker','admission','source','cancel','budget'):scenario(mode,0 if mode in ('decision','cancel-final') else 1 if mode=='budget' else 2)
            report={'status':'passed','scope':'single-partition blocking batch, local shared durable storage, exclusive Coordinator writer, same Job recovery; no streaming admission persistence or HA','checks':checks}
            (ROOT/'test-results/batch-coordinator-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
        finally:
            for process in reversed(processes):stop(process)
            for server in servers:server.shutdown();server.server_close()
if __name__=='__main__':main()
