#!/usr/bin/env python3
"""Real blocking stages, one-slot scheduling, fixed-input recomputation and commit recovery."""
import csv,http.server,json,os,pathlib,select,signal,socket,subprocess,tempfile,threading,time,urllib.request,urllib.error
ROOT=pathlib.Path(__file__).resolve().parents[1];BIN=str(ROOT/'target/debug/lume');ROWS=8192
def main():
    with tempfile.TemporaryDirectory(prefix='lume-batch-') as directory:
        root=pathlib.Path(directory);processes=[];servers=[];checks=[]
        def start(*args,worker=False):
            p=subprocess.Popen([BIN,*args],cwd=ROOT,stdout=subprocess.PIPE,stderr=open(root/f'p-{len(processes)}.log','w'),text=True);processes.append(p)
            assert select.select([p.stdout],[],[],20)[0],('startup timeout',args);line=p.stdout.readline().strip();prefix='Lume Worker ' if worker else 'Lume Console ';assert line.startswith(prefix),(line,args);return p,line[len(prefix):]
        def stop(p,kill=False):
            if p.poll() is None:p.send_signal(signal.SIGKILL if kill else signal.SIGINT);p.wait(timeout=12)
        def wait(poll,message,seconds=45):
            until=time.monotonic()+seconds
            while time.monotonic()<until:
                value=poll()
                if value:return value
                time.sleep(.025)
            raise AssertionError(message)
        def call(url,path,body=None,status=200):
            req=urllib.request.Request(url+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
            try:
                with urllib.request.urlopen(req,timeout=12) as r:code,data=r.status,r.read()
            except urllib.error.HTTPError as e:code,data=e.code,e.read()
            value=json.loads(data);assert code==status,(path,code,value);return value
        class Proxy(http.server.BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def do_GET(self):self.forward()
            def do_POST(self):self.forward()
            def forward(self):
                s=self.server;case=s.case;data=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None;body=json.loads(data) if data else None;role=None;drop=False;kill=False
                if self.path=='/rpc/v5/tasks/deploy':
                    role=body['stage']['role'];attempt=body['base']['attempt_id'];case['job']=body['base']['job_id'];case['deployments'].setdefault(attempt,(role,s.worker.pid));
                    if role=='consume' and not case['injected']:
                        # At this point Source returned and its reports must retire.
                        info=call(s.upstream,'/rpc/v1/info');assert info['active_tasks']==0 and info['reserved_bytes']==0,info
                        case['retired_before_consume']=True;work=pathlib.Path(body['base']['checkpoint_root'])/body['base']['job_id']/'shuffle'
                        if case['mode'] in ('delete','corrupt','exhaust'):
                            target=next(work.glob('data-*.lshuf'))
                            if case['mode']=='corrupt':
                                raw=bytearray(target.read_bytes());raw[24]^=1;target.write_bytes(raw)
                            else:target.unlink()
                            with (case['input'].parent/'later.csv').open('w') as f:f.write('id,pad\n999999,new-file-must-not-be-selected\n')
                            case['injected']=True
                        elif case['mode']=='source-gone':case['input'].rename(case['hidden']);case['injected']=True
                        elif case['mode']=='worker':case['input'].rename(case['hidden']);kill=True;case['injected']=True
                try:
                    req=urllib.request.Request(s.upstream+self.path,data=data,headers={'Content-Type':'application/json'})
                    with urllib.request.urlopen(req,timeout=12) as r:code,output=r.status,r.read()
                except urllib.error.HTTPError as e:code,output=e.code,e.read()
                except (urllib.error.URLError,OSError) as e:code,output=502,json.dumps({'code':'Io','message':str(e)}).encode()
                attempt=self.path.split('/')[-2] if self.path.endswith('/exchange') else None
                if code==200 and case['mode']=='mid-corrupt' and attempt in case['deployments'] and case['deployments'][attempt][0]=='consume' and not case.get('mid_running'):
                    case['mid_running']=True
                    # Keep ACK=0 until the bounded report queue has exposed a
                    # processed batch. No later frame can run past that queue.
                    until=time.monotonic()+2
                    while True:
                        value=json.loads(output);events=value.get('receipt',value).get('events',[])
                        partial=next((e['event']['payload']['input_rows'] for e in events if e['event']['type']=='metrics' and 0<e['event']['payload']['input_rows']<ROWS),None)
                        if partial:break
                        assert time.monotonic()<until,'did not reach a partial Compute cut'
                        time.sleep(.01)
                        with urllib.request.urlopen(req,timeout=5) as r:code,output=r.status,r.read()
                    work=case['work']/'state/checkpoints'/case['job']/'shuffle';target=next(work.glob('data-*.lshuf'));raw=bytearray(target.read_bytes());raw[-100]^=1;target.write_bytes(raw);case['injected']=True;case['partial_rows']=partial
                if code==200 and case['mode'] in ('decision','committed') and self.path.endswith('/exchange') and not case['injected']:
                    value=json.loads(output);events=value.get('receipt',value).get('events',[]);kind='decided' if case['mode']=='decision' else 'committed'
                    if any(e['event']['type']==kind for e in events):kill=True;drop=True;case['injected']=True;case['input'].rename(case['hidden'])
                if code==200 and role=='produce' and case['mode']=='normal' and not case['lost_deploy']:
                    case['lost_deploy']=True;drop=True
                if kill:stop(s.worker,kill=True)
                if drop:
                    try:self.connection.shutdown(socket.SHUT_RDWR)
                    except OSError:pass
                    self.connection.close();return
                try:self.send_response(code);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(output)));self.end_headers();self.wfile.write(output)
                except OSError:pass
        def scenario(mode,retries=2):
            work=root/mode;inputs=work/'inputs';inputs.mkdir(parents=True);source=inputs/'first.csv';padding='流🦀'*150
            with source.open('w',newline='') as f:
                writer=csv.writer(f);writer.writerow(['id','pad'])
                for i in range(ROWS):writer.writerow([i,padding])
            case={'mode':mode,'work':work,'input':source,'hidden':source.with_suffix('.hidden'),'injected':False,'deployments':{},'retired_before_consume':False,'lost_deploy':False};workers=[];origins=[]
            for _ in range(2 if mode in ('worker','decision','committed') else 1):
                p,url=start('worker','--rpc-address','127.0.0.1:0','--slots','1','--memory-bytes','16777216',worker=True);workers.append((p,url));proxy=http.server.ThreadingHTTPServer(('127.0.0.1',0),Proxy);proxy.worker=p;proxy.upstream=url;proxy.case=case;servers.append(proxy);threading.Thread(target=proxy.serve_forever,daemon=True).start();origins.append(f'http://127.0.0.1:{proxy.server_address[1]}')
            args=['start','--batch-stages','--batch-retries',str(retries),'--web-address','127.0.0.1:0','--data-dir',str(work/'state')]
            for url in origins:args+=['--worker',url]
            coordinator,url=start(*args);api=lambda path,body=None,status=200:call(url,'/api/v1'+path,body,status)
            def submit(sql):
                session=api('/sql/sessions',{})['id'];r=api('/sql/sessions/'+session+'/statements',{'sql':sql},202);assert not r.get('error'),r;return r['job_ids'][0]
            output=work/'output';path=inputs if mode in ('delete','corrupt','exhaust') else source
            sql=f"SET 'execution.runtime-mode'='batch'; SET 'lume.memory.limit'='4194304'; CREATE TABLE events(id BIGINT,pad STRING) WITH ('connector'='filesystem','path'='{path}','format'='csv','csv.ignore-first-line'='true'); CREATE TABLE output(id BIGINT,pad STRING) WITH ('connector'='filesystem','path'='{output}','format'='json'); INSERT INTO output SELECT * FROM events ORDER BY id DESC"
            if mode=='mid-corrupt':sql=sql.replace(' ORDER BY id DESC','')
            if mode=='aggregate':
                sql=f"SET 'execution.runtime-mode'='batch'; SET 'lume.memory.limit'='4194304'; SET 'lume.state.backend'='disk'; CREATE TABLE events(id BIGINT,pad STRING) WITH ('connector'='filesystem','path'='{source}','format'='csv','csv.ignore-first-line'='true'); CREATE TABLE output(id BIGINT,total BIGINT) WITH ('connector'='filesystem','path'='{output}','format'='json'); INSERT INTO output SELECT id,COUNT(*) FROM events GROUP BY id ORDER BY id DESC"
            id=submit(sql);case['job']=id
            def terminal():
                j=api('/jobs/'+id);return j if j['state'] in ('failed','succeeded','cancelled') else None
            j=wait(terminal,'batch did not finish',60);roles=list(case['deployments'].values());counts={role:sum(r==role for r,_ in roles) for role in ('produce','consume','restore_final')}
            assert case['retired_before_consume']
            if mode=='exhaust':
                assert j['state']=='failed' and counts['produce']==1 and not list(output.glob('*.json')) and not j['checkpoints'],j
            else:
                assert j['state']=='succeeded',j;files=list(output.glob('*.json'));assert len(files)==1,files
                actual=[json.loads(line) for line in files[0].read_text().splitlines()];assert [int(r['id']) for r in actual]==(list(range(ROWS)) if mode=='mid-corrupt' else list(range(ROWS-1,-1,-1)))
                assert all(int(r['total'])==1 for r in actual) if mode=='aggregate' else all(r['pad']==padding for r in actual)
                assert j['metrics']['input_rows']==str(ROWS) and j['checkpoint_scope']=='batch_final_commit'
                assert len(j['checkpoints'])==1,j
                assert not list((work/'state').rglob('*.lshuf'))
                if mode in ('delete','corrupt','mid-corrupt'):assert counts['produce']==2 and max(s['generation'] for s in j['stages'])==2,(counts,j)
                else:assert counts['produce']==1,counts
                if mode=='worker':assert counts['consume']==2 and counts['restore_final']==0,counts
                if mode in ('decision','committed'):assert counts['consume']==1 and counts['restore_final']==1,counts
                if mode=='normal':
                    assert case['lost_deploy'] and len(case['deployments'])==2 and len({p['process_id'] for p in j['placements']})==1,j
                    subprocess.run(['npm','exec','--','playwright','test','batch.spec.ts','--output',str(work/'browser')],cwd=ROOT/'web/lume-console',env={**os.environ,'LUME_TEST_URL':url,'LUME_BATCH_JOB':id},check=True,timeout=60)
                if mode=='source-gone':
                    # A Final replay must also retire an orphan left between
                    # durable commit and Coordinator-side Shuffle cleanup.
                    orphan=pathlib.Path(j['checkpoints'][-1]['location']).parent/'shuffle/data-orphan.lshuf'
                    orphan.parent.mkdir(exist_ok=True);orphan.write_bytes(b'committed graph orphan')
                    restored=api('/jobs/restore',{'location':j['checkpoints'][-1]['location']},202)
                    wait(lambda:(r if (r:=api('/jobs/'+restored['job_id']))['state']=='succeeded' else None),'Final restore failed without Source')
                    assert len(list(output.glob('*.json')))==1
                    assert not orphan.exists(),'Final replay left old-lineage Shuffle behind'
            stop(coordinator)
            for p,_ in workers:stop(p)
            checks.append({'mode':mode,'state':j['state'],'stage_deployments':counts,'retired_before_consume':True,'input_bytes':(case['hidden'] if case['hidden'].exists() else source).stat().st_size})
            print(mode,'passed',counts,flush=True)
        try:
            for mode in ('normal','aggregate','delete','corrupt','mid-corrupt','source-gone','worker','decision','committed','exhaust'):scenario(mode,0 if mode in ('decision','committed','exhaust') else 2)
            # Real cancellation during a rate-limited finite Source stage.
            p,worker=start('worker','--rpc-address','127.0.0.1:0','--slots','1','--memory-bytes','16777216',worker=True);coordinator,url=start('start','--batch-stages','--worker',worker,'--web-address','127.0.0.1:0','--data-dir',str(root/'cancel'))
            session=call(url,'/api/v1/sql/sessions',{})['id'];r=call(url,'/api/v1/sql/sessions/'+session+'/statements',{'sql':"SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='4194304';CREATE TABLE t(v BIGINT) WITH ('connector'='datagen','number-of-rows'='200','rows-per-second'='10');SELECT * FROM t"},202);id=r['job_ids'][0]
            wait(lambda:(j if (j:=call(url,'/api/v1/jobs/'+id)).get('shuffle') else None),'Source did not materialize')
            before=time.monotonic();op=call(url,'/api/v1/jobs/'+id+'/actions',{'action':'cancel'},202)
            j=wait(lambda:(j if (j:=call(url,'/api/v1/jobs/'+id))['state']=='cancelled' else None),'Source stage cancellation did not finish',3);assert time.monotonic()-before<2
            assert call(url,'/api/v1/operations/'+op['id'])['state']=='succeeded';assert not list((root/'cancel').rglob('*.lshuf'));assert call(worker,'/rpc/v1/info')['reserved_bytes']==0
            stop(coordinator);stop(p);checks.append({'mode':'cancel','state':'cancelled','no_compute_admission':not any(x['role']=='compute' for x in j['placements'])})
            report={'status':'passed','scope':'single Forward blocking partition and sequential Source/Compute stages on shared storage; bounded local stage retries and Final reconciliation; not parallel Hash Shuffle or arbitrary batch DAG scheduling; Coordinator crash recovery is covered separately by batch_coordinator_acceptance.py','rows':ROWS,'memory_setting':4194304,'worker_slots':1,'worker_memory_bytes':16777216,'checks':checks};(ROOT/'test-results/batch-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
        finally:
            for p in reversed(processes):stop(p)
            for s in servers:s.shutdown();s.server_close()
if __name__=='__main__':main()
