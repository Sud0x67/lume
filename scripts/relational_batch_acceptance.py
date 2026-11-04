#!/usr/bin/env python3
"""Actual multi-Worker relation DAGs, artifact adoption, retries and reboot."""
import http.server,json,os,pathlib,select,signal,socket,subprocess,tempfile,threading,time,urllib.error,urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1];BIN=str(ROOT/'target/debug/lume')

def call(base,path,body=None,expected=200):
    req=urllib.request.Request(base+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:
        with urllib.request.urlopen(req,timeout=15) as response:status,value=response.status,json.load(response)
    except urllib.error.HTTPError as error:status,value=error.code,json.load(error)
    assert status==expected,(path,status,value)
    return value

def main():
    checks=[];snapshots=[]
    with tempfile.TemporaryDirectory(prefix='lume-relational-dag-') as directory:
      root=pathlib.Path(directory)
      for mode in ('normal','adopt','corrupt','restart','decision','committed'):
        work=root/mode;work.mkdir();left=work/'left';right=work/'right';left.mkdir();right.mkdir()
        (left/'input.jsonl').write_text('{"k":1}\n{"k":2}\n');(right/'input.jsonl').write_text('{"k":1}\n{"k":3}\n')
        processes=[];servers=[];deployments=[];admitted=[];mutex=threading.Lock();injected=threading.Event();held=threading.Event();release=threading.Event();failures=[]
        def start(*args,worker=False):
            log=(work/f'process-{len(processes)}.log').open('w');p=subprocess.Popen([BIN,*args],cwd=ROOT,stdout=subprocess.PIPE,stderr=log,text=True);log.close();processes.append(p)
            assert select.select([p.stdout],[],[],20)[0],args
            line=p.stdout.readline().strip();prefix='Lume Worker ' if worker else 'Lume Console ';assert line.startswith(prefix),(args,line,p.poll())
            return p,line.removeprefix(prefix)
        def wait(poll,timeout=40):
            until=time.monotonic()+timeout
            while time.monotonic()<until:
                value=poll()
                if value:return value
                time.sleep(.025)
            raise AssertionError((mode,'condition was not observed',failures))
        class Proxy(http.server.BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def do_GET(self):self.forward()
            def do_POST(self):self.forward()
            def forward(self):
                try:self.inner()
                except (BrokenPipeError,ConnectionResetError):pass
                except BaseException as error:failures.append(repr(error));self.connection.close()
            def inner(self):
                data=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None
                body=json.loads(data) if data else None
                action=None
                if self.path=='/rpc/v12/tasks/deploy':
                    action=body['action']
                    with mutex:deployments.append(body)
                    if isinstance(action,dict) and action.get('execute',{}).get('stage')==2 and mode in ('corrupt','restart') and not injected.is_set():
                        injected.set()
                        if mode=='corrupt':
                            first=action['execute']['inputs'][0];base=body['base'];folder=pathlib.Path(base['checkpoint_root'])/base['job_id']/'relations'/f'stage-0-{first["attempt"]}'
                            artifact=json.loads(json.loads((folder/'sealed.json').read_text())['payload'])
                            (folder/artifact['file']['file']).write_bytes(b'corrupt')
                            (left/'late.jsonl').write_text('{"k":3}\n')
                        else:
                            held.set();release.wait(30)
                            self.send_response(503);self.end_headers();return
                req=urllib.request.Request(self.server.upstream+self.path,data=data,headers={'Content-Type':'application/json'})
                try:
                    with urllib.request.urlopen(req,timeout=15) as response:status,raw=response.status,response.read()
                except urllib.error.HTTPError as error:status,raw=error.code,error.read()
                except (urllib.error.URLError,OSError) as error:status,raw=502,json.dumps({'code':'Io','message':str(error)}).encode()
                if status==200 and self.path=='/rpc/v12/tasks/deploy':
                    with mutex:admitted.append(body)
                if status==200 and self.path.endswith('/exchange') and mode in ('adopt','decision','committed'):
                    receipt=json.loads(raw);events=receipt.get('receipt',receipt).get('events',[])
                    attempt=self.path.split('/')[-2]
                    with mutex:
                        deployment=next((d for d in deployments if d['base']['attempt_id']==attempt),None)
                        stage=deployment['action'].get('execute',{}).get('stage') if deployment and isinstance(deployment['action'],dict) else None
                        kind='finished' if mode=='adopt' else 'decided' if mode=='decision' else 'committed'
                        if not injected.is_set() and stage==(2 if mode=='adopt' else 3) and any(e['event']['type']==kind for e in events):
                            self.server.worker.kill();self.server.worker.wait(timeout=5);injected.set()
                            for path in (left/'input.jsonl',right/'input.jsonl'):path.unlink()
                            if mode!='adopt':
                                import shutil
                                base=deployment['base'];shutil.rmtree(pathlib.Path(base['checkpoint_root'])/base['job_id']/'relations')
                            try:self.connection.shutdown(socket.SHUT_RDWR)
                            except OSError:pass
                            self.connection.close();return
                self.send_response(status);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw)
        try:
            origins=[];worker_pids=[]
            for _ in range(2):
                p,origin=start('worker','--rpc-address','127.0.0.1:0','--slots','1',worker=True);worker_pids.append(p.pid)
                server=http.server.ThreadingHTTPServer(('127.0.0.1',0),Proxy);server.worker=p;server.upstream=origin;servers.append(server);threading.Thread(target=server.serve_forever,daemon=True).start();origins.append(f'http://127.0.0.1:{server.server_address[1]}')
            def coordinator():return start('start','--batch-stages','--batch-retries','0' if mode in ('decision','committed') else '2','--worker',origins[0],'--worker',origins[1],'--web-address','127.0.0.1:0','--data-dir',str(work/'state'))
            coordinator_process,endpoint=coordinator()
            def api(path,body=None,expected=200):return call(endpoint,'/api/v1'+path,body,expected)
            def submit(sql):
                session=api('/sql/sessions',{})['id'];r=api('/sql/sessions/'+session+'/statements',{'sql':sql},202);assert not r.get('error') and len(r.get('job_ids',[]))==1,r;return r['job_ids'][0]
            def job(id,state='succeeded'):
                value=api('/jobs/'+id);assert state in ('failed','cancelled') or value['state']!='failed',value
                return value if value['state']==state else None
            sql=f"SET 'execution.runtime-mode'='batch';CREATE TABLE l(k INT) WITH ('connector'='filesystem','path'='{left}','format'='json');CREATE TABLE r(k INT) WITH ('connector'='filesystem','path'='{right}','format'='json');CREATE TABLE o(a INT,b INT,d DECIMAL(38,2)) WITH ('connector'='filesystem','path'='{work/'out'}','format'='json');INSERT INTO o SELECT l.k,r.k,CAST('12345678901234567890.12' AS DECIMAL(38,2)) FROM l FULL JOIN r ON l.k=r.k"
            id=submit(sql)
            if mode=='restart':
                assert held.wait(20);coordinator_process.kill();coordinator_process.wait(timeout=10);release.set()
                for path in (left/'input.jsonl',right/'input.jsonl'):path.unlink()
                coordinator_process,endpoint=coordinator()
            done=wait(lambda:job(id),60)
            assert done['metrics']['input_rows']=='4' and done['metrics']['output_rows']=='3',done
            stages=done['relational_stages'];assert [s['label'] for s in stages]==['Input','Input','Join','Finalize'],stages
            assert all(s['phase']=='completed' for s in stages),stages
            assert len({s['process_id'] for s in stages})==2,stages
            join=next(n for n in done['graph']['nodes'] if n['label']=='Join');assert len(join['inputs'])==2,join
            assert len(done['output_files'])==1 and len(pathlib.Path(done['output_files'][0]).read_text().splitlines())==3,done
            counts={i:len({d['base']['attempt_id'] for d in deployments if isinstance(d['action'],dict) and d['action'].get('execute',{}).get('stage')==i}) for i in range(4)}
            assert counts[1]==1,counts
            if mode=='corrupt':assert counts[0]==2 and counts[2]==2 and done['batch_recovery']['retries']==1,(counts,done)
            elif mode=='restart':assert counts[0]==counts[1]==1 and done['batch_recovery']['coordinator_recoveries']==1,(counts,done)
            else:assert counts[0]==counts[2]==1,(counts,done)
            if mode=='adopt':assert injected.is_set() and done['batch_recovery']['retries']==1,done
            if mode in ('decision','committed'):assert injected.is_set() and done['batch_recovery']['retries']==0,done
            if mode=='normal':
                env={**os.environ,'LUME_TEST_URL':endpoint,'LUME_RELATIONAL_DAG_JOB':id}
                subprocess.run(['npm','exec','--','playwright','test','relational-batch.spec.ts','--output',str(work/'browser')],cwd=ROOT/'web/lume-console',env=env,check=True,timeout=60)
                # Reopen a completed registry and keep actual historical stage placements.
                coordinator_process.send_signal(signal.SIGINT);coordinator_process.wait(timeout=10);coordinator_process,endpoint=coordinator();history=job(id);assert history and history['rows']==done['rows'] and history['relational_stages']==stages,history
                # Explicit Final replay does not depend on either input or stage cache.
                import shutil
                for path in (left/'input.jsonl',right/'input.jsonl'):path.unlink()
                shutil.rmtree(work/'state/checkpoints'/id/'relations')
                restore=api('/jobs/restore',{'location':done['checkpoints'][-1]['location']},202)['job_ids'][0]
                replay=wait(lambda:job(restore));assert replay['rows']==done['rows'] and replay['output_files']==done['output_files'],replay
                assert [n['label'] for n in replay['graph']['nodes']]==['Finalize'],replay
                slow="SET 'execution.runtime-mode'='batch';CREATE TABLE slow(k BIGINT) WITH ('connector'='datagen','number-of-rows'='100000','rows-per-second'='40');SELECT COUNT(*) FROM slow CROSS JOIN (VALUES (1)) AS b(k)"
                slow_id=submit(slow)
                def active_source():
                    current=api('/jobs/'+slow_id)
                    return current if any(s['label']=='Input' and s['phase']=='running' for s in current.get('relational_stages') or []) else None
                wait(active_source);api('/jobs/'+slow_id+'/actions',{'action':'cancel'},202);cancelled=wait(lambda:job(slow_id,'cancelled'))
                assert cancelled['checkpoints']==[] and cancelled['rows']==[],cancelled
                single_process,single_endpoint=start('start','--batch-stages','--worker',origins[0],'--web-address','127.0.0.1:0','--data-dir',str(work/'single-slot'))
                session=call(single_endpoint,'/api/v1/sql/sessions',{})['id'];one=call(single_endpoint,'/api/v1/sql/sessions/'+session+'/statements',{'sql':(ROOT/'examples/join-batch.sql').read_text()},202)['job_ids'][0]
                def single_done():
                    current=call(single_endpoint,'/api/v1/jobs/'+one);assert current['state']!='failed',current
                    return current if current['state']=='succeeded' else None
                one=wait(single_done);assert all(s['process_id']==worker_pids[0] for s in one['relational_stages']),one
            checks.append({'mode':mode,'counts':counts,'rows':done['metrics']['output_rows'],'retries':done['batch_recovery']['retries'],'recoveries':done['batch_recovery']['coordinator_recoveries'],'pids':[s['process_id'] for s in stages]})
            snapshots.append(done)
            print(mode+' passed',flush=True)
        except BaseException:
            for path in work.glob('process-*.log'):
                if path.stat().st_size:print(path.name,path.read_text()[-2500:])
            raise
        finally:
            release.set()
            for p in reversed(processes):
                if p.poll() is None:p.send_signal(signal.SIGINT);p.wait(timeout=10)
            for server in servers:server.shutdown();server.server_close()
      (ROOT/'test-results/relational-batch-acceptance.json').write_text(json.dumps({'status':'passed','checks':checks,'jobs':snapshots},ensure_ascii=False,indent=2)+'\n')
      print(f'{len(checks)} real relational DAG fault scenarios passed',flush=True)
if __name__=='__main__':main()
