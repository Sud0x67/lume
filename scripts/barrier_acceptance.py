#!/usr/bin/env python3
"""Real v3 aligned Source/Compute cuts, correlation, readiness and crash replay."""
import concurrent.futures,http.server,json,os,pathlib,select,signal,socket,subprocess,tempfile,threading,time,urllib.request,urllib.error
ROOT=pathlib.Path(__file__).resolve().parents[1];BIN=str(ROOT/'target/debug/lume')

def main():
    with tempfile.TemporaryDirectory(prefix='lume-barrier-') as directory:
        root=pathlib.Path(directory);processes=[];proxies=[];evidence=[];packets=[]
        holds={};hold_lock=threading.Lock();releases={};seen={};ack_drop={'enabled':True,'done':False};ready_drop={'done':False}
        def call(base,path,body=None,expected=200,key=None):
            headers={'Content-Type':'application/json'}
            if key:headers['Idempotency-Key']=key
            req=urllib.request.Request(base+path,data=None if body is None else json.dumps(body).encode(),headers=headers)
            try:
                with urllib.request.urlopen(req,timeout=15) as r:status,data=r.status,r.read()
            except urllib.error.HTTPError as e:status,data=e.code,e.read()
            value=json.loads(data);assert status==expected,(path,status,value);return value
        def start(*args,prefix='Lume Console '):
            p=subprocess.Popen([BIN,*args],cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True);processes.append(p)
            assert select.select([p.stdout],[],[],20)[0],('startup timeout',args)
            first=p.stdout.readline().strip();assert first.startswith(prefix),(first,p.poll());return p,first[len(prefix):]
        def stop(p,kill=False):
            if p.poll() is None:
                p.send_signal(signal.SIGKILL if kill else signal.SIGINT)
                try:p.wait(timeout=10)
                except subprocess.TimeoutExpired:p.kill();p.wait(timeout=5);raise AssertionError('process did not stop')
        def wait(poll,message,timeout=35):
            until=time.monotonic()+timeout
            while time.monotonic()<until:
                result=poll()
                if result:return result
                time.sleep(.02)
            raise AssertionError(message)
        class Proxy(http.server.BaseHTTPRequestHandler):
            def log_message(self,*args):pass
            def do_GET(self):self.forward()
            def do_POST(self):self.forward()
            def forward(self):
                data=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None
                body=json.loads(data) if data is not None else None
                req=urllib.request.Request(self.server.upstream+self.path,data=data,headers={'Content-Type':'application/json'})
                try:
                    with urllib.request.urlopen(req,timeout=12) as r:status,output,content_type=r.status,r.read(),r.headers.get('content-type','application/json')
                except urllib.error.HTTPError as e:status,output,content_type=e.code,e.read(),'application/json'
                except (urllib.error.URLError,OSError) as e:status,output,content_type=502,json.dumps({'code':'Io','message':str(e)}).encode(),'application/json'
                drop=False
                if '/rpc/v3/' in self.path and self.path.endswith('/pull'):
                    if status==200:
                        size=int.from_bytes(output[:4],'little');outer=json.loads(output[4:4+size]);packet=outer['packet'];kind=packet['kind'];command=outer['barrier'];binding=packet['binding']
                        record={'binding':binding,'sequence':packet['sequence'],'kind':kind,'command':command,'offset':packet['source']['offset']};packets.append(record)
                        if kind=='ready' and not ready_drop['done']:ready_drop['done']=True;drop=True
                        if kind=='barrier':
                            with hold_lock:
                                label=holds.get(binding['job_id'])
                                if label and (label=='any' or label=='periodic' and command['correlation_id'] is None or label==command['correlation_id']):
                                    seen.setdefault(binding['job_id'],record)
                                    release=releases[binding['job_id']]
                                else:release=None
                            if release:release.wait(timeout=8)
                    if ack_drop['enabled'] and not ack_drop['done'] and status in (200,204):
                        barrier=next((r for r in reversed(packets) if r['kind']=='barrier' and r['binding']==body['binding'] and r['sequence']==body['ack']),None)
                        if barrier:ack_drop['done']=True;drop=True
                if drop:
                    try:self.connection.shutdown(socket.SHUT_RDWR)
                    except OSError:pass
                    self.connection.close();return
                try:
                    self.send_response(status);self.send_header('content-type',content_type);self.send_header('content-length',str(len(output)));self.end_headers();self.wfile.write(output)
                except OSError:pass
        try:
            workers=[];urls=[]
            for _ in range(2):
                p,url=start('worker','--rpc-address','127.0.0.1:0','--slots','1','--memory-bytes','83886080',prefix='Lume Worker ');workers.append(p);urls.append(url)
                proxy=http.server.ThreadingHTTPServer(('127.0.0.1',0),Proxy);proxy.upstream=url;proxies.append(proxy);threading.Thread(target=proxy.serve_forever,daemon=True).start()
            origins=[f'http://127.0.0.1:{p.server_address[1]}' for p in proxies]
            def coordinator():return start('start','--pipeline','--worker',origins[0],'--worker',origins[1],'--web-address','127.0.0.1:0','--data-dir',str(root/'state'))
            process,endpoint=coordinator()
            api=lambda path,body=None,expected=200,key=None:call(endpoint,'/api/v1'+path,body,expected,key)
            def submit(sql):
                session=api('/sql/sessions',{})['id'];r=api('/sql/sessions/'+session+'/statements',{'sql':sql},202);assert len(r['job_ids'])==1,r;return r['job_ids'][0]
            def job(id,state=None):
                j=api('/jobs/'+id)
                assert state in ('failed','cancelled') or j['state']!='failed',j
                return j if not state or j['state']==state else None
            def operation(r):
                o=wait(lambda:(x if (x:=api('/operations/'+r['id']))['state'] not in ('accepted','running') else None),'operation did not finish')
                assert o['state']=='succeeded',o;return o
            def action(id,kind,key=None):return api('/jobs/'+id+'/actions',{'action':kind},202,key)
            def free():wait(lambda:all(call(u,'/rpc/v1/info')['active_tasks']==0 and call(u,'/rpc/v1/info')['reserved_bytes']==0 for u in urls),'workers did not retire tasks/buffers')
            def hold(id,label):
                with hold_lock:holds[id]=label;releases[id]=threading.Event();seen.pop(id,None)
            def release(id):
                with hold_lock:holds.pop(id,None);releases[id].set()
            sql="SET 'lume.state.backend'='disk'; SET 'lume.memory.limit'='4194304'; SET 'execution.checkpointing.interval'='80 ms'; CREATE TABLE c(v BIGINT) WITH ('connector'='datagen','rows-per-second'='40'); SELECT COUNT(DISTINCT v) AS n,SUM(v) AS total FROM c"
            id=submit(sql);hold(id,'periodic')
            periodic=wait(lambda:seen.get(id),'no held periodic Barrier')
            r=action(id,'checkpoint','manual-after-dispatch')
            wait(lambda:api('/operations/'+r['id'])['state']=='running','manual command was not dispatched')
            assert api('/operations/'+r['id'])['snapshot_id'] is None
            # Keep this periodic response paused until the manual request has been
            # accepted by the controller. Then hold the *manual* Barrier instead.
            old_release=releases[id]
            with hold_lock:holds[id]=r['id'];releases[id]=threading.Event();seen.pop(id,None)
            old_release.set()
            manual=wait(lambda:seen.get(id),'manual Barrier did not arrive')
            current=api('/operations/'+r['id']);assert current['state']=='running' and current['snapshot_id'] is None,current
            assert manual['command']['correlation_id']==r['id'] and manual['sequence']>periodic['sequence']
            wait(lambda:any(p['source_offset']==str(periodic['offset']) for p in job(id)['checkpoints']),'periodic completion was not reported while manual Barrier remained held')
            release(id);saved=operation(r)
            assert saved['snapshot']['source_offset']==str(manual['offset']) and saved['snapshot']['kind']=='checkpoint'
            assert ready_drop['done'] and ack_drop['done']
            evidence.append('a dispatched manual Checkpoint stays pending across an already in-flight periodic Barrier; only its own correlation token completes it, including real Ready/Barrier-ACK response loss')
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:copies=list(pool.map(lambda _:action(id,'savepoint','save-once'),range(12)))
            assert len({r['id'] for r in copies})==1;save=operation(copies[0]);assert save['snapshot']['kind']=='savepoint'
            stopped=operation(action(id,'stop','stop-once'));assert job(id,'stopped')
            cut=int(stopped['snapshot']['source_offset']);assert cut>0
            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:restores=list(pool.map(lambda _:api('/jobs/restore',{'location':stopped['snapshot']['location']},202,'restore-once'),range(10)))
            assert len({r['job_id'] for r in restores})==1
            restored=operation(restores[0]);live=restored['job_id'];assert job(live)['state']=='running'
            continued=wait(lambda:(j if int((j:=job(live))['metrics']['input_rows'])>cut else None),'restored Source did not continue')
            n=int(continued['rows'][0][0]);assert int(continued['rows'][0][1])==n*(n+1)//2
            assert api('/cluster')['capabilities']['checkpoint_scope']=='source_compute_aligned'
            evidence.append('12 Savepoint retries and 10 Restore retries admit one effect each; two-stage Stop preserves disk DISTINCT/SUM and Restore readiness precedes new input without resetting the accumulator')
            wait(lambda:job(live)['checkpoints'],'restored checkpoint did not complete')
            env={**os.environ,'LUME_TEST_URL':endpoint,'LUME_BARRIER_JOB':live}
            subprocess.run(['npm','exec','--','playwright','test','barrier.spec.ts','--output',str(root/'browser-artifacts')],cwd=ROOT/'web/lume-console',env=env,check=True,timeout=60)
            operation(action(live,'cancel'));free()
            evidence.append('Console exposes real aligned checkpoint attempts and enables Savepoint/Stop/Restore for v3 while retaining the actual cross-Worker graph')
            for mode in ('decided','committed','missing-source'):
                result=subprocess.run([str(ROOT/'target/debug/examples/barrier_commit_fault'),*origins,str(root/('fault-'+mode)),mode],cwd=ROOT,capture_output=True,text=True,timeout=60)
                assert result.returncode==0,(mode,result.stdout,result.stderr)
            free()
            evidence.append('real post-decision and post-commit observer failures recover the exact Source cut and publish 2048 unique physical rows; a missing Source still allows the old decided output to commit before readiness fails')
            # Real process interruption while a *new* Barrier is in flight: only
            # the previous complete manifest may be used after Coordinator death.
            output=root/'physical';crash_sql=f"SET 'execution.checkpointing.interval'='40 ms'; CREATE TABLE events(id BIGINT) WITH ('connector'='datagen','rows-per-second'='40','number-of-rows'='60'); CREATE TABLE output(id BIGINT) WITH ('connector'='filesystem','path'='{output}','format'='json'); INSERT INTO output SELECT id FROM events"
            crashed=submit(crash_sql)
            ready=wait(lambda:(j if (j:=job(crashed))['checkpoints'] else None),'no complete checkpoint before crash')
            hold(crashed,'any');wait(lambda:seen.get(crashed),'no in-flight Barrier for process crash')
            latest=job(crashed)['checkpoints'][-1]['location'];before_files=list((root/'state/checkpoints'/crashed).glob('checkpoint-*.json'))
            stop(process,kill=True);free();release(crashed)
            after_files=list((root/'state/checkpoints'/crashed).glob('checkpoint-*.json'));assert sorted(before_files)==sorted(after_files)
            process,endpoint=coordinator();replay=operation(api('/jobs/restore',{'location':latest},202))
            completed=wait(lambda:job(replay['job_id'],'succeeded'),'resumed bounded stream did not complete')
            physical=lambda:sorted(int(json.loads(line)['id']) for path in output.glob('*.json') for line in path.read_text().splitlines())
            assert physical()==list(range(1,61)),physical()
            terminal=completed['checkpoints'][-1]['location'];replayed=operation(api('/jobs/restore',{'location':terminal},202));wait(lambda:job(replayed['job_id'],'succeeded'),'terminal replay did not retire its Source');assert physical()==list(range(1,61));free()
            evidence.append('real Coordinator SIGKILL while the next Barrier is held creates no partial checkpoint; a fresh Coordinator resumes the last complete cut and terminal replay leaves exactly 60 unique physical rows')
            # Kill the actual Source Worker at a cut, then replace its process and
            # explicitly restore; ownership checks keep the old attempt fenced.
            failed=submit(sql)
            wait(lambda:(j if (j:=job(failed))['checkpoints'] else None),'no checkpoint before Worker fault')
            hold(failed,'any');barrier=wait(lambda:seen.get(failed),'no held Barrier before Worker kill');latest=job(failed)['checkpoints'][-1]['location']
            source=next(p for p in job(failed)['placements'] if p['role']=='source');index=next(i for i,p in enumerate(workers) if p.pid==source['process_id'])
            stop(workers[index],kill=True)
            wait(lambda:job(failed,'failed'),'Worker failure was not surfaced');release(failed);stop(process)
            workers[index],urls[index]=start('worker','--rpc-address','127.0.0.1:0','--slots','1','--memory-bytes','83886080',prefix='Lume Worker ');proxies[index].upstream=urls[index]
            call(origins[index],'/rpc/v3/tasks/'+source['attempt_id']+'/pull',{'binding':barrier['binding'],'ack':0,'credit_bytes':2097152},409)
            process,endpoint=coordinator();restored=operation(api('/jobs/restore',{'location':latest},202));old=int(json.loads(json.loads(pathlib.Path(latest).read_text())['payload'])['state']['source']['offset'])
            j=wait(lambda:(x if int((x:=job(restored['job_id']))['metrics']['input_rows'])>old else None),'new Worker did not restore old cut')
            n=int(j['rows'][0][0]);assert int(j['rows'][0][1])==n*(n+1)//2
            operation(action(restored['job_id'],'cancel'));free()
            evidence.append('actual Source Worker SIGKILL retires the graph; the replacement rejects old bindings and restores disk state and Source offsets from the last complete aligned cut')
            report={'status':'passed','scope':'aligned one-Source/one-Compute Forward checkpoints, shared filesystem and explicit whole-graph recovery; not multi-input alignment, automatic restart or HA','checks':evidence}
            (ROOT/'test-results/barrier-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
        finally:
            for event in releases.values():event.set()
            for p in reversed(processes):
                if p.poll() is None:stop(p)
            for proxy in proxies:proxy.shutdown();proxy.server_close()

if __name__=='__main__':main()
