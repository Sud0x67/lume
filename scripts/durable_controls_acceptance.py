#!/usr/bin/env python3
"""Actual Coordinator SIGKILL with persisted control identities and exact-key replay.
Transport cuts never fabricate execution progress; disk artifacts/Worker counters
prove when a command was withheld or an actual committed result was recovered.
"""
import http.server,json,os,pathlib,select,signal,subprocess,tempfile,threading,time,urllib.error,urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1];BIN=str(ROOT/'target/debug/lume')
def main():
    with tempfile.TemporaryDirectory(prefix='lume-durable-controls-') as temporary:
        root=pathlib.Path(temporary);processes=[];servers=[];checks=[]
        def call(url,path,body=None,key=None,instance=None,status=200):
            headers={'Content-Type':'application/json'}
            if key:headers['Idempotency-Key']=key
            if instance:headers['Lume-Instance-Id']=instance
            req=urllib.request.Request(url+path,data=None if body is None else json.dumps(body).encode(),headers=headers)
            try:
                with urllib.request.urlopen(req,timeout=15) as response:code,data=response.status,json.load(response)
            except urllib.error.HTTPError as error:code,data=error.code,json.load(error)
            assert code==status,(path,code,data);return data
        def start(*args,worker=False):
            path=root/f'process-{len(processes)}.log';handle=path.open('w');p=subprocess.Popen([BIN,*args],cwd=ROOT,stdout=subprocess.PIPE,stderr=handle,text=True);handle.close();processes.append(p)
            assert select.select([p.stdout],[],[],20)[0],('startup timeout',args);line=p.stdout.readline().strip();prefix='Lume Worker ' if worker else 'Lume Console ';assert line.startswith(prefix),(line,path.read_text(),args);return p,line[len(prefix):]
        def stop(p,kill=False):
            if p.poll() is None:p.send_signal(signal.SIGKILL if kill else signal.SIGINT);p.wait(timeout=15)
        def wait(poll,message,seconds=45):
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
                case=self.server.case;data=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None;body=json.loads(data) if data else None
                command=body.get('command') if isinstance(body,dict) else None
                if self.path.endswith('/exchange') and command:
                    case['commands'].append(command['snapshot'].get('correlation_id'))
                    wanted={'savepoint-pending':'savepoint','stop-pending':'stop','stop-baseline':'stop'}.get(case['mode'])
                    if case['armed'] and command['snapshot']['kind']==wanted:
                        case['armed']=False;case['gate'].set();case['release'].wait(25);self.connection.close();return
                try:
                    req=urllib.request.Request(self.server.upstream+self.path,data=data,headers={'Content-Type':'application/json'})
                    with urllib.request.urlopen(req,timeout=15) as response:code,raw=response.status,response.read()
                except urllib.error.HTTPError as error:code,raw=error.code,error.read()
                except (urllib.error.URLError,OSError) as error:code,raw=502,json.dumps({'code':'Io','message':str(error)}).encode()
                if code==200 and self.path=='/rpc/v7/tasks/deploy':
                    base=body['base'] if body['layout']=='whole' else body['stage']['base'];case['admissions'].add(base['attempt_id'])
                if code==200 and case['armed'] and self.path.endswith('/exchange'):
                    reply=json.loads(raw)
                    for frame in reply.get('receipt',reply).get('events',[]):
                        event=frame['event'];payload=event.get('payload',{});kind=event['type'];hit=False
                        if isinstance(payload,dict):
                            if case['mode'] in ('savepoint-committed','stop-committed'):hit=kind=='committed' and payload.get('kind')==case['mode'].split('-')[0]
                            elif case['mode']=='checkpoint-periodic':hit=kind=='decided' and payload.get('kind')=='checkpoint' and payload.get('source_offset',0)>0
                            elif case['mode']=='cancel':hit=kind=='metrics' and payload.get('input_rows',0)>0
                            elif case['mode']=='restore':hit=kind=='restored'
                        if hit:
                            case['cut']=payload;case['armed']=False;case['gate'].set();case['release'].wait(25);self.connection.close();return
                try:self.send_response(code);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw)
                except OSError:pass
        def scenario(layout,mode):
            work=root/f'{layout}-{mode}';work.mkdir();state=work/'state';output=work/'output';case={'mode':mode,'armed':False,'gate':threading.Event(),'release':threading.Event(),'commands':[],'admissions':set()};workers=[];origins=[]
            for _ in range(2 if layout=='pipeline' else 1):
                worker,upstream=start('worker','--rpc-address','127.0.0.1:0','--slots','2',worker=True);workers.append(worker);proxy=http.server.ThreadingHTTPServer(('127.0.0.1',0),Proxy);proxy.upstream=upstream;proxy.case=case;servers.append(proxy);threading.Thread(target=proxy.serve_forever,daemon=True).start();origins.append(f'http://127.0.0.1:{proxy.server_address[1]}')
            def coordinator(reboot=False):
                args=['start','--durable-jobs','--restart-attempts','100' if reboot else '4','--restart-delay-ms','20','--web-address','127.0.0.1:0','--data-dir',str(state)]
                if layout=='pipeline':args+=['--pipeline']
                for origin in origins:args+=['--worker',origin]
                return start(*args)
            process,url=coordinator();api=lambda path,body=None,key=None,instance=None,status=200:call(url,'/api/v1'+path,body,key,instance,status)
            old=api('/cluster')['instance_id'];assert api('/cluster')['capabilities']['durable_controls']
            session=api('/sql/sessions',{})['id'];prefix="SET 'lume.memory.limit'='4194304';"+("SET 'execution.checkpointing.interval'='50 ms';" if mode=='checkpoint-periodic' else '')
            sql=prefix+f"CREATE TABLE events(id BIGINT) WITH ('connector'='datagen','number-of-rows'='100000','rows-per-second'='100');CREATE TABLE output(id BIGINT) WITH ('connector'='filesystem','format'='json','path'='{output}');INSERT INTO output SELECT id FROM events"
            receipt=api('/sql/sessions/'+session+'/statements',{'sql':sql},status=202);assert not receipt.get('error'),receipt;job=receipt['job_ids'][0]
            wait(lambda:api('/jobs/'+job)['checkpoints'],'initial cut was not ready')
            def operation(id,terminal=True):
                value=api('/operations/'+id)
                return value if not terminal or value['state'] not in ('accepted','running') else None
            def action(kind,key):return api('/jobs/'+job+'/actions',{'action':kind},key,old,202)
            if mode=='history':
                first=action('savepoint','saved-snapshot');completed=wait(lambda:operation(first['id']),'Savepoint did not complete');assert completed['state']=='succeeded',completed
                stop(process,kill=True);process,url=coordinator(True);now=api('/cluster')['instance_id'];assert now!=old
                recovered=api('/operations/'+first['id']);assert recovered['state']=='succeeded' and recovered['revision']==completed['revision'],recovered
                replay=action('savepoint','saved-snapshot');assert replay['id']==first['id'] and replay['snapshot']==completed['snapshot'] and replay['request_instance_id']==old,replay
                api('/jobs/'+job+'/actions',{'action':'stop'},'saved-snapshot',now,409)
                api('/jobs/'+job+'/actions',{'action':'cancel'},'never-admitted',old,409)
                wait(lambda:api('/jobs/'+job)['state']=='running','historical job did not resume')
                final=api('/jobs/'+job+'/actions',{'action':'stop'},'stop-history',now,202);stopped=wait(lambda:operation(final['id']),'Stop did not complete');assert stopped['state']=='succeeded',stopped
                point=stopped['snapshot']['location'];stop(process,kill=True);process,url=coordinator(True)
                assert api('/operations/'+final['id'])['revision']==stopped['revision']
                api('/jobs/restore',{'location':point},'restore-history',now,409)
                current=api('/cluster')['instance_id']
                restored=api('/jobs/restore',{'location':point},'restore-history',current,202)
                done=wait(lambda:operation(restored['id']),'historical Restore did not become ready');assert done['state']=='succeeded',done
                # A successful Restore stays historical even after a later Job failure/cancel.
                restored_job=restored['job_id'];cancel=api('/jobs/'+restored_job+'/actions',{'action':'cancel'},'cleanup-history',current,202)
                wait(lambda:operation(cancel['id']),'history cleanup did not finish')
                stop(process,kill=True)
                original=pathlib.Path(point);hidden=original.with_suffix('.removed');original.rename(hidden)
                try:
                    process,url=coordinator(True)
                    replay=api('/jobs/restore',{'location':point},'restore-history',current,202)
                    assert replay['id']==restored['id'] and replay['job_id']==restored_job and replay['state']=='succeeded',replay
                    assert replay['revision']==done['revision'] and replay['request_instance_id']==current,replay
                    assert len(api('/jobs')['items'])==2
                    # CLI must also replay the exact admitted old-instance key.
                    result=subprocess.run([BIN,'job','restore','--from',point,'--endpoint',url,'--request-key','restore-history','--instance-id',current],capture_output=True,text=True,timeout=20)
                    assert result.returncode==0,(result.stdout,result.stderr)
                finally:hidden.rename(original)
                checks.append({'layout':layout,'fault':'history','terminal_revision_immutable':True,'key_payload_conflict_rejected':True,'restore_replay_without_manifest':True,'cli_old_instance_replay':True})
            else:
                if mode in ('restore','stop-baseline'):
                    first=action('stop','prepare-stop');done=wait(lambda:operation(first['id']),'baseline Stop did not complete');assert done['state']=='succeeded',done;baseline=done['snapshot']
                    if mode=='restore':case['armed']=True
                    restored=api('/jobs/restore',{'location':baseline['location']},'restore-key',old,202);job=restored['job_id']
                    if mode=='stop-baseline':
                        wait(lambda:operation(restored['id']),'Restore did not become ready');case['armed']=True;target=action('stop','target-key')
                    else:target=restored
                elif mode=='checkpoint-periodic':
                    case['armed']=True;assert case['gate'].wait(20),'periodic cut did not arrive';target=action('checkpoint','target-key')
                elif mode=='cancel':
                    case['armed']=True;assert case['gate'].wait(20),'input metric did not arrive';target=action('cancel','target-key');alias=action('cancel','alias-key');assert alias['id']==target['id']
                else:
                    case['armed']=True;target=action(mode.split('-')[0],'target-key')
                assert case['gate'].wait(20),(layout,mode,'fault cut not reached')
                before=api('/operations/'+target['id']);assert before['state'] in ('accepted','running'),before
                if mode.endswith('committed'):assert before['snapshot_id'] is not None,before
                if mode=='checkpoint-periodic':assert before['snapshot_id'] is None,before
                stop(process,kill=True);case['release'].set();command_count=case['commands'].count(target['id']);process,url=coordinator(True)
                resolved=wait(lambda:operation(target['id']),f'{layout}/{mode} did not resolve')
                expected='recovery_required' if mode in ('savepoint-pending','checkpoint-periodic') else 'succeeded'
                assert resolved['state']==expected and int(resolved['revision'])>=int(before['revision']),resolved
                if expected=='recovery_required':assert resolved['snapshot'] is None and resolved['snapshot_id'] is None,resolved
                if mode in ('savepoint-pending','checkpoint-periodic'):assert case['commands'].count(target['id'])==command_count,'original manual request was reissued'
                payload={'location':target['restore_from']} if mode=='restore' else {'action':'checkpoint' if mode=='checkpoint-periodic' else 'stop' if mode.startswith('stop-') else mode.split('-')[0]}
                path='/jobs/restore' if mode=='restore' else '/jobs/'+job+'/actions';replayed=api(path,payload,'restore-key' if mode=='restore' else 'target-key',old,202);assert replayed['id']==target['id'] and replayed['state']==resolved['state'],replayed
                if mode=='cancel':assert api(path,payload,'alias-key',old,202)['id']==target['id']
                api(path,payload,'unknown-key',old,409)
                if mode=='stop-baseline':assert resolved['snapshot']['id']>baseline['id'] and resolved['snapshot']['source_offset']==baseline['source_offset'],resolved
                if mode in ('stop-pending','stop-committed','stop-baseline'):assert api('/jobs/'+job)['state']=='stopped'
                elif mode=='cancel':assert api('/jobs/'+job)['state']=='cancelled'
                else:
                    wait(lambda:(v if (v:=api('/jobs/'+job))['state']=='running' else None),'recovered job did not continue')
                    if mode in ('savepoint-pending','checkpoint-periodic'):
                        current=api('/cluster')['instance_id'];nextop=api('/jobs/'+job+'/actions',{'action':'savepoint'},'new-snapshot',current,202);assert wait(lambda:operation(nextop['id']),'new snapshot was blocked')['state']=='succeeded'
                    current=api('/cluster')['instance_id'];cancel=api('/jobs/'+job+'/actions',{'action':'cancel'},'cleanup',current,202);wait(lambda:operation(cancel['id']),'cleanup cancellation did not finish')
                # Saved terminal control revisions remain immutable on another reboot.
                terminal=api('/operations/'+target['id']);stop(process,kill=True);process,url=coordinator(True);again=api('/operations/'+target['id']);assert again['state']==terminal['state'] and again['revision']==terminal['revision'],again
                checks.append({'layout':layout,'fault':mode,'operation_state':again['state'],'same_operation':True,'old_instance_exact_key_replay':True,'manual_command_not_reissued':mode not in ('savepoint-pending','checkpoint-periodic') or case['commands'].count(target['id'])==command_count})
            stop(process)
            for worker in workers:stop(worker)
            print(layout,mode,'passed',flush=True)
        try:
            for layout in ('whole','pipeline'):
                for mode in ('savepoint-pending','savepoint-committed','checkpoint-periodic','stop-pending','stop-committed','stop-baseline','cancel','restore','history'):scenario(layout,mode)
            report={'status':'passed','scope':'durable control identities, original key/instance, provable snapshot association, Stop/Cancel/Restore across actual Coordinator SIGKILL; SQL session/submission replay is verified separately','checks':checks}
            (ROOT/'test-results/durable-controls-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
        finally:
            for p in reversed(processes):
                try:stop(p)
                except subprocess.TimeoutExpired:p.kill();p.wait(timeout=5)
            for server in servers:server.shutdown();server.server_close()
if __name__=='__main__':main()
