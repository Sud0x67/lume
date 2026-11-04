#!/usr/bin/env python3
"""Real Worker death, same-Job automatic recovery and bounded cancellation."""
import json, os, pathlib, select, signal, subprocess, tempfile, time, urllib.error, urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1]
BIN=str(ROOT/'target/debug/lume')

def main():
    with tempfile.TemporaryDirectory(prefix='lume-restart-') as directory:
        root=pathlib.Path(directory); processes=[]; evidence=[]
        def start(*args,worker=False):
            p=subprocess.Popen([BIN,*args],cwd=ROOT,stdout=subprocess.PIPE,stderr=open(root/f'process-{len(processes)}.log','w'),text=True);processes.append(p)
            assert select.select([p.stdout],[],[],20)[0],('startup timeout',args)
            line=p.stdout.readline().strip();prefix='Lume Worker ' if worker else 'Lume Console '
            assert line.startswith(prefix),(line,args,p.poll());return p,line[len(prefix):]
        def stop(p,kill=False):
            if p.poll() is None:
                p.send_signal(signal.SIGKILL if kill else signal.SIGINT)
                try:p.wait(timeout=10)
                except subprocess.TimeoutExpired:p.kill();p.wait();raise AssertionError('shutdown timeout')
        def wait(poll,message,seconds=40):
            until=time.monotonic()+seconds
            while time.monotonic()<until:
                value=poll()
                if value:return value
                time.sleep(.025)
            raise AssertionError(message)
        def call(base,path,body=None,status=200):
            request=urllib.request.Request(base+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
            try:
                with urllib.request.urlopen(request,timeout=12) as r:code,data=r.status,r.read()
            except urllib.error.HTTPError as e:code,data=e.code,e.read()
            result=json.loads(data);assert code==status,(path,code,result);return result
        def group(n,*,pipeline=True,attempts=2,delay=500):
            workers=[start('worker','--rpc-address','127.0.0.1:0','--slots','2',worker=True) for _ in range(n)]
            args=['start',*(['--pipeline'] if pipeline else []),'--restart-attempts',str(attempts),'--restart-delay-ms',str(delay),'--web-address','127.0.0.1:0','--data-dir',str(root/f'state-{len(processes)}')]
            for _,url in workers:args+=['--worker',url]
            p,url=start(*args)
            return workers,p,url
        def submit(url,name,*,periodic=True,rows=200):
            session=call(url,'/api/v1/sql/sessions',{})['id'];output=root/name
            sql=("SET 'execution.checkpointing.interval'='80 ms';" if periodic else '')+f"SET 'lume.state.backend'='disk'; SET 'lume.memory.limit'='4194304'; CREATE TABLE events(id BIGINT) WITH ('connector'='datagen','rows-per-second'='40','number-of-rows'='{rows}'); CREATE TABLE output(id BIGINT) WITH ('connector'='filesystem','path'='{output}','format'='json'); INSERT INTO output SELECT id FROM events"
            r=call(url,'/api/v1/sql/sessions/'+session+'/statements',{'sql':sql},202);assert not r.get('error'),r
            return r['job_ids'][0],output
        def job(url,id):return call(url,'/api/v1/jobs/'+id)
        def checkpointed(url,id):
            j=job(url,id);assert j['state']!='failed',j
            return j if j['checkpoints'] else None
        def ready(url,id):
            j=job(url,id);assert j['state']!='failed',j
            return j if j['restarts'] and j['restarts'][-1]['ready_at'] else None
        def complete(url,id,output,rows):
            def poll():
                j=job(url,id);assert j['state']!='failed',j
                return j if j['state']=='succeeded' else None
            j=wait(poll,'automatic recovery did not finish')
            actual=sorted(int(json.loads(line)['id']) for p in output.glob('*.json') for line in p.read_text().splitlines())
            assert actual==list(range(1,rows+1)),(len(actual),actual)
            assert len(call(url,'/api/v1/jobs')['items'])>=1
            return j
        def clean(workers,coordinator):
            stop(coordinator)
            for p,_ in workers:stop(p)
        try:
            # Three workers: a dead Source is replaced by the unused Worker.
            workers,coordinator,url=group(3)
            id,output=submit(url,'source-loss')
            initial=wait(lambda:checkpointed(url,id),'no checkpoint before Source failure')
            source=next(p for p in initial['placements'] if p['role']=='source')
            stop(next(p for p,_ in workers if p.pid==source['process_id']),kill=True)
            resumed=wait(lambda:ready(url,id),'Source failure was not automatically recovered')
            assert resumed['restart_count']==1 and resumed['id']==id
            assert source['worker_id'] not in {p['worker_id'] for p in resumed['placements']}
            assert {p['attempt_id'] for p in resumed['placements']}.isdisjoint(p['attempt_id'] for p in initial['placements'])
            subprocess.run(['npm','exec','--','playwright','test','restart.spec.ts','--output',str(root/'browser-artifacts')],cwd=ROOT/'web/lume-console',env={**os.environ,'LUME_TEST_URL':url,'LUME_RESTART_JOB':id},check=True,timeout=60)
            final=complete(url,id,output,200);assert final['restart_count']==1
            assert len(call(url,'/api/v1/jobs')['items'])==1
            evidence.append('real Source Worker SIGKILL redeploys the same Job on surviving Workers with fresh bindings; 200 unique physical rows, no manual Restore, and actual restart history in Console')

            # Replace the Compute process at exactly its old address. A cached
            # incarnation must never bind an old Attempt to the replacement.
            id,output=submit(url,'compute-replacement',rows=160)
            initial=wait(lambda:checkpointed(url,id),'no checkpoint before Compute failure')
            compute=next(p for p in initial['placements'] if p['role']=='compute')
            index=next(i for i,(p,_) in enumerate(workers) if p.pid==compute['process_id'])
            old,origin=workers[index];stop(old,kill=True)
            workers[index]=start('worker','--rpc-address',origin.removeprefix('http://'),'--slots','2',worker=True)
            call(origin,'/rpc/v3/tasks/'+compute['attempt_id']+'/exchange',{'request':{'identity':{'worker_instance':compute['worker_id'],'coordinator_id':'stale'},'ack':0,'cancel':False,'command':None,'callback_error':None},'command':None},409)
            resumed=wait(lambda:ready(url,id),'replacement incarnation was not adopted for new execution')
            assert resumed['restart_count']==1 and any(p['process_id']==workers[index][0].pid for p in resumed['placements']),resumed
            complete(url,id,output,160)
            evidence.append('real Compute Worker SIGKILL and same-address replacement refreshes only new placements; old controls reject, and disk state/Source cut publish exactly 160 physical rows')

            # Source replacement can surface a stale-producer conflict through
            # Compute before the Source control response notices its new process.
            id,output=submit(url,'bounded-retries',rows=240)
            initial=wait(lambda:checkpointed(url,id),'no checkpoint before retry-budget case')
            for number,role in ((1,'source'),(2,'compute')):
                current=job(url,id)
                placement=next(p for p in current['placements'] if p['role']==role)
                index=next(i for i,(p,_) in enumerate(workers) if p.pid==placement['process_id'])
                old,origin=workers[index];stop(old,kill=True)
                workers[index]=start('worker','--rpc-address',origin.removeprefix('http://'),'--slots','2',worker=True)
                resumed=wait(lambda:(j if (j:=ready(url,id)) and j['restart_count']==number and all(p['attempt_id']!=placement['attempt_id'] for p in j['placements']) else None),'repeated fault did not recover')
                assert any(p['process_id']==workers[index][0].pid for p in resumed['placements']),resumed
            placement=next(p for p in resumed['placements'] if p['role']=='source')
            stop(next(p for p,_ in workers if p.pid==placement['process_id']),kill=True)
            failed=wait(lambda:(j if (j:=job(url,id))['state']=='failed' else None),'retry budget did not terminate the job')
            assert failed['restart_count']==2 and failed['restart_policy']['attempts']==2,failed
            published=sorted(int(json.loads(line)['id']) for p in output.glob('*.json') for line in p.read_text().splitlines())
            assert published==list(range(1,len(published)+1)),published
            evidence.append('immediate Source and Compute process replacements recover twice with new bindings; a third actual Worker SIGKILL exhausts the configured budget and preserves a unique physical prefix')
            clean(workers,coordinator)

            # The same application scheduler also handles a complete-plan Worker.
            workers,coordinator,url=group(2,pipeline=False)
            id,output=submit(url,'whole-plan-loss',rows=100)
            initial=wait(lambda:checkpointed(url,id),'no complete-plan checkpoint')
            stop(next(p for p,_ in workers if p.pid==initial['placement']['process_id']),kill=True)
            resumed=wait(lambda:ready(url,id),'complete-plan job was not restarted')
            assert len(resumed['placements'])==1 and resumed['restart_count']==1
            complete(url,id,output,100);clean(workers,coordinator)
            evidence.append('complete-plan Worker SIGKILL uses the same application retry policy and resumes on the spare Worker with exactly 100 physical rows')

            # Cancellation wins while Recovering, even with a long configured delay.
            workers,coordinator,url=group(2,delay=5000)
            id,_=submit(url,'cancel-backoff')
            initial=wait(lambda:checkpointed(url,id),'no checkpoint before cancellation case')
            source=next(p for p in initial['placements'] if p['role']=='source')
            stop(next(p for p,_ in workers if p.pid==source['process_id']),kill=True)
            wait(lambda:job(url,id)['state']=='recovering','no restart backoff state')
            before=time.monotonic();op=call(url,'/api/v1/jobs/'+id+'/actions',{'action':'cancel'},202)
            wait(lambda:job(url,id)['state']=='cancelled','backoff cancellation did not finish',3)
            assert time.monotonic()-before<2
            j=job(url,id);assert j['restarts'][0]['started_at'] is None and j['placements']==[]
            assert call(url,'/api/v1/operations/'+op['id'])['state']=='succeeded'
            clean(workers,coordinator)
            evidence.append('Cancel during real recovery backoff completes within two seconds and deploys no replacement task')

            # An absent cut cannot silently turn latest/group Kafka or a mutable
            # file listing into a newly selected input on retry.
            workers,coordinator,url=group(2)
            id,output=submit(url,'no-checkpoint',periodic=False,rows=200)
            initial=wait(lambda:(j if len((j:=job(url,id))['placements'])==2 else None),'graph did not deploy')
            source=next(p for p in initial['placements'] if p['role']=='source')
            stop(next(p for p,_ in workers if p.pid==source['process_id']),kill=True)
            failed=wait(lambda:(j if (j:=job(url,id))['state']=='failed' else None),'no-cut failure did not finish')
            assert failed['restarts'][0]['started_at'] is None and failed['error']['code']=='NotFound',failed
            assert not list(output.glob('*.json'))
            clean(workers,coordinator)
            evidence.append('failure before the first durable checkpoint fails closed without reselecting input boundaries or deploying a new attempt')
            report={'status':'passed','scope':'bounded I/O-failure automatic restart while Coordinator remains alive; shared filesystem and latest durable cut; not Coordinator crash recovery, HA or multi-input recovery','checks':evidence}
            (ROOT/'test-results/restart-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
        finally:
            for p in reversed(processes):stop(p)

if __name__=='__main__':main()
