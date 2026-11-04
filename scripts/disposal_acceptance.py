#!/usr/bin/env python3
"""Manual savepoint disposal: live writer ownership, immutable facts and recovery."""
import concurrent.futures
import hashlib
import json
import os
import pathlib
import shutil
import signal
import subprocess
import tempfile
import threading
import urllib.request
import urllib.error
from concurrent_relational_acceptance import ROOT, fixture, wait
from explain_acceptance import call, start


def saved(f, job, action='savepoint'):
    op=f.api('/jobs/'+job+'/actions',{'action':action},202)
    def completed():
        current=f.api('/operations/'+op['id'])
        assert current['state'] not in ['failed','recovery_required'],current
        return current if current['state']=='succeeded' else None
    result=wait(completed,30)
    return result.get('snapshot')


def setup(f, rows=120, rate=40):
    output=f.root/'out'
    sql=f"SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='4194304';CREATE TABLE s(id BIGINT,ts TIMESTAMP(3),WATERMARK FOR ts AS ts-INTERVAL '0' SECOND) WITH ('connector'='datagen','number-of-rows'='{rows}','rows-per-second'='{rate}');CREATE TABLE o(id BIGINT,n BIGINT) WITH ('connector'='filesystem','path'='{output}','format'='json');INSERT INTO o SELECT id,COUNT(*) AS n FROM TABLE(TUMBLE(TABLE s,DESCRIPTOR(ts),INTERVAL '10' SECOND)) GROUP BY id,window_start,window_end"
    job=f.submit(sql)
    wait(lambda:(lambda j:j if int(j['metrics']['input_rows'])>=12 else None)(f.api('/jobs/'+job)))
    first=saved(f,job)
    wait(lambda:(lambda j:j if int(j['metrics']['input_rows'])>=int(first['source_offset'])+12 else None)(f.api('/jobs/'+job)))
    second=saved(f,job)
    return job,first,second,output


def dispose(f, point, key='release-one', expected=200):
    return call(f.endpoint,'/checkpoints/dispose',{'location':point['location']},expected,{'Idempotency-Key':key})


def hashes(output):
    return {str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in output.glob('part-*.json')}


def latest(point):
    return str(max(pathlib.Path(point['location']).parent.glob('checkpoint-*.json')))


def physical(output, count):
    rows=[json.loads(line) for path in output.glob('part-*.json') for line in path.read_text().splitlines()]
    assert sorted((int(r['id']),int(r['n'])) for r in rows)==[(n,1) for n in range(1,count+1)],rows
    return len(rows)


def rpc(base,path,body,expected):
    request=urllib.request.Request(base+path,data=json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    try:
        with urllib.request.urlopen(request,timeout=15) as r:code,value=r.status,json.load(r)
    except urllib.error.HTTPError as error:code,value=error.code,json.load(error)
    assert code==expected,(code,value)
    return value


def main():
    binary=hashlib.sha256((ROOT/'target/debug/lume').read_bytes()).hexdigest()
    checks=[]
    with tempfile.TemporaryDirectory(prefix='lume-disposal-') as temp:
        root=pathlib.Path(temp)
        for mode in ['local','whole','pipeline','durable','durable-pipeline']:
            with fixture(root,mode,rpc_version=18) as f:
                args=start(f,mode)
                job,first,second,output=setup(f)
                before=hashes(output)
                no_key=call(f.endpoint,'/checkpoints/dispose',{'location':first['location']},400)
                assert no_key['code']=='Validation' and pathlib.Path(first['location']).exists()
                receipt=dispose(f,first)
                assert receipt['state']=='disposed' and receipt['key']=='release-one' and int(receipt['reclaimed_files'])>=1
                assert not pathlib.Path(first['location']).exists()
                assert all(pathlib.Path(p).exists() and hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest()==h for p,h in before.items())
                assert all(p['location']!=first['location'] for p in f.api('/jobs/'+job)['checkpoints'])
                with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                    replies=list(pool.map(lambda _:dispose(f,first),range(8)))
                assert replies==[receipt]*8,replies
                conflict=dispose(f,second,expected=409)
                assert conflict['code']=='Conflict'
                current=f.api('/jobs/'+job)
                newest=max(current['checkpoints'],key=lambda p:p['id'])
                assert newest['is_latest'] is True and dispose(f,newest,'latest',409)['code']=='Conflict'
                fake=f.root/'outside';fake.mkdir();outside=fake/'checkpoint-00000000000000000001.json';outside.write_bytes(b'not-owned')
                assert dispose(f,{'location':str(outside)},'outside',409)['code']=='Conflict' and outside.read_bytes()==b'not-owned'
                if mode!='local':
                    assert f.maintenance_requests, 'live disposal bypassed the Worker maintenance handle'
                    observed=f.maintenance_requests[0]
                    invalid=json.loads(json.dumps(observed['request']));invalid['identity']['coordinator_id']='not-owner'
                    assert rpc(observed['upstream'],observed['path'],invalid,409)['code']=='Conflict'
                    invalid=json.loads(json.dumps(observed['request']));invalid['version']=17
                    assert rpc(observed['upstream'],observed['path'],invalid,400)['code']=='Validation'
                if current['state']=='running':saved(f,job,'stop')
                wait(lambda:(lambda j:j if j['state'] in ['stopped','succeeded'] else None)(f.api('/jobs/'+job)))
                if mode in ['durable','durable-pipeline']:
                    f.coordinator.send_signal(signal.SIGINT);f.coordinator.wait(timeout=10);f.coordinator,f.endpoint=f.start(*args)
                    assert all(p['location']!=first['location'] for p in f.api('/jobs/'+job)['checkpoints'])
                    assert dispose(f,first)==receipt
                restored=f.api('/jobs/restore',{'location':latest(second)},202)['job_ids'][0]
                done=wait(lambda:f.job(restored),40)
                assert done['metrics']['input_rows']=='120' and physical(output,120)==120,done
                assert dispose(f,first)==receipt
                # A real pre-maintenance executable can still read the unchanged
                # terminal checkpoint; disposal did not rewrite checkpoint wire.
                old=ROOT/'test-results/lume-pre-disposal'
                old_replay=subprocess.run([str(old),'job','restore','--from',latest(second)],cwd=ROOT,capture_output=True,text=True,timeout=15)
                assert old_replay.returncode==0,(old_replay.stdout,old_replay.stderr)
                assert physical(output,120)==120
                checks.append({'case':'live-'+mode,'receipt':receipt,'original':f.api('/jobs/'+job),'restored':done,'published_before':before,'old_terminal_replay':json.loads(old_replay.stdout),'maintenance_requests':f.maintenance_requests,**f.record()})
                print(mode+' live disposal and exact output passed',flush=True)
        with fixture(root,'read-only-receipt',rpc_version=18) as f:
            start(f,'whole');job,first,second,_=setup(f,10000,40)
            receipt=dispose(f,first,'independent-fact')
            args=['start',*[x for origin in f.origins for x in ['--worker',origin]],'--web-address','127.0.0.1:0','--data-dir',str(f.root/'state')]
            other,endpoint=f.start(*args)
            assert f.api('/jobs',endpoint=endpoint)['items']==[] and f.api('/jobs/'+job)['state']=='running'
            read_only=call(endpoint,'/checkpoints/dispose',{'location':first['location']},200,{'Idempotency-Key':'independent-fact'})
            assert read_only==receipt and f.api('/jobs',endpoint=endpoint)['items']==[]
            assert call(endpoint,'/checkpoints/dispose',{'location':second['location']},409,{'Idempotency-Key':'no-writer-proof'})['code']=='Conflict'
            assert pathlib.Path(second['location']).exists()
            f.api('/jobs/'+job+'/actions',{'action':'cancel'},202);wait(lambda:f.job(job,'cancelled'))
            checks.append({'case':'completed-fact-replays-without-job-history-or-writer-ownership','receipt':receipt,'read_only':read_only,**f.record()})
        for mode in ['lost-worker-reply','coordinator-loss']:
            injected=threading.Event()
            def maintenance(phase,body,reply,f,server):
                if phase=='after' and not injected.is_set() and reply.get('version')==18:
                    injected.set()
                    if mode=='coordinator-loss':f.coordinator.kill();f.coordinator.wait(timeout=10)
                    return False
            with fixture(root,mode,rpc_version=18,on_maintenance=maintenance) as f:
                args=start(f,'whole')
                job,first,second,output=setup(f)
                try:dispose(f,first,mode,500)
                except (urllib.error.URLError,ConnectionError,TimeoutError):assert mode=='coordinator-loss'
                assert injected.is_set() and not pathlib.Path(first['location']).exists()
                if mode=='coordinator-loss':
                    wait(f.idle,15);f.coordinator,f.endpoint=f.start(*args)
                receipt=dispose(f,first,mode)
                assert dispose(f,first,mode)==receipt
                if mode=='lost-worker-reply':
                    state=f.api('/jobs/'+job)['state']
                    if state=='running':saved(f,job,'stop')
                    wait(lambda:(lambda j:j if j['state'] in ['stopped','succeeded'] else None)(f.api('/jobs/'+job)))
                replay=f.api('/jobs/restore',{'location':latest(second)},202)['job_ids'][0]
                done=wait(lambda:f.job(replay),40);assert physical(output,120)==120
                checks.append({'case':mode,'receipt':receipt,'restored':done,'maintenance_requests':f.maintenance_requests,**f.record()})
                print(mode+' original receipt recovered',flush=True)
        old=ROOT/'test-results/lume-pre-disposal'
        with fixture(root,'old-worker',rpc_version=18,worker_binary=old) as f:
            start(f,'whole');job,first,second,output=setup(f,1000,40)
            assert dispose(f,first,'old-active',409)['code']=='Conflict' and pathlib.Path(first['location']).exists()
            saved(f,job,'stop');wait(lambda:(lambda j:j if j['state']=='stopped' else None)(f.api('/jobs/'+job)))
            receipt=dispose(f,first,'old-offline')
            assert not pathlib.Path(first['location']).exists()
            checks.append({'case':'actual-pre-v18-writer-needs-retirement-then-offline-disposal','receipt':receipt,**f.record()})
        with fixture(root,'cli',rpc_version=18) as f:
            start(f,'local');job,first,second,_=setup(f,1000,40)
            cli=subprocess.run([str(ROOT/'target/debug/lume'),'checkpoint','dispose','--endpoint',f.endpoint,'--from',first['location'],'--request-key','documented-cli'],cwd=ROOT,capture_output=True,text=True,timeout=35)
            assert cli.returncode==0 and json.loads(cli.stdout)['state']=='disposed',(cli.stdout,cli.stderr)
            saved(f,job,'stop');wait(lambda:(lambda j:j if j['state']=='stopped' else None)(f.api('/jobs/'+job)))
            offline=subprocess.run([str(ROOT/'target/debug/lume'),'checkpoint','dispose','--from',first['location'],'--request-key','documented-cli'],cwd=ROOT,capture_output=True,text=True,timeout=15)
            assert offline.returncode==0 and json.loads(cli.stdout)==json.loads(offline.stdout),(offline.stdout,offline.stderr)
            checks.append({'case':'remote-and-offline-cli-use-original-receipt','receipt':json.loads(cli.stdout),**f.record()})
        if os.environ.get('LUME_DISPOSAL_FAULTS')=='1':
            from disposal_faults import run
            checks.extend(run(root))
    assert hashlib.sha256((ROOT/'target/debug/lume').read_bytes()).hexdigest()==binary
    (ROOT/'test-results/disposal-acceptance.json').write_text(json.dumps({'binary_sha256':binary,'checks':checks},indent=2)+'\n')
    print(str(len(checks))+' savepoint disposal scenarios passed',flush=True)


if __name__=='__main__':main()
