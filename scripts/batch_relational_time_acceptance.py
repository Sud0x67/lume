#!/usr/bin/env python3
"""Actual batch-window stages, fixed-input recomputation and commit recovery."""
import collections
import datetime
import json
import pathlib
import shutil
import signal
import subprocess
import tempfile
import threading
import urllib.request
import urllib.error
from concurrent_relational_acceptance import ROOT, fixture, wait
from shared_cte_acceptance import stage, coordinator
from flink_relational_time_acceptance import sha
from explain_acceptance import call

OUT=ROOT/'test-results'
BIN=ROOT/'target/debug/lume'
OLD=OUT/'lume-pre-batch-rel-time'
BASE=1735689600000


def sql(source,out,kind='TUMBLE',p=4,shared=True,distinct=False):
    sizes={'TUMBLE':"INTERVAL '10' SECOND",'HOP':"INTERVAL '2' SECOND,INTERVAL '10' SECOND",'CUMULATE':"INTERVAL '2' SECOND,INTERVAL '10' SECOND"}[kind]
    tables=''.join(f"CREATE TABLE {name}(n BIGINT,raw_ts STRING,ts AS CAST(raw_ts AS TIMESTAMP(3))) WITH ('connector'='filesystem','path'='{source}','format'='json');" for name in ['a','b'])
    cte='q AS (SELECT n,ts FROM a),c AS (SELECT n,ts FROM q UNION ALL SELECT n,ts FROM q)' if shared else 'c AS (SELECT n,ts FROM a UNION ALL SELECT n,ts FROM b)'
    return f"SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='{p}';SET 'lume.memory.limit'='4194304';"+tables+f"CREATE TABLE o(ws TIMESTAMP(3),we TIMESTAMP(3),c BIGINT,s BIGINT) WITH ('connector'='filesystem','path'='{out}','format'='json');INSERT INTO o WITH {cte} SELECT {'DISTINCT ' if distinct else ''}window_start,window_end,COUNT(*),SUM(n) FROM TABLE({kind}(TABLE c,DESCRIPTOR(ts),{sizes})) GROUP BY window_start,window_end"


def expected(kind):
    groups=collections.defaultdict(list)
    for _ in range(2):
        for n,t in [(1,1),(2,5),(3,11)]:
            if kind=='TUMBLE':windows=[(t//10*10,t//10*10+10)]
            elif kind=='HOP':windows=[(s,s+10) for s in range(t//2*2-8,t//2*2+1,2)]
            else:
                begin=t//10*10;windows=[(begin,end) for end in range(t//2*2+2,begin+11,2)]
            for w in windows:groups[w].append(n)
    return collections.Counter((BASE+start*1000,BASE+end*1000,len(ns),sum(ns)) for (start,end),ns in groups.items())


def verify(done,out,kind,raw):
    assert done['metrics']['input_rows']==str(raw),done['metrics']
    def ms(s):return int(datetime.datetime.fromisoformat(s).replace(tzinfo=datetime.timezone.utc).timestamp()*1000)
    rows=collections.Counter((ms(r[0]),ms(r[1]),int(r[2]),int(r[3])) for r in done['rows'])
    assert rows==expected(kind),(rows,expected(kind))
    physical=collections.Counter((ms(r['ws']),ms(r['we']),int(r['c']),int(r['s'])) for path in out.glob('part-*.json') for line in path.read_text().splitlines() if (r:=json.loads(line)))
    assert physical==expected(kind),(physical,expected(kind))
    assert all(s['phase']=='completed' for s in done['relational_stages']),done
    point=done['checkpoints'][-1];payload=json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload'])
    assert payload['version']==11 and payload['plan']['wire_version']==7 and payload['relation_cut']['input_rows']==raw
    return {'payload':payload,'output_sha256':{str(p):sha(p) for p in out.glob('part-*.json')}}


def main():
    binary=sha(BIN);checks=[]
    modes=['tumble-single','hop-single','cumulate-single','tumble-hash','hop-broadcast','cumulate-distinct','corrupt','adopt','restart','decision','committed']
    with tempfile.TemporaryDirectory(prefix='lume-batch-rel-time-') as tmp:
        root=pathlib.Path(tmp)
        for mode in modes:
            held,release,injected=threading.Event(),threading.Event(),threading.Event()
            kind='HOP' if mode.startswith('hop') else 'CUMULATE' if mode.startswith('cumulate') else 'TUMBLE'
            p=1 if mode.endswith('single') else 4
            broadcast=mode in ['hop-broadcast','restart']
            targets={};sources=[]
            def remove_sources():
                for path in sources:path.unlink(missing_ok=True)
            def deploy(request,f,server):
                if stage(request)!=targets.get('final') or injected.is_set():return
                if mode=='restart':injected.set();held.set();assert release.wait(25);return
                if mode!='corrupt':return
                injected.set()
                folder=pathlib.Path(request['base']['checkpoint_root'])/request['base']['job_id']/'relations'
                for path in folder.glob('stage-*/sealed.json'):
                    artifact=json.loads(json.loads(path.read_text())['payload']);assert artifact['version']==7
                    data=artifact['data']
                    files=[data['table']] if 'table' in data else data.get('hash',[])
                    for file in files:(path.parent/file['file']).write_bytes(b'corrupt')
                (sources[0].parent/'late.jsonl').write_text('{"n":99,"raw_ts":"2025-01-01 00:00:09.000"}\n')
            def exchange(request,reply,f,server):
                if mode not in ['adopt','decision','committed'] or injected.is_set():return True
                event='finished' if mode=='adopt' else 'decided' if mode=='decision' else 'committed'
                target=targets.get('source') if mode=='adopt' else targets.get('final')
                if stage(request)!=target or not any(e['event']['type']==event for e in reply.get('receipt',reply).get('events',[])):return True
                injected.set();server.worker.kill();server.worker.wait(timeout=5);remove_sources()
                if mode!='adopt':shutil.rmtree(pathlib.Path(request['base']['checkpoint_root'])/request['base']['job_id']/'relations')
                return False
            try:
                with fixture(root,mode,workers=1 if p==1 else 2,slots=1,memory=16*1024*1024,rpc_version=23,broadcast=broadcast,on_deploy=deploy,on_exchange=exchange) as f:
                    f.coordinator.send_signal(signal.SIGINT);f.coordinator.wait(timeout=10)
                    args=coordinator(f,0 if mode in ['decision','committed'] else 2,broadcast)
                    f.coordinator,f.endpoint=f.start(*args)
                    data=f.root/'input';data.mkdir();path=data/'input.jsonl';sources.append(path)
                    path.write_text(''.join(json.dumps({'n':n,'raw_ts':f'2025-01-01 00:00:{t:02}.000'})+'\n' for n,t in [(1,1),(2,5),(3,11)]))
                    out=f.root/'out';text=sql(data,out,kind,p,shared=mode!='tumble-hash',distinct=mode=='cumulate-distinct')
                    before=f.workers();explain=f.api('/sql/explain',{'sql':text})['plans'][0]
                    assert f.api('/jobs')['items']==[] and f.workers()==before
                    targets['final']=int(next(n['id'] for n in explain['nodes'] if n['label']=='Finalize').split('-')[-1])
                    targets['source']=0
                    job=f.submit(text)
                    if mode=='restart':
                        assert held.wait(20);f.coordinator.kill();f.coordinator.wait(timeout=10);remove_sources();release.set()
                        f.coordinator,f.endpoint=f.start(*coordinator(f,0,False))
                    done=wait(lambda:f.job(job),80)
                    proof=verify(done,out,kind,6 if mode=='tumble-hash' else 3)
                    record_path=f.root/'state/checkpoints'/job/'batch-graph.json'
                    envelope=json.loads(record_path.read_text());assert envelope['version']==11
                    record=json.loads(envelope['payload']);assert record['plan']['wire_version']==7
                    if mode=='restart':assert done['batch_recovery']['coordinator_recoveries']==1 and record['layout']=='broadcast' and done['batch_recovery']['retry_limit']==2
                    counts=collections.Counter(stage(r['deployment']) for r in f.requests if isinstance(r['deployment']['action'],dict))
                    if mode=='corrupt':assert injected.is_set() and counts[0]>=2 and done['batch_recovery']['retries']>=1,counts
                    if mode=='adopt':assert injected.is_set() and counts[0]==1 and done['batch_recovery']['retries']==1,counts
                    if mode in ['decision','committed']:assert injected.is_set() and done['batch_recovery']['retries']==0
                    if mode=='tumble-single':
                        from disposal_acceptance import rpc
                        baseline=next(r['deployment'] for r in f.requests if r['deployment']['action']=='prepare')
                        admitted=f.workers()[0]['admitted_tasks'];bad_requests=[]
                        for name,mutate in [
                            ('profile',lambda r:r.__setitem__('profile',6)),
                            ('parallelism-zero',lambda r:r.__setitem__('parallelism',0)),
                            ('parallelism-overflow',lambda r:r.__setitem__('parallelism',33)),
                            ('plan-relabel',lambda r:r['base']['plan'].__setitem__('wire_version',6)),
                            ('distinct-without-distinct',lambda r:r.__setitem__('parallel_distinct',True)),
                            ('restore-on-prepare',lambda r:r['base'].__setitem__('restore_from',done['checkpoints'][-1]['location'])),
                            ('invalid-stage',lambda r:r.__setitem__('action',{'execute':{'generation':'missing','stage':65535,'inputs':[]}})),
                            ('invalid-ports',lambda r:r.__setitem__('action',{'execute':{'generation':'missing','stage':targets['final'],'inputs':[]}})),
                        ]:
                            request=json.loads(json.dumps(baseline));request['base']['attempt_id']='invalid-'+name;mutate(request)
                            if name=='plan-relabel':
                                req=urllib.request.Request(f.servers[0].upstream+'/rpc/v23/tasks/deploy',data=json.dumps(request).encode(),headers={'Content-Type':'application/json'})
                                try:urllib.request.urlopen(req,timeout=10);raise AssertionError('invalid Plan6 admitted')
                                except urllib.error.HTTPError as e:
                                    message=e.read().decode();assert e.code==422 and 'unknown field' in message,(e.code,message)
                                    error={'status':e.code,'message':message}
                            else:
                                error=rpc(f.servers[0].upstream,'/rpc/v23/tasks/deploy',request,400)
                                assert error['code']=='Validation',error
                            assert f.workers()[0]['admitted_tasks']==admitted
                            bad_requests.append({'case':name,'error':error})
                        proof['rejected_deployments']=bad_requests
                        remove_sources();shutil.rmtree(f.root/'state/checkpoints'/job/'relations')
                        for _ in range(2):
                            restored_id=f.api('/jobs/restore',{'location':done['checkpoints'][-1]['location']},202)['job_ids'][0]
                            restored=wait(lambda:f.job(restored_id),40)
                            assert restored['rows']==done['rows'] and restored['output_files']==done['output_files']
                            assert {str(p):sha(p) for p in out.glob('part-*.json')}==proof['output_sha256']
                            assert all(r['deployment']['action']=='restore_final' for r in f.requests if r['deployment']['base']['job_id']==restored_id)
                        f.coordinator.send_signal(signal.SIGINT);f.coordinator.wait(timeout=10)
                        old=subprocess.run([str(OLD),*args],cwd=ROOT,capture_output=True,text=True,timeout=15)
                        assert old.returncode!=0 and ('unknown batch journal version' in old.stderr or 'relational graph checksum/version mismatch' in old.stderr),(old.stdout,old.stderr)
                        f.coordinator,f.endpoint=f.start(*args)
                    checks.append({'case':mode,'done':done,'proof':proof,'stage_attempt_counts':dict(counts),'explain':explain,**f.record(allow_stopped=mode in ['adopt','decision','committed'])})
                    print(mode,'batch relational window passed',flush=True)
            finally:release.set()
        with fixture(root,'old-worker',worker_binary=OLD,rpc_version=23) as f:
            sid=f.api('/sql/sessions',{})['id'];before=f.workers()
            result=f.api('/sql/sessions/'+sid+'/statements',{'sql':sql(f.root/'not-present',f.root/'out')},422)
            assert result['code']=='UnsupportedFeature' and not result.get('job_ids') and f.api('/jobs')['items']==[] and f.workers()==before,result
            checks.append({'case':'actual-worker22-rejected-before-input','error':result,**f.record()})
    assert sha(BIN)==binary
    (OUT/'batch-rel-time-acceptance.json').write_text(json.dumps({'status':'passed','binary_sha256':binary,'historical_binary_sha256':sha(OLD),'checks':checks},ensure_ascii=False,indent=2)+'\n')
    print(len(checks),'batch relational window process scenarios passed',flush=True)


if __name__=='__main__':main()
