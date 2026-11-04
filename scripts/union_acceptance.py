#!/usr/bin/env python3
"""Actual v15 Workers: UNION DAG, frozen inputs, publication and crash recovery."""
import decimal
import hashlib
import json
import os
import pathlib
import shutil
import signal
import subprocess
import tempfile
import threading
from concurrent_relational_acceptance import ROOT, fixture, wait


def stage(request):
    a=request['action']
    return a.get('execute',{}).get('stage') if isinstance(a,dict) else None


def coordinator(f, retries=2, broadcast=False):
    args=['start','--batch-stages','--batch-retries',str(retries)]
    if broadcast:args.append('--batch-broadcast')
    for origin in f.origins:args+=['--worker',origin]
    return args+['--web-address','127.0.0.1:0','--data-dir',str(f.root/'state')]


def main():
    checks=[]
    legacy=pathlib.Path(os.environ.get('LUME_PRE_V15_BINARY',str(ROOT/'test-results/lume-pre-v15')))
    old_reader={'status':'not_run','reason':'provide LUME_PRE_V15_BINARY for historical executable test'}
    with tempfile.TemporaryDirectory(prefix='lume-union-') as tmp:
        root=pathlib.Path(tmp)
        for mode in ['normal','corrupt','adopt','restart','decision','committed']:
            injected,held,release=threading.Event(),threading.Event(),threading.Event()
            sources=[]
            def remove_sources():
                for p in sources:p.unlink(missing_ok=True)
            def deploy(request,f,server):
                if injected.is_set():return
                target=4 if mode=='corrupt' else 5
                if stage(request)!=target:return
                if mode=='restart':
                    injected.set();held.set();assert release.wait(20);return
                if mode!='corrupt':return
                injected.set()
                base=request['base'];action=request['action']['execute']
                parent=action['inputs'][0]
                folder=pathlib.Path(base['checkpoint_root'])/base['job_id']/'relations'
                for ref in [parent, next(r['deployment']['action']['execute'] for r in f.requests if stage(r['deployment'])==1)['inputs'][0]]:
                    sealed=folder/f'stage-{ref["stage"]}-{ref["attempt"]}'
                    artifact=json.loads(json.loads((sealed/'sealed.json').read_text())['payload'])
                    assert artifact['version']==4 and artifact['cut']['version']==2
                    (sealed/artifact['data']['table']['file']).write_bytes(b'corrupt')
                (sources[0].parent/'late.jsonl').write_text('{"k":99}\n')
            def exchange(request,reply,f,server):
                target,event=(4,'finished') if mode=='adopt' else (5,'decided' if mode=='decision' else 'committed')
                if mode not in ['adopt','decision','committed'] or injected.is_set() or stage(request)!=target:return True
                if not any(e['event']['type']==event for e in reply.get('receipt',reply).get('events',[])):return True
                injected.set();server.worker.kill();server.worker.wait(timeout=5);remove_sources()
                if mode!='adopt':shutil.rmtree(pathlib.Path(request['base']['checkpoint_root'])/request['base']['job_id']/'relations')
                return False
            try:
                # The frozen v15 fault stages have one final reducer. P4 root
                # DISTINCT now routes to v17; its exact stages/faults are tested
                # by parallel_distinct_acceptance.py, including UNION inputs.
                with fixture(root,mode,rpc_version=15,on_deploy=deploy,on_exchange=exchange,broadcast=(mode=='restart')) as f:
                    f.coordinator.send_signal(signal.SIGINT);f.coordinator.wait(timeout=10)
                    args=coordinator(f,retries=0 if mode in ['decision','committed'] else 2,broadcast=(mode=='restart'))
                    f.coordinator,f.endpoint=f.start(*args)
                    for side,rows in [('left',[1,1,2]),('right',[2,3])]:
                        directory=f.root/side;directory.mkdir();p=directory/'input.jsonl'
                        p.write_text(''.join(json.dumps({'k':k})+'\n' for k in rows));sources.append(p)
                    text=f"SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='1';CREATE TABLE l(k INT) WITH ('connector'='filesystem','path'='{sources[0].parent}','format'='json');CREATE TABLE r(k INT) WITH ('connector'='filesystem','path'='{sources[1].parent}','format'='json');CREATE TABLE o(k INT,d DECIMAL(38,2)) WITH ('connector'='filesystem','path'='{f.root/'out'}','format'='json');INSERT INTO o SELECT k,CAST('12345678901234567890.12' AS DECIMAL(38,2)) AS d FROM l UNION SELECT k,CAST('12345678901234567890.12' AS DECIMAL(38,2)) AS d FROM r ORDER BY 1"
                    job=f.submit(text)
                    if mode=='restart':
                        assert held.wait(20);f.coordinator.kill();f.coordinator.wait(timeout=10)
                        remove_sources();release.set();args=coordinator(f,0,broadcast=False)
                        f.coordinator,f.endpoint=f.start(*args)
                    done=wait(lambda:f.job(job),60)
                    assert done['rows']==[[str(k),'12345678901234567890.12'] for k in [1,2,3]],done
                    assert done['metrics']['input_rows']=='5' and done['metrics']['output_rows']=='3',done
                    stages=done['relational_stages']
                    assert [s['label'] for s in stages]==['Input','Kernel','Input','Kernel','Union All','Finalize'],stages
                    assert all(s['phase']=='completed' for s in stages),stages
                    assert len(done['output_files'])==1
                    lines=[json.loads(line,parse_float=decimal.Decimal) for line in pathlib.Path(done['output_files'][0]).read_text().splitlines()]
                    assert [(str(r['k']),str(r['d'])) for r in lines]==[(str(k),'12345678901234567890.12') for k in [1,2,3]],lines
                    counts={i:len({r['deployment']['base']['attempt_id'] for r in f.requests if stage(r['deployment'])==i}) for i in range(6)}
                    assert counts[2]==1,counts
                    if mode=='corrupt':assert injected.is_set() and counts[0]==counts[1]==2,counts
                    if mode=='adopt':assert counts[4]==1 and done['batch_recovery']['retries']==1,(counts,done['batch_recovery'])
                    if mode=='restart':assert done['batch_recovery']['retry_limit']==2,done
                    if mode in ['decision','committed']:assert injected.is_set() and done['batch_recovery']['retries']==0,done
                    registry=f.root/'state/checkpoints'/job/'batch-graph.json'
                    envelope=json.loads(registry.read_text());assert envelope['version']==8
                    assert hashlib.sha256(envelope['payload'].encode()).hexdigest()==envelope['sha256']
                    record=json.loads(envelope['payload']);assert record['plan']['wire_version']==3
                    if mode=='restart':assert record['layout']=='broadcast',record
                    if mode=='normal':
                        assert len({s['process_id'] for s in stages})==2,stages
                        subprocess.run(['npm','exec','--','playwright','test','union.spec.ts','--output',str(root/'browser')],cwd=ROOT/'web/lume-console',env={**os.environ,'LUME_TEST_URL':f.endpoint,'LUME_UNION_JOB':job},check=True,timeout=60)
                        f.coordinator.send_signal(signal.SIGINT);f.coordinator.wait(timeout=10)
                        if legacy.is_file():
                            old=subprocess.run([str(legacy),*args],cwd=ROOT,capture_output=True,text=True,timeout=15)
                            assert old.returncode!=0 and 'unknown batch journal version' in old.stderr,(old.stdout,old.stderr)
                            old_restore=subprocess.run([str(legacy),'job','restore','--from',done['checkpoints'][-1]['location']],cwd=ROOT,capture_output=True,text=True,timeout=15)
                            assert old_restore.returncode!=0 and 'unknown checkpoint payload version' in old_restore.stderr,(old_restore.stdout,old_restore.stderr)
                            old_reader={'checkpoint_stderr':old_restore.stderr,'status':'passed','sha256':hashlib.sha256(legacy.read_bytes()).hexdigest(),'stderr':old.stderr,'graph':envelope}
                        f.coordinator,f.endpoint=f.start(*args)
                        history=f.job(job);assert history and history['rows']==done['rows'] and history['relational_stages']==stages,history
                        remove_sources();shutil.rmtree(f.root/'state/checkpoints'/job/'relations')
                        for _ in range(2):
                            replay=f.api('/jobs/restore',{'location':done['checkpoints'][-1]['location']},202)['job_ids'][0]
                            restored=wait(lambda:f.job(replay));assert restored['rows']==done['rows'] and restored['output_files']==done['output_files'],restored
                            assert [n['label'] for n in restored['graph']['nodes']]==['Finalize'],restored
                    checks.append({'case':mode,'done':done,'stage_attempt_counts':counts,**f.record(allow_stopped=mode in ['adopt','decision','committed'])})
                    print(mode+' UNION passed',flush=True)
            finally:release.set()
        with fixture(root,'one_slot',workers=1,slots=1,memory=16*1024*1024,rpc_version=15) as f:
            for p in [1,4]:
                job=f.submit(f"SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='{p}';SET 'lume.memory.limit'='4194304';SELECT COUNT(*) FROM (VALUES (1),(1) UNION ALL VALUES (2),(2),(2)) u")
                done=wait(lambda:f.job(job));assert done['rows']==[['5']] and done['metrics']['input_rows']=='5',done
                checks.append({'case':f'one_slot_p{p}','done':done,**f.record()})
        with fixture(root,'cli_example',workers=1,slots=1,memory=16*1024*1024,rpc_version=15) as f:
            cli=subprocess.run([str(ROOT/'target/debug/lume'),'sql','--endpoint',f.endpoint,'--file',str(ROOT/'examples/union-batch.sql')],cwd=ROOT,capture_output=True,text=True,timeout=20)
            assert cli.returncode==0,(cli.stdout,cli.stderr)
            job=json.loads(cli.stdout)['job_ids'][0];done=wait(lambda:f.job(job))
            assert done['rows']==[['1'],['2'],['3']] and done['metrics']['input_rows']=='6',done
            checks.append({'case':'documented_cli_example','done':done,**f.record()})
        with fixture(root,'cancel',rpc_version=15) as f:
            text="SET 'execution.runtime-mode'='batch';"
            for name in ['a','b']:text+=f"CREATE TABLE {name}(k BIGINT) WITH ('connector'='datagen','number-of-rows'='1000','rows-per-second'='20');"
            job=f.submit(text+'SELECT k FROM a UNION ALL SELECT k FROM b')
            active=wait(lambda:f.overlap(job));workers=f.workers()
            assert sum(w['active_tasks'] for w in workers)==2,workers
            f.api('/jobs/'+job+'/actions',{'action':'cancel'},202)
            done=wait(lambda:f.job(job,'cancelled'),20)
            assert done['rows']==done['checkpoints']==[] and not done['output_files'],done
            record=f.record();assert {e['stage'] for e in record['events'] if e['kind']=='cancel'}=={0,2},record['events']
            checks.append({'case':'cancel_both_union_sources','active':active,'done':done,**record})
        with fixture(root,'spill',rpc_version=15) as f:
            text="SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';SET 'lume.memory.limit'='4194304';"
            blob='x'*128
            for name,start in [('l',0),('r',32768)]:
                path=f.root/(name+'.jsonl');path.write_text(''.join(json.dumps({'k':i,'payload':blob})+'\n' for i in range(start,start+65536)))
                text+=f"CREATE TABLE {name}(k BIGINT,payload STRING) WITH ('connector'='filesystem','path'='{path}','format'='json');"
            job=f.submit(text+'SELECT k,payload FROM l UNION SELECT k,payload FROM r ORDER BY k DESC LIMIT 10')
            done=wait(lambda:f.job(job),90)
            assert done['rows']==[[str(i),blob] for i in range(98303,98293,-1)] and done['metrics']['input_rows']=='131072',done
            assert done['sort'] and int(done['sort']['spill_bytes'])>0,done.get('sort')
            assert done['sort']['active_spill_bytes']=='0',done['sort']
            checks.append({'case':'external_global_distinct_order_limit_4mib','done':done,**f.record()})
        with fixture(root,'legacy_capability',workers=1,rpc_version=15,worker_binary=legacy if legacy.is_file() else None,hide_v15=not legacy.is_file()) as f:
            session=f.api('/sql/sessions',{})['id'];submission=f.api('/sql/sessions/'+session+'/statements',{'sql':"SET 'execution.runtime-mode'='batch';SELECT 1 UNION ALL SELECT 2"},422)
            assert not submission['job_ids'] and submission.get('code')=='UnsupportedFeature',submission
            assert not f.api('/jobs')['items'],f.api('/jobs')
            assert all(w['admitted_tasks']==0 for w in f.workers()),f.workers()
            checks.append({'case':'actual_pre_v15_worker_rejected' if legacy.is_file() else 'v15_capability_filter','submission':submission,**f.record()})
    report={'checks':checks,'old_reader':old_reader,'binary_sha256':hashlib.sha256((ROOT/'target/debug/lume').read_bytes()).hexdigest()}
    (ROOT/'test-results/union-acceptance.json').write_text(json.dumps(report,indent=2)+'\n')
    print(str(len(checks))+' native UNION scenarios passed',flush=True)
if __name__=='__main__':main()
