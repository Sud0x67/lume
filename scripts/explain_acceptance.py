#!/usr/bin/env python3
"""Actual layouts: read-only physical EXPLAIN, topology parity and frozen receipts."""
import hashlib
import json
import os
import pathlib
import signal
import subprocess
import tempfile
import urllib.request
import urllib.error
from concurrent_relational_acceptance import ROOT, fixture, wait


def call(base, path, body=None, expected=200, headers=None, method=None):
    req = urllib.request.Request(base+'/api/v1'+path, data=None if body is None else json.dumps(body).encode(), headers={'Content-Type':'application/json', **(headers or {})}, method=method)
    try:
        with urllib.request.urlopen(req,timeout=15) as response: status,value=response.status,json.load(response)
    except urllib.error.HTTPError as error: status,value=error.code,json.load(error)
    assert status==expected,(path,status,value)
    return value


def start(f,mode):
    f.coordinator.send_signal(signal.SIGINT);f.coordinator.wait(timeout=10)
    flags=['--local'] if mode=='local' else [x for url in f.origins for x in ['--worker',url]]
    if mode in ['pipeline','durable-pipeline']:flags+=['--pipeline']
    if mode in ['durable','durable-pipeline']:flags+=['--durable-jobs']
    if mode in ['blocking','fanout','hash','broadcast','distinct','shared']:flags+=['--batch-stages']
    if mode=='broadcast':flags+=['--batch-broadcast']
    args=['start',*flags,'--data-dir',str(f.root/'state'),'--web-address','127.0.0.1:0']
    f.coordinator,f.endpoint=f.start(*args)
    return args


def main():
    sha=hashlib.sha256((ROOT/'target/debug/lume').read_bytes()).hexdigest()
    checks=[]
    modes={'local':'single_task','whole':'single_task','pipeline':'source_compute','durable':'single_task','durable-pipeline':'source_compute','blocking':'batch_blocking','fanout':'batch_partitioned','hash':'relational_hash','broadcast':'relational_broadcast','distinct':'relational_hash_distinct','shared':'relational_hash'}
    with tempfile.TemporaryDirectory(prefix='lume-explain-') as tmp:
        root=pathlib.Path(tmp)
        for mode,layout in modes.items():
            with fixture(root,mode,rpc_version=17) as f:
                start(f,mode)
                source=f.root/'not-yet-created.jsonl'
                parallel=4 if mode in ['fanout','hash','broadcast','distinct','shared'] else 1
                prefix=f"SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='{parallel}';CREATE TABLE s(k INT) WITH ('connector'='filesystem','path'='{source}','format'='json');"
                query='SELECT k,COUNT(*) AS n FROM s GROUP BY k ORDER BY k' if mode=='fanout' else 'SELECT DISTINCT k FROM s ORDER BY k' if mode=='distinct' else 'SELECT a.k,b.n FROM s a JOIN (VALUES (1),(3)) b(n) ON a.k=b.n ORDER BY a.k' if mode in ['hash','broadcast'] else 'WITH c AS (SELECT k FROM s) SELECT k FROM c UNION ALL SELECT k FROM c ORDER BY 1' if mode=='shared' else 'SELECT k FROM s ORDER BY k'
                sid=f.api('/sql/sessions',{})['id']
                before=f.workers()
                api=f.api('/sql/explain',{'session_id':sid,'sql':prefix+query})
                plan=api['plans'][0]
                assert plan['execution']['layout']==layout and plan['plan_kind']=='physical',plan
                assert plan['execution']['parallelism']==parallel and plan['logical_nodes'],plan
                assert f.api('/sql/sessions/'+sid)['tables']==[], 'EXPLAIN endpoint mutated Catalog'
                assert f.api('/jobs')['items']==[] and not source.exists()
                assert [w['admitted_tasks'] for w in f.workers()]==[w['admitted_tasks'] for w in before]
                assert not list((f.root/'state').rglob('checkpoint-*.json')) and not list((f.root/'state').rglob('batch-graph.json'))
                sql_result=f.api('/sql/sessions/'+sid+'/statements',{'sql':prefix+'EXPLAIN '+query},202)
                assert not sql_result.get('error') and sql_result['job_ids']==[],sql_result
                via_sql=next(r['graph'] for r in sql_result['results'] if r['kind']=='explain')
                assert via_sql==plan,(via_sql,plan)
                assert [w['admitted_tasks'] for w in f.workers()]==[w['admitted_tasks'] for w in before]
                file=f.root/'script.sql';file.write_text(prefix+query)
                cli=subprocess.run([str(ROOT/'target/debug/lume'),'explain','--endpoint',f.endpoint,'--file',str(file)],cwd=ROOT,capture_output=True,text=True,timeout=20)
                assert cli.returncode==0,(cli.stdout,cli.stderr)
                assert json.loads(cli.stdout)['plans'][0]==plan
                if mode=='local':
                    local=subprocess.run([str(ROOT/'target/debug/lume'),'explain','--file',str(file)],cwd=ROOT,capture_output=True,text=True,timeout=20)
                    assert local.returncode==0 and 'Physical layout: single_task' in local.stdout,(local.stdout,local.stderr)
                assert not source.exists() and f.api('/jobs')['items']==[]
                if mode=='distinct' and os.environ.get('LUME_EXPLAIN_BROWSER')=='1':
                    subprocess.run(['npm','exec','--','playwright','test','explain.spec.ts','--output',str(root/'browser')],cwd=ROOT/'web/lume-console',env={**os.environ,'LUME_TEST_URL':f.endpoint,'LUME_EXPLAIN_SQL':prefix+query},check=True,timeout=60)
                    assert not source.exists() and f.api('/jobs')['items']==[]
                source.write_text(''.join(json.dumps({'k':k})+'\n' for k in [1,1,2,3]))
                job=f.submit(prefix+query);done=wait(lambda:f.job(job),60)
                if done['relational_stages']:
                    assert [(n['id'],n['label']) for n in plan['nodes']]==[(f"rel-{s['id']}",s['label']) for s in done['relational_stages']],(plan,done)
                    assert {(e['producer'],e['consumer']) for e in plan['execution']['edges']}=={(i,n['id']) for n in done['graph']['nodes'] for i in n['inputs']}
                elif mode=='fanout':
                    assert len(plan['nodes'])==len(done['batch_dag']['stages'])==6
                    assert len(plan['execution']['edges'])==len(done['batch_dag']['edges'])==8
                elif mode in ['pipeline','durable-pipeline']:
                    assert {p['role'] for p in done['placements']}=={'source','compute'}
                    assert len(plan['execution']['edges'])==1 and not plan['execution']['edges'][0]['blocking']
                if mode=='distinct':assert done['rows']==[['1'],['2'],['3']]
                checks.append({'case':mode,'explanation':plan,'job':done,**f.record()})
                print(mode+' explain and actual layout passed',flush=True)
        for mode in ['local','whole','pipeline']:
            with fixture(root,'reject-'+mode,rpc_version=17) as f:
                start(f,mode)
                sql="SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';SELECT DISTINCT n FROM (VALUES (1),(2)) t(n)"
                rejected=f.api('/sql/explain',{'sql':sql},422)
                assert rejected['code']=='UnsupportedFeature' and f.api('/jobs')['items']==[]
                sid=f.api('/sql/sessions',{})['id']
                via_sql=f.api('/sql/sessions/'+sid+'/statements',{'sql':"SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';EXPLAIN SELECT DISTINCT n FROM (VALUES (1),(2)) t(n)"},422)
                assert via_sql['code']=='UnsupportedFeature' and via_sql['job_ids']==[]
                assert all(w['admitted_tasks']==0 for w in f.workers())
                checks.append({'case':'reject-'+mode,'rejected':rejected,**f.record()})
        with fixture(root,'kafka-no-io',rpc_version=17) as f:
            start(f,'whole')
            sql="SET 'execution.runtime-mode'='batch';CREATE TABLE s(k BIGINT) WITH ('connector'='kafka','topic'='not-created','properties.bootstrap.servers'='127.0.0.1:1','scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset','format'='json');SELECT k FROM s"
            plan=f.api('/sql/explain',{'sql':sql})['plans'][0]
            assert plan['execution']['layout']=='single_task' and f.api('/jobs')['items']==[]
            assert all(w['admitted_tasks']==0 for w in f.workers())
            checks.append({'case':'unreachable-kafka-is-not-contacted','explanation':plan,**f.record()})
        with fixture(root,'stream-window',rpc_version=17) as f:
            start(f,'pipeline')
            source=f.root/'window.jsonl'
            sql=f"SET 'execution.runtime-mode'='streaming';CREATE TABLE s(n INT,ts TIMESTAMP(3),WATERMARK FOR ts AS ts-INTERVAL '1' SECOND) WITH ('connector'='filesystem','path'='{source}','format'='json');SELECT window_start,SUM(n) AS total FROM TABLE(TUMBLE(TABLE s,DESCRIPTOR(ts),INTERVAL '1' MINUTE)) GROUP BY window_start,window_end"
            plan=f.api('/sql/explain',{'sql':sql})['plans'][0]
            assert plan['mode']=='streaming' and plan['execution']['layout']=='source_compute'
            assert any('Watermark:' in n and '1000 ms' in n for n in plan['execution']['notes']),plan
            assert any('window timers' in n for n in plan['execution']['notes']) and any('keyed aggregate' in n for n in plan['execution']['notes'])
            assert not source.exists() and all(w['admitted_tasks']==0 for w in f.workers())
            source.write_text(''.join(json.dumps({'n':n,'ts':ts})+'\n' for n,ts in [(1,'2026-01-01 12:00:10'),(2,'2026-01-01 12:00:20'),(4,'2026-01-01 12:01:10')]))
            job=f.submit(sql);done=wait(lambda:f.job(job),60)
            assert sorted(r[1] for r in done['rows'])==['3','4'] and done['metrics']['input_rows']=='3',done
            checks.append({'case':'stream-window-watermark-state-and-actual-execution','explanation':plan,'job':done,**f.record()})
        legacy_worker=ROOT/'test-results/lume-pre-v17'
        assert legacy_worker.is_file()
        with fixture(root,'old-worker',rpc_version=17,workers=1,worker_binary=legacy_worker) as f:
            rejected=f.api('/sql/explain',{'sql':"SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';SELECT DISTINCT n FROM (VALUES (1),(1)) t(n)"},422)
            assert rejected['code']=='UnsupportedFeature' and f.api('/jobs')['items']==[] and f.workers()[0]['admitted_tasks']==0
            checks.append({'case':'actual-v16-worker-capability-rejection','rejected':rejected,**f.record()})
        with fixture(root,'occupied',rpc_version=17) as f:
            jobs=[f.submit("SET 'execution.runtime-mode'='batch';CREATE TABLE s(k BIGINT) WITH ('connector'='datagen','number-of-rows'='1000','rows-per-second'='1');SELECT k FROM s") for _ in range(2)]
            active=wait(lambda:(lambda w:w if all(x['active_tasks']==1 for x in w) else None)(f.workers()),20)
            before=[w['admitted_tasks'] for w in active]
            plan=f.api('/sql/explain',{'sql':"SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';SELECT DISTINCT n FROM (VALUES (1),(1)) t(n)"})['plans'][0]
            assert plan['execution']['parallelism']==4 and len(f.api('/jobs')['items'])==2
            assert [w['admitted_tasks'] for w in f.workers()]==before
            for job in jobs:f.api('/jobs/'+job+'/actions',{'action':'cancel'},202)
            for job in jobs:wait(lambda:f.job(job,'cancelled'),20)
            checks.append({'case':'planning-does-not-reserve-occupied-slots','explanation':plan,'active_workers':active,**f.record()})
        with fixture(root,'receipt',rpc_version=17) as f:
            args=start(f,'durable')
            sid=f.api('/sql/sessions',{})['id'];instance=f.api('/cluster')['instance_id']
            text="SET 'execution.runtime-mode'='batch';EXPLAIN SELECT CAST(12345678901234567890.12 AS DECIMAL(38,2)) AS d;SELECT missing"
            headers={'Idempotency-Key':'frozen-explanation','Lume-Instance-Id':instance}
            receipt=call(f.endpoint,'/sql/sessions/'+sid+'/statements',{'sql':text},400,headers)
            assert receipt['job_ids']==[] and receipt['code']=='Validation',receipt
            original=next(r['graph'] for r in receipt['results'] if r['kind']=='explain')
            assert original['execution']['layout']=='single_task'
            call(f.endpoint,'/sql/sessions/'+sid,method='DELETE')
            f.coordinator.send_signal(signal.SIGINT);f.coordinator.wait(timeout=10)
            registry=f.root/'state/checkpoints/sql-registry.json'
            assert json.loads(registry.read_text())['version']==3
            legacy=ROOT/'test-results/lume-pre-explain'
            assert legacy.is_file(),'retain actual pre-explain executable for old-reader acceptance'
            old=subprocess.run([str(legacy),*args],cwd=ROOT,capture_output=True,text=True,timeout=15)
            assert old.returncode!=0 and 'unknown SQL registry version' in old.stderr,(old.stdout,old.stderr)
            # Use a different current topology. A replay must return the frozen
            # explanation, not silently replan it for the replacement runtime.
            args.insert(1,'--pipeline');f.coordinator,f.endpoint=f.start(*args)
            replay=call(f.endpoint,'/sql/sessions/'+sid+'/statements',{'sql':text},400,headers)
            assert replay['id']==receipt['id'] and replay['results']==receipt['results']
            changed=f.api('/sql/explain',{'sql':"SET 'execution.runtime-mode'='batch';SELECT 1"})['plans'][0]
            assert changed['execution']['layout']=='source_compute'
            assert f.api('/jobs')['items']==[] and all(w['admitted_tasks']==0 for w in f.workers())
            checks.append({'case':'frozen-v3-receipt-after-close-restart-and-layout-change','receipt':receipt,'replay':replay,'new_layout':changed,'legacy_sha256':hashlib.sha256(legacy.read_bytes()).hexdigest(),'old_reader_stderr':old.stderr,**f.record()})
    assert hashlib.sha256((ROOT/'target/debug/lume').read_bytes()).hexdigest()==sha
    (ROOT/'test-results/explain-acceptance.json').write_text(json.dumps({'binary_sha256':sha,'checks':checks},indent=2)+'\n')
    print(str(len(checks))+' physical EXPLAIN scenarios passed',flush=True)


if __name__=='__main__':main()
