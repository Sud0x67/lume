#!/usr/bin/env python3
"""New Decimal AVG SQL works on the real historical Worker using frozen opcodes."""
import hashlib,json,tempfile
from pathlib import Path
from concurrent_relational_acceptance import ROOT,fixture,wait
from explain_acceptance import start
from disposal_acceptance import saved

def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def main():
    binary=sha(ROOT/'target/debug/lume');old=ROOT/'test-results/lume-pre-retract-aggregate';checks=[]
    data=[('negative',False,[-50,0,0],'-0.166667'),('positive',False,[50,0,0],'0.166667'),('distinct',True,[100,0,-50,100],'0.166667')]
    with tempfile.TemporaryDirectory(prefix='lume-retract-aggregate-sql-') as tmp:
        for layout in ['local','whole']:
            with fixture(Path(tmp),layout,worker_binary=old,rpc_version=24) as f:
                start(f,layout)
                for mode in ['batch','streaming']:
                    for name,distinct,rows,expected in data:
                        values=','.join(f"(CAST('{n/100:.2f}' AS DECIMAL(10,2)))" for n in rows)
                        text=f"SET 'execution.runtime-mode'='{mode}';SELECT AVG({'DISTINCT ' if distinct else ''}d) AS mean FROM (VALUES {values}) t(d)"
                        job=f.submit(text);done=wait(lambda:f.job(job),30);assert done['rows']==[[expected]],done
                        assert done['schema']==[{'name':'mean','type':'DECIMAL(38,6)','nullable':True,'computed':False}],done['schema']
                        checks.append({'layout':layout,'mode':mode,'case':name,'job':done})
                evidence=f.record()
                assert all(w['active_tasks']==w['reserved_bytes']==w['queued_event_bytes']==0 for w in evidence['idle_workers'])
                if layout=='whole':
                    for w in evidence['idle_workers']:assert sha(Path('/proc')/str(w['process_id'])/'exe')==sha(old)
                checks.append({'layout':layout,'worker_evidence':evidence})
        for layout in ['whole','pipeline','durable-pipeline']:
            with fixture(Path(tmp),'avg-restore-'+layout,workers=3,slots=4,worker_binary=old,rpc_version=24) as f:
                start(f,layout)
                sql="SET 'execution.runtime-mode'='streaming';SET 'lume.state.backend'='disk';SET 'execution.checkpointing.interval'='60 s';"+"CREATE TABLE a(id BIGINT,d AS CAST(id AS DECIMAL(10,2))) WITH ('connector'='datagen','number-of-rows'='120','rows-per-second'='40');CREATE TABLE b(id BIGINT) WITH ('connector'='datagen','number-of-rows'='120','rows-per-second'='40');SELECT AVG(a.d) AS mean,COUNT(*) AS n FROM a JOIN b ON a.id%8=b.id%8"
                job=f.submit(sql)
                def active():
                    j=f.api('/jobs/'+job);assert j['state']!='failed',j
                    return j if int(j['metrics']['input_rows'])>=24 and j['rows'] else None
                wait(active,30);point=saved(f,job,'stop');wait(lambda:f.job(job,'stopped'),30)
                payload=json.loads(json.loads(Path(point['location']).read_text())['payload'])
                assert payload['version']==12 and 0<payload['join_state']['produced']<1800
                restored=f.api('/jobs/restore',{'location':point['location']},202)['job_ids'][0]
                done=wait(lambda:f.job(restored),45);assert done['rows']==[['60.500000','1800']],done
                assert done['metrics']['input_rows']=='240'
                final=done['checkpoints'][-1];replay=f.api('/jobs/restore',{'location':final['location']},202)['job_ids'][0]
                terminal=wait(lambda:f.job(replay),25);assert terminal['rows']==done['rows']
                evidence=f.record();assert all(w['active_tasks']==w['reserved_bytes']==w['queued_event_bytes']==0 for w in evidence['idle_workers'])
                for w in evidence['idle_workers']:assert sha(Path('/proc')/str(w['process_id'])/'exe')==sha(old)
                checks.append({'layout':layout,'case':'decimal-avg-source-vector-restore','stopped':payload,'job':done,'terminal':terminal,'worker_evidence':evidence})
    assert sha(ROOT/'target/debug/lume')==binary
    (ROOT/'test-results/retract-aggregate-sql-acceptance.json').write_text(json.dumps({'status':'passed','binary_sha256':binary,'historical_binary_sha256':sha(old),'sql_cases':12,'join_aggregate_restore_cases':3,'checks':checks},indent=2)+'\n')
    print('12 Decimal AVG SQL cases and 3 multi-Source Join/aggregate Stop/restore cases passed on historical Workers; frozen plans covered by Rust tests')
if __name__=='__main__':main()
