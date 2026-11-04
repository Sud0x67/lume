#!/usr/bin/env python3
"""Kill and restart real Lume processes and check durable recovery and publication."""
import json
import pathlib
import select
import signal
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1]

def main():
    with tempfile.TemporaryDirectory(prefix='lume-process-recovery-') as directory:
        root=pathlib.Path(directory)
        process=None
        endpoint=None
        evidence=[]
        def start(cwd=ROOT):
            nonlocal process,endpoint
            process=subprocess.Popen([str(ROOT/'target/debug/lume'),'start','--local','--web-address','127.0.0.1:0','--data-dir',str(root/'state')],cwd=cwd,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
            assert select.select([process.stdout],[],[],20)[0],'startup timed out'
            line=process.stdout.readline().strip()
            assert line.startswith('Lume Console http://'),line
            endpoint=line.split('Lume Console ')[1]
        def stop(kill=False):
            nonlocal process
            if process is not None and process.poll() is None:
                process.send_signal(signal.SIGKILL if kill else signal.SIGINT)
                process.wait(timeout=10)
            process=None
        def api(path,body=None,status=200):
            request=urllib.request.Request(endpoint+'/api/v1'+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
            try:
                with urllib.request.urlopen(request,timeout=10) as r: code,result=r.status,json.load(r)
            except urllib.error.HTTPError as e:code,result=e.code,json.load(e)
            assert code==status,(path,code,result)
            return result
        def submit(sql):
            session=api('/sql/sessions',{})['id']
            return api('/sql/sessions/'+session+'/statements',{'sql':sql},202)['job_ids'][0]
        def wait_for(predicate,description,timeout=15):
            until=time.monotonic()+timeout
            while time.monotonic()<until:
                result=predicate()
                if result:return result
                time.sleep(.01)
            raise AssertionError(description)
        def terminal(job_id,state='succeeded'):
            def poll():
                job=api('/jobs/'+job_id)
                if job['state'] in ['succeeded','failed','cancelled','stopped']:
                    assert job['state']==state,job
                    return job
            return wait_for(poll,'job did not finish: '+job_id)
        try:
            start(cwd=root)
            sql=f"""SET 'execution.runtime-mode'='streaming';
SET 'execution.checkpointing.interval'='20 ms';
CREATE TABLE events(k BIGINT,ts TIMESTAMP(3), WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)
WITH ('connector'='datagen','number-of-rows'='60','rows-per-second'='40','fields.k.start'='1','fields.k.end'='3');
CREATE TABLE output(k BIGINT,ws TIMESTAMP(3),we TIMESTAMP(3),n BIGINT)
WITH ('connector'='filesystem','path'='output','format'='parquet');
INSERT INTO output SELECT k,window_start,window_end,COUNT(*)
FROM TABLE(TUMBLE(TABLE events,DESCRIPTOR(ts),INTERVAL '10' SECOND))
GROUP BY k,window_start,window_end;"""
            job_id=submit(sql)
            wait_for(lambda:len(api('/jobs/'+job_id+'/checkpoints')['items'])>=2,'no completed periodic checkpoints')
            stop(kill=True)
            lineage=root/'state/checkpoints'/job_id
            latest=max(lineage.glob('checkpoint-*.json'))
            stored=json.loads(json.loads(latest.read_text())['payload'])
            offset=stored['state']['source']['offset']
            assert 0<offset<60,offset
            evidence.append(f'real SIGKILL interrupted a running stream after source offset {offset} of 60')
            start()
            assert api('/jobs')['items']==[],'test must restore independently of the old in-memory registry'
            response=api('/jobs/restore',{'location':str(latest)},202)
            result=terminal(response['job_ids'][0])
            assert result['metrics']['input_rows']=='60',result
            assert sum(int(row[3]) for row in result['rows'])==60,result
            evidence.append('fresh process with a different working directory restored plan, config, source position, window state and materialized results')
            read=f"""SET 'execution.runtime-mode'='batch';
CREATE TABLE data(k BIGINT,ws TIMESTAMP(3),we TIMESTAMP(3),n BIGINT)
WITH ('connector'='filesystem','path'='{root / 'output'}','format'='parquet');
SELECT SUM(n),COUNT(*) FROM data;"""
            physical=terminal(submit(read))
            assert physical['rows']==[['60','18']],physical
            duplicate_query=read.rsplit('SELECT',1)[0]+'SELECT k,ws,we,COUNT(*) FROM data GROUP BY k,ws,we HAVING COUNT(*) <> 1;'
            assert terminal(submit(duplicate_query))['rows']==[]
            evidence.append('all physically published Parquet files contain exactly 60 events in 18 unique window rows')
            final=max(lineage.glob('checkpoint-*.json'))
            visible_before={p.name for p in (root/'output').glob('*.parquet')}
            replay=terminal(api('/jobs/restore',{'location':str(final)},202)['job_ids'][0])
            assert replay['rows']==result['rows']
            assert {p.name for p in (root/'output').glob('*.parquet')}==visible_before
            evidence.append('replaying a terminal commit produces no additional published files')
            cli=subprocess.run([str(ROOT/'target/debug/lume'),'job','restore','--from',str(final)],cwd=root,capture_output=True,text=True,check=True,timeout=10)
            assert json.loads(cli.stdout)['state']=='succeeded'
            assert {p.name for p in (root/'output').glob('*.parquet')}==visible_before
            evidence.append('offline CLI restore uses the same durable decision without publishing duplicates')


            sql="CREATE TABLE counters(v BIGINT) WITH ('connector'='datagen','rows-per-second'='40'); SELECT COUNT(*) AS n,SUM(v) AS total FROM counters;"
            running=submit(sql)
            wait_for(lambda:int(api('/jobs/'+running)['metrics']['input_rows'])>=8,'unbounded job did not advance')
            api('/jobs/'+running+'/actions',{'action':'stop'},202)
            stopped=terminal(running,'stopped')
            assert len(stopped['checkpoints'])==1 and stopped['checkpoints'][0]['kind']=='stop',stopped
            saved=stopped['checkpoints'][0]['location']
            first_offset=int(stopped['metrics']['input_rows'])
            assert int(stopped['rows'][0][0])==first_offset
            stop()
            start()
            resumed=api('/jobs/restore',{'location':saved},202)['job_ids'][0]
            wait_for(lambda:int(api('/jobs/'+resumed)['metrics']['input_rows'])>first_offset,'restored counter did not continue')
            api('/jobs/'+resumed+'/actions',{'action':'stop'},202)
            second=terminal(resumed,'stopped')
            n=int(second['metrics']['input_rows'])
            assert n>first_offset
            assert second['rows']==[[str(n),str(n*(n+1)//2)]],second
            evidence.append('Stop with savepoint survives another process restart and resumes COUNT/SUM without resetting or duplicating state')
            report={'status':'passed','scope':'local single-task durable recovery; not distributed checkpoint or Kafka verification','checks':evidence}
            target=ROOT/'test-results/recovery-acceptance.json'
            target.parent.mkdir(exist_ok=True)
            target.write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
            print(json.dumps(report,ensure_ascii=False,indent=2))
        finally:
            stop()
if __name__=='__main__':main()
