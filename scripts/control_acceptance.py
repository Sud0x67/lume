#!/usr/bin/env python3
"""Real native operations, concurrent retries, CLI wait and process incarnation guard."""
import concurrent.futures
import json
import os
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
    with tempfile.TemporaryDirectory(prefix='lume-control-') as directory:
        root=pathlib.Path(directory)
        process=None
        endpoint=None
        instance=None
        evidence=[]

        def api(path,body=None,key=None,epoch=None,expected=200):
            headers={'Content-Type':'application/json'}
            if key is not None: headers['Idempotency-Key']=key
            if epoch is not None: headers['Lume-Instance-Id']=epoch
            request=urllib.request.Request(endpoint+'/api/v1'+path,data=json.dumps(body).encode() if body is not None else None,headers=headers)
            try:
                with urllib.request.urlopen(request,timeout=10) as response:
                    status=response.status
                    value=json.load(response)
            except urllib.error.HTTPError as error:
                status=error.code
                value=json.load(error)
            assert status==expected,(path,status,value)
            return value

        def start():
            nonlocal process,endpoint,instance
            process=subprocess.Popen([str(ROOT/'target/debug/lume'),'start','--local','--web-address','127.0.0.1:0','--data-dir',str(root/'state')],cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
            assert select.select([process.stdout],[],[],20)[0],'engine startup timed out'
            first=process.stdout.readline().strip()
            assert first.startswith('Lume Console http://'),first
            endpoint=first.split('Lume Console ')[1]
            instance=api('/cluster')['instance_id']
            assert len(instance)==32

        def stop():
            nonlocal process
            if process is not None:
                process.send_signal(signal.SIGINT)
                process.wait(timeout=10)
                process=None

        def wait(poll,message):
            until=time.monotonic()+30
            while time.monotonic()<until:
                result=poll()
                if result:return result
                time.sleep(.02)
            raise AssertionError(message)

        def submit(sql):
            session=api('/sql/sessions',{},expected=200)['id']
            response=api('/sql/sessions/'+session+'/statements',{'sql':sql},epoch=instance,expected=202)
            assert not response.get('code'),response
            return response['job_ids'][0]

        def active(job):
            def poll():
                current=api('/jobs/'+job)
                assert current['state']!='failed',current
                return current if current['state']=='running' and int(current['metrics']['input_rows'])>=4 else None
            return wait(poll,'job did not become active')

        def operation(op,state='succeeded'):
            def poll():
                current=api('/operations/'+op['id'])
                if current['state'] not in ['accepted','running']:
                    assert current['state']==state,current
                    return current
            result=wait(poll,'operation did not finish')
            assert result['finished_at']>=result['created_at']
            if result['started_at'] is not None:assert result['finished_at']>=result['started_at']>=result['created_at']
            assert int(result['revision'])>=int(op['revision'])
            return result

        def action(job,kind,key):return api('/jobs/'+job+'/actions',{'action':kind},key,instance,202)

        def cli(*args,success=True):
            result=subprocess.run([str(ROOT/'target/debug/lume'),*args],cwd=ROOT,capture_output=True,text=True,timeout=30)
            assert (result.returncode==0)==success,(args,result.stdout,result.stderr)
            return result

        try:
            start()
            api('/jobs/restore',{'location':str(root/'missing.json')},'missing-restore',instance,404)
            invalid=root/'invalid.json'
            invalid.write_text('{not a checkpoint}')
            api('/jobs/restore',{'location':str(invalid)},'invalid-restore',instance,400)
            assert api('/jobs')['items']==[]
            evidence.append('missing or malformed restore manifests reject before admitting a job')
            job=submit("SET 'lume.state.backend'='disk'; SET 'lume.memory.limit'='4194304'; SET 'execution.checkpointing.interval'='30 ms'; CREATE TABLE counter(v BIGINT) WITH ('connector'='datagen','rows-per-second'='40'); SELECT COUNT(DISTINCT v),SUM(v) FROM counter")
            active(job)
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                replies=list(pool.map(lambda _:action(job,'savepoint','save-once'),range(16)))
            assert len({r['id'] for r in replies})==1
            saved=operation(replies[0])
            assert saved['snapshot']['kind']=='savepoint' and saved['snapshot_id']==saved['snapshot']['id']
            assert saved['attempt']['phase']=='completed'
            assert len([p for p in api('/jobs/'+job)['checkpoints'] if p['kind']=='savepoint'])==1
            assert api('/jobs/'+job)['state']=='running'
            evidence.append('16 concurrent Savepoint retries produce one Operation and one manual snapshot among real periodic checkpoints')
            assert action(job,'savepoint','save-once')['id']==saved['id']
            api('/jobs/'+job+'/actions',{'action':'stop'},'save-once',instance,409)
            api('/jobs/'+job+'/actions',{'action':'savepoint'},'x'*201,instance,400)
            api('/jobs/missing/actions',{'action':'cancel'},'missing',instance,404)
            assert api('/operations/'+saved['id']+'/results')['operation']['id']==saved['id']
            evidence.append('completed request replay is stable; changed payload conflicts, malformed keys reject, and unknown resources return native 404')

            stopped=operation(action(job,'stop','stop-once'))
            state=api('/jobs/'+job)
            assert state['state']=='stopped' and stopped['outcome']=='stopped'
            assert 'restorable' not in stopped['snapshot']
            assert action(job,'stop','stop-once')['id']==stopped['id']
            assert len([p for p in state['checkpoints'] if p['kind']=='stop'])==1
            original_rows=int(state['metrics']['input_rows'])
            location=stopped['snapshot']['location']
            evidence.append('Stop succeeds only after task termination; replay after stopping creates no additional snapshot')

            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                replies=list(pool.map(lambda _:api('/jobs/restore',{'location':location},'restore-once',instance,202),range(12)))
            assert len({r['id'] for r in replies})==1 and len({r['job_id'] for r in replies})==1
            restored=operation(replies[0])
            running=active(restored['job_id'])
            assert int(running['metrics']['input_rows'])>=original_rows and running['finished_at'] is None
            n=int(running['rows'][0][0])
            assert int(running['rows'][0][1])==n*(n+1)//2
            assert len(api('/jobs')['items'])==2
            evidence.append('12 concurrent Restore retries create one job; Restore completes when state is installed while the unbounded job keeps running')
            path=pathlib.Path(location)
            contents=path.read_bytes()
            path.unlink()
            try:
                replay=api('/jobs/restore',{'location':location},'restore-once',instance,202)
                assert replay['id']==restored['id'] and replay['job_id']==restored['job_id']
            finally:path.write_bytes(contents)
            api('/jobs/restore',{'location':location+'.changed'},'restore-once',instance,409)
            evidence.append('replaying an accepted Restore does not reread an unavailable source manifest or allocate another job')
            cancelled=operation(action(restored['job_id'],'cancel','cancel-once'))
            assert api('/jobs/'+restored['job_id'])['state']=='cancelled'
            assert action(restored['job_id'],'cancel','cancel-once')['id']==cancelled['id']
            assert api('/operations/'+restored['id'])['state']=='succeeded'
            noop=operation(action(restored['job_id'],'cancel','already-terminal'))
            assert noop['outcome']=='already_terminal'
            evidence.append('Cancel tracks the actual terminal result; later cancellation does not change an already completed Restore')

            cli_job=submit("CREATE TABLE counter(v BIGINT) WITH ('connector'='datagen','rows-per-second'='40'); SELECT COUNT(*) FROM counter")
            active(cli_job)
            rejected=cli('job','savepoint',cli_job,'--endpoint',endpoint,'--request-key','unpaired-key',success=False)
            assert '--request-key requires --instance-id' in rejected.stderr
            assert not any(p['kind']=='savepoint' for p in api('/jobs/'+cli_job)['checkpoints'])
            args=['job','savepoint',cli_job,'--endpoint',endpoint,'--request-key','cli-save','--instance-id',instance,'--wait']
            cli_saved=json.loads(cli(*args).stdout)
            assert cli_saved['state']=='succeeded'
            assert json.loads(cli('operation','status',cli_saved['id'],'--endpoint',endpoint).stdout)['id']==cli_saved['id']
            operation(action(cli_job,'cancel','cli-job-cancel'))
            assert json.loads(cli(*args).stdout)['id']==cli_saved['id']
            evidence.append('CLI supports identity-protected requests, --wait, operation status and replay after the job has ended')

            old_instance=instance
            old_id=restored['id']
            stop()
            start()
            assert instance!=old_instance and api('/jobs')['items']==[]
            api('/jobs/restore',{'location':location},'restore-once',old_instance,409)
            api('/operations/'+old_id,expected=404)
            assert api('/jobs')['items']==[]
            rejected=cli('job','restore','--from',location,'--endpoint',endpoint,'--request-key','restore-once','--instance-id',old_instance,success=False)
            assert 'instance changed' in rejected.stderr and api('/jobs')['items']==[]
            evidence.append('a real service restart changes the instance identity; old UI/CLI requests cannot create jobs on the new instance')
            env={**os.environ,'LUME_TEST_URL':endpoint,'LUME_CONTROL_OLD_INSTANCE':old_instance,'LUME_CONTROL_OLD_PATH':location}
            subprocess.run(['npm','exec','--','playwright','test','control-epoch.spec.ts','--output',str(root/'browser-artifacts')],cwd=ROOT/'web/lume-console',env=env,check=True,timeout=60)
            assert api('/jobs')['items']==[]
            evidence.append('Console retains a real pre-restart ticket, disables stale replay and never automatically posts it')
            report={'status':'passed','scope':'process-local idempotent control admission and truthful asynchronous results; no durable operation registry across restart','checks':evidence}
            (ROOT/'test-results').mkdir(exist_ok=True)
            (ROOT/'test-results/control-acceptance.json').write_text(json.dumps(report,indent=2)+'\n')
            print(json.dumps(report,indent=2))
        finally:stop()


if __name__=='__main__':main()
