#!/usr/bin/env python3
"""Lease-local retention, real SIGKILL, maintenance failure and failed snapshot UI."""
import json
import os
import pathlib
import select
import signal
import subprocess
import tempfile
import time
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]


def main():
    with tempfile.TemporaryDirectory(prefix='lume-retention-') as directory:
        root = pathlib.Path(directory)
        process = None
        endpoint = None
        evidence = []

        def start():
            nonlocal process, endpoint
            process = subprocess.Popen([str(ROOT/'target/debug/lume'), 'start', '--local', '--web-address', '127.0.0.1:0', '--data-dir', str(root/'state'), '--checkpoint-retain', '2'], cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            assert select.select([process.stdout], [], [], 20)[0], 'engine startup timed out'
            first = process.stdout.readline().strip()
            assert first.startswith('Lume Console http://'), first
            endpoint = first.split('Lume Console ')[1]

        def stop(kill=False):
            nonlocal process
            if process is not None:
                process.send_signal(signal.SIGKILL if kill else signal.SIGINT)
                process.wait(timeout=10)
                process = None

        def api(path, data=None):
            request = urllib.request.Request(endpoint+'/api/v1'+path, data=json.dumps(data).encode() if data is not None else None, headers={'Content-Type': 'application/json'})
            with urllib.request.urlopen(request, timeout=10) as response:
                return json.load(response)

        def wait(poll, message, timeout=30):
            until = time.monotonic()+timeout
            while time.monotonic() < until:
                value = poll()
                if value:
                    return value
                time.sleep(.02)
            raise AssertionError(message)

        def submit(sql):
            session = api('/sql/sessions', {})['id']
            result = api('/sql/sessions/'+session+'/statements', {'sql': sql})
            assert not result.get('error') and not result.get('code'), result
            return result['job_ids'][0]

        def job_when(job, predicate):
            def poll():
                current = api('/jobs/'+job)
                assert current['state'] != 'failed', current
                return current if predicate(current) else None
            return wait(poll, 'job condition timed out: '+job)

        def save(job, action):
            before = max([p['id'] for p in api('/jobs/'+job)['checkpoints']]+[0])
            api('/jobs/'+job+'/actions', {'action': action})
            result = job_when(job, lambda j: any(p['id'] > before and p['kind'] == action for p in j['checkpoints']) and (action != 'stop' or j['state'] == 'stopped'))
            return next(p for p in result['checkpoints'] if p['id'] > before and p['kind'] == action)

        def manifests(lineage):
            return {p: json.loads(json.loads(p.read_text())['payload']) for p in lineage.glob('checkpoint-*.json')}

        try:
            invalid = subprocess.run([str(ROOT/'target/debug/lume'), 'start', '--local', '--checkpoint-retain', '0'], capture_output=True, timeout=5)
            assert invalid.returncode != 0 and b'checkpoint-retain' in invalid.stderr
            start()
            output = root/'output'
            sql = f"""SET 'lume.state.backend'='disk'; SET 'lume.memory.limit'='4194304';
SET 'execution.checkpointing.interval'='30 ms';
CREATE TABLE events(id BIGINT, ts TIMESTAMP(3), WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)
WITH ('connector'='datagen','number-of-rows'='120','rows-per-second'='40');
CREATE TABLE output(id BIGINT,n BIGINT) WITH ('connector'='filesystem','path'='{output}','format'='json');
INSERT INTO output SELECT id,COUNT(*) FROM TABLE(TUMBLE(TABLE events,DESCRIPTOR(ts),INTERVAL '10' SECOND)) GROUP BY id,window_start,window_end;"""
            original = submit(sql)
            job_when(original, lambda j: len(j['checkpoints']) >= 2)
            pinned = save(original, 'savepoint')
            job_when(original, lambda j: int(j['metrics']['input_rows']) >= 24 and int(j['checkpoint_cleanup']['unlinked_files']) > 0)
            stopped = save(original, 'stop')
            lineage = pathlib.Path(stopped['location']).parent
            saved = manifests(lineage)
            assert len([s for s in saved.values() if s['kind'] == 'checkpoint']) == 2
            assert pathlib.Path(pinned['location']).exists()
            assert all(pathlib.Path(s['disk_state']['path']).exists() for s in saved.values())
            status = api('/jobs/'+original+'/checkpoints')
            assert status['retain_periodic'] == 2 and status['attempts'][-1]['phase'] == 'completed'
            evidence.append('configured retention keeps two periodic checkpoints, manual Savepoint and Stop with reachable external state')
            resumed = api('/jobs/restore', {'location': stopped['location']})['job_ids'][0]
            job_when(resumed, lambda j: int(j['metrics']['input_rows']) >= 44 and int(j['checkpoint_cleanup']['unlinked_files']) > 0)
            old = api('/jobs/'+original)
            assert all(pathlib.Path(p['location']).exists() for p in old['checkpoints']), old
            assert all(not p['restorable'] for p in old['checkpoints']), old
            assert len([p for p in old['checkpoints'] if p['kind'] == 'checkpoint']) == 0, old
            evidence.append('continuing a lineage updates old in-process job views when their checkpoints expire')
            stop(kill=True)
            latest = max(lineage.glob('checkpoint-*.json'))
            cut = json.loads(json.loads(latest.read_text())['payload'])
            assert 0 < cut['state']['source']['offset'] < 120
            working = lineage/'working-state'
            orphan = working/('attempt-'+'f'*32+'.redb')
            orphan.write_bytes(b'old interrupted cache')
            unknown = working/'user.data'
            unknown.write_bytes(b'keep')
            start()
            assert api('/jobs')['items'] == []
            restored = api('/jobs/restore', {'location': str(latest)})['job_ids'][0]
            complete = job_when(restored, lambda j: j['state'] == 'succeeded')
            assert complete['metrics']['input_rows'] == '120'
            assert not orphan.exists() and unknown.read_bytes() == b'keep'
            assert not list(working.glob('attempt-*.redb'))
            evidence.append('real SIGKILL followed by a fresh process recovers the latest retained checkpoint and clears only owned orphan caches')
            rows = [json.loads(line) for p in output.glob('*.json') for line in p.read_text().splitlines()]
            ids = sorted(int(r['id']) for r in rows)
            assert ids == list(range(1, 121)) and sum(int(r['n']) for r in rows) == 120
            evidence.append('physical output contains exactly 120 unique events after retention, Stop, continuation and process restart')
            saved = manifests(lineage)
            assert len([s for s in saved.values() if s['kind'] == 'checkpoint']) == 2
            referenced = {pathlib.Path(s['disk_state']['path']) for s in saved.values()}
            assert set(lineage.glob('state-*.jsonl')) == referenced
            assert pathlib.Path(pinned['location']).exists() and pathlib.Path(stopped['location']).exists()
            files = {p.name for p in output.glob('*.json')}
            terminal = max(lineage.glob('checkpoint-*.json'))
            replay = api('/jobs/restore', {'location': str(terminal)})['job_ids'][0]
            job_when(replay, lambda j: j['state'] == 'succeeded')
            assert files == {p.name for p in output.glob('*.json')}
            evidence.append('unreachable state archives are reclaimed, pinned archives survive, and terminal replay publishes no duplicate files')

            maintenance = submit("SET 'execution.checkpointing.interval'='30 ms'; CREATE TABLE t(v BIGINT) WITH ('connector'='datagen','number-of-rows'='40','rows-per-second'='20'); SELECT COUNT(*) FROM t")
            pin = save(maintenance, 'savepoint')
            pathlib.Path(pin['location']).write_text('damaged old pinned manifest')
            warning = job_when(maintenance, lambda j: j.get('checkpoint_cleanup') and j['checkpoint_cleanup']['error'])
            assert warning['checkpoint_cleanup']['error']
            success = job_when(maintenance, lambda j: j['state'] == 'succeeded')
            assert success['rows'] == [['40']] and success['snapshot_attempts'][-1]['phase'] == 'completed'
            evidence.append('a corrupt old manifest makes cleanup fail closed and exposes a maintenance error without failing successful commits')

            failed_output = root/'failed-output'
            failure = submit(f"CREATE TABLE t(v BIGINT) WITH ('connector'='datagen','rows-per-second'='40'); CREATE TABLE o(v BIGINT) WITH ('connector'='filesystem','path'='{failed_output}','format'='json'); INSERT INTO o SELECT v FROM t")
            job_when(failure, lambda j: int(j['metrics']['input_rows']) >= 4)
            owner_file = root/'state/checkpoints'/failure/'file-sink-staging.json'
            staging_owner = json.loads(json.loads(owner_file.read_text())['payload'])
            assert staging_owner['lineage'] == str(owner_file.parent.resolve()) and staging_owner['root'] == str(failed_output.resolve())
            pending = list((failed_output/('.lume-staging-'+staging_owner['id'])).glob('.pending-*'))
            assert len(pending) == 1
            pending[0].unlink()
            api('/jobs/'+failure+'/actions', {'action': 'savepoint'})
            def failed():
                current = api('/jobs/'+failure)
                return current if current['state'] == 'failed' else None
            failed_job = wait(failed, 'removed pending file did not fail preparation')
            attempt = failed_job['snapshot_attempts'][-1]
            assert attempt['phase'] == 'failed' and attempt['location'] is None and attempt['error']
            assert attempt['finished_at'] >= attempt['started_at'] and not failed_job['checkpoints']
            assert api('/jobs/'+failure+'/checkpoints')['attempts'][-1]['phase'] == 'failed'
            evidence.append('real preparation I/O failure is reported as failed, with timing and error, and creates no recovery decision')
            env = {**os.environ, 'LUME_TEST_URL': endpoint, 'LUME_SNAPSHOT_FAIL_JOB_ID': failure, 'LUME_SNAPSHOT_MAINTENANCE_JOB_ID': maintenance}
            subprocess.run(['npm', 'exec', '--', 'playwright', 'test', 'snapshot-status.spec.ts', '--output', str(root/'browser-artifacts')], cwd=ROOT/'web/lume-console', env=env, check=True, timeout=60)
            evidence.append('Console renders the actual failed snapshot and cleanup warning from native API data')
            report = {'status': 'passed', 'scope': 'local leased recovery retention and snapshot observability; not distributed retention', 'checks': evidence}
            (ROOT/'test-results').mkdir(exist_ok=True)
            (ROOT/'test-results/retention-acceptance.json').write_text(json.dumps(report, indent=2)+'\n')
            print(json.dumps(report, indent=2))
        finally:
            stop()


if __name__ == '__main__':
    main()
