#!/usr/bin/env python3
"""Public local SQL operations, native graph cut, and old Worker admission guards."""
import collections
import hashlib
import json
import tempfile
import time
from pathlib import Path
from concurrent_relational_acceptance import ROOT, fixture, wait
from explain_acceptance import start, call
from disposal_acceptance import saved, rpc
from change_task_acceptance import physical, sha, kill_at_gate

OUT = ROOT / 'test-results'
SQL = "SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='8388608';SET 'execution.checkpointing.interval'='200 ms';" + ''.join(
    f"CREATE TABLE {name}(id BIGINT,k AS id%4) WITH('connector'='datagen','number-of-rows'='120','rows-per-second'='{rate}');"
    for name, rate in [('a', 40), ('b', 20)]) + "SELECT COALESCE(a.k,b.k) AS k,COUNT(*) AS n FROM a FULL JOIN b ON a.k=b.k GROUP BY COALESCE(a.k,b.k)"


def payload(path):
    envelope = json.loads(Path(path).read_text())
    assert hashlib.sha256(envelope['payload'].encode()).hexdigest() == envelope['sha256']
    value = json.loads(envelope['payload'])
    assert value['profile'] == 'sql_change_task' and value['version'] == 2
    return value


def expected(a, b):
    result = collections.Counter()
    for key in range(4):
        left = sum(i % 4 == key for i in range(1, a + 1))
        right = sum(i % 4 == key for i in range(1, b + 1))
        count = left * right if left and right else left + right
        if count:
            result[(key, count)] = 1
    return result


def verify(done):
    cut = payload(done['checkpoints'][-1]['location'])
    a, b = [s['state']['offset'] for s in cut['sources']['inputs']]
    want = expected(a, b)
    actual, count = physical(done['output_files'])
    assert actual == want and count == int(done['metrics']['output_rows']), (actual, want)
    assert collections.Counter(tuple(map(int, row)) for row in done['rows']) == want
    assert int(done['metrics']['input_rows']) == a + b
    assert {str(p) for p in Path(cut['sink_root']).glob('part-*.json')} == set(done['output_files'])
    return cut


def main():
    binary = sha(ROOT / 'target/debug/lume')
    evidence = Path(tempfile.mkdtemp(prefix='change-sql-api-', dir=OUT))
    checks = []
    with fixture(evidence, 'operations', workers=1, rpc_version=24) as f:
        start(f, 'local')
        missing = f.root / 'not-created.json'
        explained = f.api('/sql/explain', {'sql': f"CREATE TABLE a(k BIGINT) WITH('connector'='filesystem','path'='{missing}','format'='json');SELECT a.k FROM a FULL JOIN (VALUES(CAST(1 AS BIGINT))) b(k) ON a.k=b.k"})
        assert explained['plans'][0]['execution']['layout'] == 'single_task'
        assert not missing.exists() and not f.api('/jobs')['items']
        assert not list((f.root / 'state').rglob('change-task-*.json'))
        job = f.submit(SQL)
        def active():
            value = f.api('/jobs/' + job)
            assert value['state'] != 'failed', value
            return value if int(value['metrics']['input_rows']) >= 32 and value['state'] == 'running' else None
        wait(active, 30)
        manual = saved(f, job)
        assert payload(manual['location'])['kind'] == 'savepoint'
        stop = saved(f, job, 'stop')
        stopped = wait(lambda: f.job(job, 'stopped'))
        cut = verify(stopped)
        assert cut['submission']['sql'] == SQL and stopped['checkpoint_scope'] == 'sql_change_task'
        assert int(stopped['metrics']['input_rows']) < 240
        before = f.workers()
        worker = before[0]
        rejected = []
        for version in [1, 11, 15, 16, 17, 19, 20, 22, 24]:
            error = rpc(f.servers[0].upstream, f'/rpc/v{version}/recovery/descriptor', {'worker_instance': worker['instance_id'], 'location': stop['location']}, 422)
            assert error['code'] == 'UnsupportedFeature'
            rejected.append({'version': version, 'error': error})
        guard_root = f.root / 'guard-must-not-exist'
        deployment = {
            'version': 24, 'stage': None, 'options': None,
            'base': {'worker_instance': worker['instance_id'], 'coordinator_id': 'guard-only',
                     'attempt_id': 'reject-plan9', 'job_id': 'guard-job', 'plan': cut['submission']['plan'],
                     'config': cut['config'], 'state': cut['state_config'], 'checkpoint_root': str(guard_root),
                     'restore_from': None, 'sql': SQL, 'checkpoint_retain': 3},
        }
        deploy_rejection = rpc(f.servers[0].upstream, '/rpc/v24/tasks/deploy', deployment, 400)
        assert deploy_rejection['code'] == 'Validation' and 'Plan8' in deploy_rejection['message']
        assert f.workers() == before and not guard_root.exists()
        # Correct checksums cannot turn a task profile/metadata change into an accepted SQL restore.
        malformed = []
        for kind in ['profile', 'version', 'submission', 'plan']:
            value = json.loads(json.dumps(cut))
            if kind == 'profile': value['profile'] = 'local_change_task'
            if kind == 'version': value['version'] = 1
            if kind == 'submission': value['submission']['sql'] = 'changed'
            if kind == 'plan': value['submission']['plan']['wire_version'] = 8
            text = json.dumps(value)
            path = Path(stop['location']).parent / f'bad-{kind}.json'
            path.write_text(json.dumps({'version': 1, 'sha256': hashlib.sha256(text.encode()).hexdigest(), 'payload': text}))
            jobs_before = len(f.api('/jobs')['items'])
            error = f.api('/jobs/restore', {'location': str(path)}, 400)
            assert len(f.api('/jobs')['items']) == jobs_before
            malformed.append({'kind': kind, 'error': error})
        restored = f.api('/jobs/restore', {'location': stop['location']}, 202)['job_ids'][0]
        recovery_started = time.monotonic()
        samples = []
        def recovery_progress():
            assert f.coordinator.poll() is None, 'owned Coordinator exited during recovery'
            value = f.api('/jobs/' + restored)
            assert value['state'] != 'failed', value
            sample = {'seconds': time.monotonic() - recovery_started, 'state': value['state'],
                      'input_rows': value['metrics']['input_rows'], 'output_rows': value['metrics']['output_rows'],
                      'checkpoints': len(value['checkpoints'])}
            if not samples or any(samples[-1][k] != sample[k] for k in ('state','input_rows','output_rows','checkpoints')):
                samples.append(sample)
                (f.root / 'recovery-progress.json').write_text(json.dumps(samples, indent=2) + '\n')
            return value if value['state'] == 'succeeded' else None
        done = wait(recovery_progress, 180)
        verify(done)
        assert collections.Counter(tuple(r) for r in done['rows']) == collections.Counter({(str(k), '900'): 1 for k in range(4)})
        hashes = {p: sha(p) for p in done['output_files']}
        for _ in range(2):
            replay = f.api('/jobs/restore', {'location': done['checkpoints'][-1]['location']}, 202)['job_ids'][0]
            terminal = wait(lambda: f.job(replay))
            assert terminal['rows'] == done['rows'] and terminal['output_files'] == done['output_files']
            assert {p: sha(p) for p in terminal['output_files']} == hashes
        assert not next(p for p in f.api('/jobs/' + job)['checkpoints'] if p['location'] == stop['location'])['is_latest']
        # A deterministic real SQL process stops after A's complete batch;
        # B remains active. Corrupting B must fail the Restore operation itself.
        bad_input = f.root / 'readiness-failure'
        bad_input.mkdir()
        for name in ('a', 'b'):
            (bad_input / name).mkdir()
            (bad_input / name / 'one.json').write_text('{"k":1,"v":2}\n{"k":2,"v":3}\n')
        driver = ROOT / 'target/debug/examples/change_sql_process'
        gate = kill_at_gate(bad_input, 'files', 'stop_decided', sha(driver), driver)
        bad_cut = payload(gate['location'])
        assert not bad_cut['sources']['inputs'][1]['ended'] and bad_cut['sources']['inputs'][1]['state']['offset'] == 0
        (bad_input / 'b/one.json').write_text('{"k":99,"v":99}\n')
        failed_restore = f.api('/jobs/restore', {'location': gate['location']}, 202)
        failed_job = wait(lambda: f.job(failed_restore['job_ids'][0], 'failed'), 30)
        failed_operation = f.api('/operations/' + failed_restore['id'])
        assert failed_operation['state'] == 'failed', failed_operation
        assert failed_job['error']['code'] == 'Validation'
        published = bad_cut['prepared']['published']
        assert sha(published) == bad_cut['prepared']['sha256']
        assert {str(p) for p in Path(bad_cut['sink_root']).glob('part-*.json')} == {published}
        checks.append({'case': 'local-public-operations', 'explain': explained, 'manual': manual,
                       'stopped': stopped, 'done': done, 'recovery_progress': samples, 'old_worker_rejections': rejected, 'old_worker_deploy_rejection': deploy_rejection,
                       'malformed': malformed, 'readiness_failure': {'job': failed_job, 'operation': failed_operation, 'cut_location': gate['location'], 'killed_pid': gate['pid']}, 'physical_files_sha256': hashes, **f.record()})
    for mode in ['blocking']:
        with fixture(evidence, mode, workers=2 if 'pipeline' in mode else 1, rpc_version=24) as f:
            start(f, mode)
            before = f.workers()
            sid = f.api('/sql/sessions', {})['id']
            receipt = f.api('/sql/sessions/' + sid + '/statements', {'sql': SQL}, 422)
            assert receipt['code'] == 'UnsupportedFeature' and receipt['job_ids'] == []
            assert not f.api('/jobs')['items'] and f.workers() == before
            checks.append({'case': mode + '-pre-admission-rejection', 'receipt': receipt, **f.record()})
    assert sha(ROOT / 'target/debug/lume') == binary
    (OUT / 'change-sql-acceptance.json').write_text(json.dumps({'status': 'passed', 'binary_sha256': binary,
        'evidence_root': str(evidence), 'checks': checks}, indent=2) + '\n')
    print('Local public SQL/Savepoint/Stop/restore/Final and three unsupported layout admission guards passed', flush=True)


if __name__ == '__main__':
    main()
