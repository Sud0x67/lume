#!/usr/bin/env python3
"""Real Worker26 and native v4 Coordinator/SQL journals across process death."""
import json
import contextlib
import os
from pathlib import Path
import tempfile
import threading
import subprocess
import signal
import copy
import collections

from concurrent_relational_acceptance import ROOT, fixture, wait
from multi_source_network_acceptance import configured
from worker_changes_acceptance import active, owned_kill, rpc
from change_sql_acceptance import SQL, verify
from change_task_acceptance import sha, kill_at_gate
from disposal_acceptance import saved
from explain_acceptance import call

OUT = ROOT / 'test-results'


def journals(f, job):
    path = f.root / 'state/checkpoints' / job / 'durable-job.json'
    encoded = json.loads(path.read_text())
    assert encoded['version'] == 4 and encoded['job']['plan']['wire_version'] == 9
    sql = json.loads((f.root / 'state/checkpoints/sql-registry.json').read_text())
    assert sql['version'] == 4
    return {'job_journal': str(path), 'sql_journal': str(f.root / 'state/checkpoints/sql-registry.json')}


def reboot(f, args):
    killed = owned_kill(f, f.coordinator)
    f.coordinator, f.endpoint = f.start(*args)
    return killed


def operations(root):
    with fixture(root, 'operations', workers=2, rpc_version=26) as f:
        args = configured(f, 'durable', restart=True)
        job = f.submit(SQL)
        active(f, job)
        manual, stop = saved(f, job), saved(f, job, 'stop')
        stopped = wait(lambda: f.job(job, 'stopped'))
        verify(stopped)
        paths = journals(f, job)
        killed = [reboot(f, args)]
        recovered = f.api('/jobs/' + job)
        assert recovered['state'] == 'stopped' and recovered['rows'] == stopped['rows']
        assert recovered['created_at'] == stopped['created_at']
        alias = str(Path(stop['location']).parent / 'source-genesis' / '..' / Path(stop['location']).name)
        receipt = f.api('/jobs/restore', {'location': alias}, 202)
        restored = receipt['job_ids'][0]
        done = wait(lambda: f.job(restored), 180)
        assert f.api('/operations/' + receipt['id'])['state'] == 'succeeded'
        verify(done)
        assert done['metrics']['input_rows'] == '240'
        hashes = {p: sha(p) for p in done['output_files']}
        old_binary = ROOT / 'test-results/lume-pre-durable-changes'
        old_final = subprocess.run([str(old_binary), 'job', 'restore', '--from', done['checkpoints'][-1]['location']],
                                   cwd=ROOT, capture_output=True, text=True, timeout=30)
        assert old_final.returncode == 0, (old_final.stdout, old_final.stderr)
        assert {p: sha(p) for p in done['output_files']} == hashes
        killed.append(reboot(f, args))
        terminal = f.api('/jobs/' + restored)
        assert terminal['state'] == 'succeeded' and terminal['rows'] == done['rows']
        assert f.api('/operations/' + receipt['id'])['state'] == 'succeeded'
        for _ in range(2):
            replay = f.api('/jobs/restore', {'location': done['checkpoints'][-1]['location']}, 202)
            value = wait(lambda: f.job(replay['job_ids'][0]))
            assert value['rows'] == done['rows'] and value['output_files'] == done['output_files']
            assert {p: sha(p) for p in value['output_files']} == hashes
        return {'case': 'operations', 'manual': manual, 'stopped': stopped, 'done': done,
                'coordinator_kills': killed, 'restore_alias': alias, 'output_sha256': hashes,
                'historical_native_reader': {'binary_sha256': sha(old_binary), 'stdout': old_final.stdout, 'stderr': old_final.stderr}, **paths, **f.record()}


def coordinator_faults(root, mode="durable", workers=2, rpc_version=26, journal_check=journals, additional_rpc_versions=()):
    checks = []
    for action in ['checkpoint', 'savepoint', 'stop', 'cancel']:
        held, release, lock = threading.Event(), threading.Event(), threading.Lock()
        state = {'armed': False}
        def gate(deployment, reply, f, server):
            for frame in reply['receipt']['events']:
                event = frame['event']
                point = event.get('payload', {})
                target = 'stop' if action == 'stop' else 'savepoint' if action in ['savepoint', 'cancel'] else 'checkpoint'
                hit = event['type'] == 'decided' and point.get('kind') == target and int(point.get('source_offset', 0)) >= 24
                with lock:
                    if hit and state['armed']:
                        state.update({'armed': False, 'point': point, 'sequence': frame['sequence']})
                    block = hit and state.get('sequence') == frame['sequence']
                if block:
                    held.set()
                    assert release.wait(30), 'test owner did not release the held response'
                    return False
            return True
        with fixture(root, 'coordinator-' + action, workers=workers, rpc_version=rpc_version, on_exchange=gate, additional_rpc_versions=additional_rpc_versions) as f, contextlib.ExitStack() as cleanup:
            cleanup.callback(release.set)
            args = configured(f, mode, restart=True)
            text = SQL if action == 'checkpoint' else SQL.replace('200 ms', '60 s')
            job = f.submit(text)
            current = active(f, job, 24)
            with lock: state['armed'] = True
            operation = None
            if action != 'checkpoint':
                operation = f.api('/jobs/' + job + '/actions', {'action': 'stop' if action == 'stop' else 'savepoint'}, 202)
            assert held.wait(25), (action, f.api('/jobs/' + job))
            if action == 'cancel':
                operation = f.api('/jobs/' + job + '/actions', {'action': 'cancel'}, 202)
            killed = owned_kill(f, f.coordinator)
            release.set()
            before = len(f.requests)
            f.coordinator, f.endpoint = f.start(*args)
            target = 'stopped' if action == 'stop' else 'cancelled' if action == 'cancel' else 'succeeded'
            done = wait(lambda: f.job(job, target), 180)
            assert done['created_at'] == current['created_at']
            point = state['point']
            if action in ['stop', 'cancel']:
                deployments = [r['deployment'] for r in f.requests[before:] if r['status'] == 200]
                assert len(deployments) == 1 and deployments[0]['options']['reconcile_only'], deployments
                # Reconciliation never creates another Source/state cut.
                assert max(Path(point['location']).parent.glob('change-task-*.json')) == Path(point['location'])
                cut = json.loads(json.loads(Path(point['location']).read_text())['payload'])
                assert cut['sources']['input_rows'] == int(done['metrics']['input_rows'])
                assert {str(p) for p in Path(cut['sink_root']).glob('part-*.json')} == {file['path'] for file in cut['files']}
            else:
                verify(done)
                assert done['restart_count'] == 1 and done['metrics']['input_rows'] == '240'
            if operation:
                operation = f.api('/operations/' + operation['id'])
                assert operation['state'] == 'succeeded', operation
            checks.append({'case': 'coordinator-' + action, 'done': done, 'held_point': point,
                           'operation': operation, 'killed': killed, **journal_check(f, job), **f.record()})
            print(action, 'intent/decision survives Coordinator SIGKILL', flush=True)
    return checks


def pre_input_controls(root, mode="durable", workers=1, rpc_version=26, journal_check=journals):
    checks = []
    for action in ['stop', 'cancel']:
        held, release = threading.Event(), threading.Event()
        state = {}
        def gate(path, request, status, raw, f, server):
            if status != 200 or not path.endswith('/exchange'):
                return True
            reply = json.loads(raw)
            frames = reply['receipt']['events']
            if frames and 'sample' not in state:
                state['sample'] = reply
                (f.root / 'pre-input-rpc.json').write_text(json.dumps(reply, indent=2) + '\n')
            initial = [frame for frame in frames if frame['event']['type'] == 'attempt' and frame['event']['payload']['id'] == 1 and frame['event']['payload']['phase'] == 'Preparing']
            if not initial:
                return True
            attempt = path.split('/')[-2]
            state.setdefault('attempt', attempt)
            if attempt != state['attempt']:
                return True
            state['held_attempt'] = initial[0]
            if any(frame['event']['type'] == 'started' for frame in frames):
                # Deliver the actual Started prefix. The real Preparing event
                # remains unacknowledged in the Worker's retained queue.
                sequence = initial[0]['sequence']
                reply['receipt']['events'] = [frame for frame in frames if frame['sequence'] < sequence]
                reply['correlations'] = [pair for pair in reply['correlations'] if pair[0] < sequence]
                return json.dumps(reply).encode()
            held.set()
            assert release.wait(30)
            return False
        with fixture(root, 'pre-input-' + action, workers=workers, rpc_version=rpc_version, on_rpc=gate) as f, contextlib.ExitStack() as cleanup:
            cleanup.callback(release.set)
            args = configured(f, mode, restart=True)
            job = f.submit(SQL)
            assert held.wait(20)
            operation = f.api('/jobs/' + job + '/actions', {'action': action}, 202)
            native = f.root / 'state/checkpoints' / job / 'local-change-task'
            assert not list(native.glob('change-task-*.json'))
            pinned = {str(p): sha(p) for p in native.rglob('genesis-source.json')}
            assert len(pinned) == 2
            killed = owned_kill(f, f.coordinator)
            release.set()
            f.coordinator, f.endpoint = f.start(*args)
            done = wait(lambda: f.job(job, 'stopped' if action == 'stop' else 'cancelled'), 60)
            assert done['metrics']['input_rows'] == done['metrics']['output_rows'] == '0', done
            operation = f.api('/operations/' + operation['id'])
            assert operation['state'] == 'succeeded', operation
            assert pinned == {str(p): sha(p) for p in native.rglob('genesis-source.json')}
            if action == 'stop':
                cut = json.loads(json.loads(Path(done['checkpoints'][-1]['location']).read_text())['payload'])
                assert cut['id'] == 2 and cut['kind'] == 'stop' and cut['sources']['input_rows'] == 0
            checks.append({'case': 'pre-input-' + action, 'done': done, 'operation': operation,
                           'killed': killed, 'held_attempt': state['held_attempt'], 'pinned_sources_sha256': pinned,
                           **journal_check(f, job), **f.record()})
            print(action, 'persists before first Source poll; pinned input is reused', flush=True)
    return checks


def sql_publication(root):
    from sql_journal_acceptance import HOOK
    library = root / 'sql-cut.so'
    source = root / 'sql-cut.c'
    source.write_text(HOOK)
    subprocess.run(['cc', '-shared', '-fPIC', '-o', str(library), str(source), '-ldl'], check=True, capture_output=True)
    checks = []
    for phase in ['transaction-cut', 'first-job-cut']:
        with fixture(root, phase, workers=1, rpc_version=26) as f:
            args = configured(f, 'durable', restart=True)
            f.coordinator.send_signal(signal.SIGINT)
            assert f.coordinator.wait(timeout=15) == 0
            marker = f.root / 'synced'
            checkpoint_root = f.root / 'state/checkpoints'
            f.coordinator, f.endpoint = f.start(*args, environment={
                'LD_PRELOAD': str(library), 'LUME_SQL_CUT': phase,
                'LUME_SQL_SYNC_DIRECTORY': str(checkpoint_root), 'LUME_SQL_MARKER': str(marker),
            })
            origin = f.api('/cluster')['instance_id']
            sid = f.api('/sql/sessions', {})['id']
            path = '/sql/sessions/' + sid + '/statements'
            errors = []
            def submit():
                try:
                    call(f.endpoint, path, {'sql': SQL}, 202, {'Idempotency-Key': 'cut', 'Lume-Instance-Id': origin})
                except Exception as error:
                    errors.append(type(error).__name__)
            thread = threading.Thread(target=submit)
            thread.start()
            wait(marker.exists, 30)
            assert Path(f'/proc/{f.coordinator.pid}/status').read_text().split('State:')[1].lstrip().startswith('T')
            registry_path = checkpoint_root / 'sql-registry.json'
            registry = json.loads(registry_path.read_text())
            assert registry['version'] == 4
            entry = registry['registry']['entries'][-1]
            assert not entry['published'] and len(entry['jobs']) == 1 and entry['executions'][0]['plan']['wire_version'] == 9
            assert len(list(checkpoint_root.glob('*/durable-job.json'))) == (1 if phase == 'first-job-cut' else 0)
            assert not f.requests and f.workers()[0]['admitted_tasks'] == 0
            killed = owned_kill(f, f.coordinator)
            thread.join(timeout=15)
            assert not thread.is_alive()
            old = ROOT / 'test-results/lume-pre-durable-changes'
            before = {str(p): sha(p) for p in checkpoint_root.rglob('*.json')}
            rejected = subprocess.run([str(old), *args], cwd=ROOT, capture_output=True, text=True, timeout=20)
            assert rejected.returncode != 0 and 'version' in rejected.stderr, rejected.stderr
            assert before == {str(p): sha(p) for p in checkpoint_root.rglob('*.json')}
            assert f.workers()[0]['admitted_tasks'] == 0
            f.coordinator, f.endpoint = f.start(*args)
            replay = call(f.endpoint, path, {'sql': SQL}, 202, {'Idempotency-Key': 'cut', 'Lume-Instance-Id': origin})
            assert replay['id'] == entry['id'] and replay['job_ids'] == entry['jobs']
            done = wait(lambda: f.job(entry['jobs'][0]), 180)
            verify(done)
            assert len(f.api('/jobs')['items']) == 1
            checks.append({'case': phase, 'killed': killed, 'ambiguous_submit_errors': errors,
                           'replay': replay, 'done': done, 'old_rejection': rejected.stderr,
                           'hook_sha256': sha(library), 'hook_source_sha256': sha(source), **journals(f, done['id']), **f.record()})
            print(phase, 'recovers the same native SQL job; actual historical Coordinator rejects v4', flush=True)
    return checks


def missing_restore_point(root):
    from sql_journal_acceptance import HOOK
    # Stop after atomic Restore+job admission, before scheduling can register a
    # last_point. This is the state that must never restart from fresh input.
    extra = r'''
  if(strstr(to,"durable-job.json") && strcmp(getenv("LUME_SQL_CUT"),"restore-admission-cut")==0){
   char data[1048576];int fd=open(to,O_RDONLY);ssize_t size=fd<0?-1:read(fd,data,sizeof(data)-1);if(fd>=0)close(fd);
   if(size>0){data[size]=0;if(strstr(data,"\"restore_from\":\"")&&strstr(data,"\"last_point\":null"))armed=1;}
  }
'''
    source = root / 'restore-cut.c'
    source.write_text(HOOK.replace('  if(strstr(to,"durable-job.json")', extra + '  if(strstr(to,"durable-job.json")', 1))
    library = root / 'restore-cut.so'
    subprocess.run(['cc', '-shared', '-fPIC', '-o', str(library), str(source), '-ldl'], check=True, capture_output=True)
    with fixture(root, 'missing-restore', workers=1, rpc_version=26) as f:
        args = configured(f, 'durable', restart=True)
        f.coordinator.send_signal(signal.SIGINT)
        assert f.coordinator.wait(timeout=15) == 0
        marker = f.root / 'synced'
        f.coordinator, f.endpoint = f.start(*args, environment={
            'LD_PRELOAD': str(library), 'LUME_SQL_CUT': 'restore-admission-cut',
            'LUME_SQL_SYNC_DIRECTORY': str(f.root / 'state/checkpoints'), 'LUME_SQL_MARKER': str(marker),
        })
        job = f.submit(SQL)
        active(f, job)
        stop = saved(f, job, 'stop')
        wait(lambda: f.job(job, 'stopped'))
        before = f.workers()[0]['admitted_tasks']
        errors = []
        def request():
            try: f.api('/jobs/restore', {'location': stop['location']}, 202)
            except Exception as error: errors.append(type(error).__name__)
        thread = threading.Thread(target=request)
        thread.start()
        wait(marker.exists, 30)
        assert Path(f'/proc/{f.coordinator.pid}/status').read_text().split('State:')[1].lstrip().startswith('T')
        all_jobs = [json.loads(p.read_text()) for p in (f.root / 'state/checkpoints').glob('*/durable-job.json')]
        stored = next(p for p in all_jobs if p['job']['restore_from'] is not None)
        restored = stored['job']['job']
        assert stored['job']['last_point'] is None and not stored['job']['intents']
        operation_id = stored['controls'][0]['operation']['id']
        killed = owned_kill(f, f.coordinator)
        thread.join(timeout=15)
        assert not thread.is_alive()
        removed = {}
        for path in Path(stop['location']).parent.glob('change-task-*.json'):
            retained = path.with_name('removed-' + path.name)
            path.rename(retained)
            removed[str(retained)] = sha(retained)
        f.coordinator, f.endpoint = f.start(*args)
        failed = wait(lambda: f.job(restored, 'failed'))
        operation = f.api('/operations/' + operation_id)
        assert failed['error']['code'] == 'Validation' and 'reselection' in failed['error']['message'], failed
        assert operation['state'] == 'failed' and not failed['output_files']
        assert not (f.root / 'state/checkpoints' / restored / 'local-change-task').exists()
        assert f.workers()[0]['admitted_tasks'] == before
        return {'case': 'missing-restore-point', 'failed': failed, 'operation': operation,
                'killed': killed, 'removed_decisions_sha256': removed, 'ambiguous_submit_errors': errors,
                'hook_source_sha256': sha(source), 'hook_sha256': sha(library), **f.record()}


def worker_faults(root):
    checks = []
    for boundary in ['decided', 'committed', 'checkpoint']:
        state = {}
        def kill(deployment, reply, f, server):
            if state: return True
            for frame in reply['receipt']['events']:
                event = frame['event']
                point = event.get('payload', {})
                if event['type'] == boundary and point.get('kind') == 'checkpoint' and int(point.get('source_offset', 0)) >= 24:
                    state.update({'point': point, 'killed': owned_kill(f, server.worker)})
                    return False
            return True
        with fixture(root, 'worker-' + boundary, workers=2, rpc_version=26, on_exchange=kill) as f:
            configured(f, 'durable', restart=True)
            job = f.submit(SQL)
            done = wait(lambda: f.job(job), 180)
            assert state and done['restart_count'] == 1
            verify(done)
            assert done['metrics']['input_rows'] == '240'
            checks.append({'case': 'worker-' + boundary, **state, 'done': done, **journals(f, job), **f.record(allow_stopped=True)})
            print('durable Worker SIGKILL', boundary, 'recovers the same job', flush=True)
    return checks


def oracle(root, mode="durable", workers=1, rpc_version=26, journal_check=journals, slots=1):
    from flink_change_sql_acceptance import reference
    from flink_expression_acceptance import normalized_type, normalized_row
    cases, rows, proof = reference()
    checks = []
    with fixture(root, 'oracle', workers=workers, rpc_version=rpc_version, slots=slots) as f:
        configured(f, mode, restart=True)
        for case in cases:
            text = "SET 'lume.memory.limit'='16777216';" + case['sql']
            job = f.submit(text)
            done = wait(lambda: f.job(job), 45)
            want = rows[(case['id'], 'streaming')]
            types = [normalized_type(v['type']) for v in done['schema']]
            assert types == [normalized_type(v['type']) for v in want['schema']]
            assert [(v['name'], v['nullable']) for v in done['schema']] == [(v['name'], v['nullable']) for v in want['schema']]
            expected = collections.Counter()
            for row in want['rows']:
                expected[normalized_row(row['values'], types)] += 1 if row['kind'].startswith('+') else -1
            assert collections.Counter(normalized_row(row, types) for row in done['rows']) == +expected
            checks.append({'id': case['id'], 'done': done, **journal_check(f, job)})
            print(case['id'], 'durable SQL matches fixed Flink schema/materialization', flush=True)
        return {'case': 'oracle', 'checks': checks, 'reference_provenance': proof, **f.record()}


def admission_guards(root):
    checks = []
    with fixture(root, 'guards', workers=1, rpc_version=26) as f:
        configured(f, 'durable', restart=True)
        job = f.submit(SQL)
        active(f, job)
        stop = saved(f, job, 'stop')
        wait(lambda: f.job(job, 'stopped'))
        wait(f.idle)
        template = f.requests[0]['deployment']
        before = f.workers()
        guard_root = f.root / 'must-not-be-created'
        variants = [
            ('version', lambda p: p.__setitem__('version', 25), 400),
            ('stage', lambda p: p.__setitem__('stage', None), 422),
            ('options', lambda p: p.pop('options'), 422),
            ('instance', lambda p: p['base'].__setitem__('worker_instance', 'foreign'), 409),
            ('plan', lambda p: p['base']['plan'].__setitem__('wire_version', 8), 400),
            ('pin', lambda p: p['options'].__setitem__('pin_source', False), 400),
            ('reconcile', lambda p: p['options'].__setitem__('reconcile_only', True), 400),
            ('initial-restore', lambda p: p['base'].__setitem__('restore_from', stop['location']), 400),
            ('stop-kind', lambda p: p['options'].__setitem__('stop_before_input', {'kind': 'savepoint', 'correlation_id': None}), 400),
            ('storage', lambda p: p['base'].__setitem__('checkpoint_root', None), 422),
        ]
        for name, mutate, status in variants:
            request = copy.deepcopy(template)
            request['base'].update({'checkpoint_root': str(guard_root), 'job_id': 'guard-job', 'attempt_id': 'guard-' + name})
            mutate(request)
            error = rpc(f.servers[0].upstream, '/rpc/v26/tasks/deploy', request, status)
            assert not guard_root.exists() and f.workers() == before
            checks.append({'name': name, 'error': error})
        result = {'case': 'guards', 'checks': checks, **f.record()}
    with fixture(root, 'old-worker', workers=1, rpc_version=26,
                 worker_binary=ROOT / 'test-results/lume-pre-durable-changes') as f:
        configured(f, 'durable', restart=True)
        before = f.workers()
        sid = f.api('/sql/sessions', {})['id']
        rejected = f.api('/sql/sessions/' + sid + '/statements', {'sql': SQL}, 422)
        assert rejected['code'] == 'UnsupportedFeature' and 'Worker26' in rejected['message'] and not rejected['job_ids']
        assert not f.api('/jobs')['items'] and f.workers() == before
        return [result, {'case': 'old-worker', 'rejection': rejected, **f.record()}]


def changed_source(root):
    with fixture(root, 'changed-source', workers=1, rpc_version=26) as f:
        configured(f, 'durable', restart=True)
        directory = f.root / 'input'
        directory.mkdir()
        for name in ['a', 'b']:
            (directory / name).mkdir()
            (directory / name / 'one.json').write_text('{"k":1,"v":2}\n{"k":2,"v":3}\n')
        driver = ROOT / 'target/debug/examples/change_sql_process'
        gate = kill_at_gate(directory, 'files', 'stop_decided', sha(driver), driver)
        cut = json.loads(json.loads(Path(gate['location']).read_text())['payload'])
        assert not cut['sources']['inputs'][1]['ended'] and cut['sources']['inputs'][1]['state']['offset'] == 0
        (directory / 'b/one.json').write_text('{"k":99,"v":99}\n')
        receipt = f.api('/jobs/restore', {'location': gate['location']}, 202)
        failed = wait(lambda: f.job(receipt['job_ids'][0], 'failed'))
        operation = f.api('/operations/' + receipt['id'])
        assert operation['state'] == 'failed' and failed['error']['code'] == 'Validation'
        assert not any(e['kind'] == 'restored' for e in f.events)
        published = cut['prepared']['published']
        assert sha(published) == cut['prepared']['sha256']
        assert set(map(str, Path(cut['sink_root']).glob('part-*.json'))) == {published}
        killed = reboot(f, ['start', '--durable-jobs', '--restart-attempts', '3', '--restart-delay-ms', '50',
                           '--worker', f.origins[0], '--data-dir', str(f.root / 'state'), '--web-address', '127.0.0.1:0'])
        terminal = f.api('/jobs/' + receipt['job_ids'][0])
        assert terminal['state'] == 'failed' and f.api('/operations/' + receipt['id'])['state'] == 'failed'
        return {'case': 'changed-source', 'failed': failed, 'operation': operation, 'killed': killed,
                'driver_sha256': sha(driver), 'gate': gate, 'published_sha256': sha(published), **f.record()}


def main():
    binary = sha(ROOT / 'target/debug/lume')
    root = Path(tempfile.mkdtemp(prefix='durable-changes-', dir=OUT))
    print('evidence', root, flush=True)
    selected = os.environ.get('LUME_DURABLE_CHANGES_CASE', 'all')
    assert selected in ['all', 'operations', 'coordinator', 'pre-input', 'publication', 'missing', 'worker', 'oracle', 'guards', 'readiness']
    checks = []
    for name, run in [('operations', operations), ('coordinator', coordinator_faults), ('pre-input', pre_input_controls), ('publication', sql_publication), ('missing', missing_restore_point), ('worker', worker_faults), ('oracle', oracle), ('guards', admission_guards), ('readiness', changed_source)]:
        if selected in ['all', name]:
            result = run(root)
            checks.extend(result if isinstance(result, list) else [result])
    assert sha(ROOT / 'target/debug/lume') == binary
    (OUT / ('durable-changes-acceptance.json' if selected == 'all' else f'durable-changes-{selected}.json')).write_text(json.dumps({
        'status': 'passed', 'binary_sha256': binary, 'evidence_root': str(root), 'checks': checks,
    }, indent=2) + '\n')
    print('Durable SQL change operations and terminal history survive Coordinator SIGKILL', flush=True)


if __name__ == '__main__':
    main()
