#!/usr/bin/env python3
"""Worker25: actual SQL, strict admission, callback gates and process recovery."""
import collections
import copy
import json
import os
import signal
from pathlib import Path
import tempfile
import time

from concurrent_relational_acceptance import ROOT, fixture, wait
from explain_acceptance import start
from disposal_acceptance import saved
from change_sql_acceptance import SQL, payload, verify
from change_task_acceptance import sha, kill_at_gate
from flink_change_sql_acceptance import reference
from flink_expression_acceptance import normalized_type, normalized_row
from multi_source_network_acceptance import configured

BIN = ROOT / 'target/debug/lume'
OLD = ROOT / 'test-results/lume-pre-worker-changes'
OUT = ROOT / 'test-results'
CAPS = {'version': 25, 'sql_change_tasks': True, 'plan_wire_versions': [9],
        'snapshot_profile': 'sql_change_task', 'snapshot_version': 2,
        'control_protocol': 3, 'execution_scope': 'whole_plan',
        'recovery_plan_wire_versions': list(range(1, 10))}


def rpc(base, path, body, expected):
    import urllib.request
    import urllib.error
    request = urllib.request.Request(base + path, data=json.dumps(body).encode(),
                                     headers={'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            status, raw = response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        status, raw = error.code, error.read().decode()
    assert status == expected, (path, status, raw)
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        assert expected == 422 and ('unknown field' in raw or 'missing field' in raw), raw
        return {'code': 'InvalidBody', 'message': raw}


def get(base, path):
    import urllib.request
    with urllib.request.urlopen(base + path, timeout=15) as response:
        return json.load(response)


def active(f, job, minimum=32):
    started, samples = time.monotonic(), []
    def poll():
        assert f.coordinator.poll() is None, 'owned Coordinator exited'
        j = f.api('/jobs/' + job)
        assert j['state'] != 'failed', j
        sample = {'state': j['state'], 'input_rows': j['metrics']['input_rows'],
                  'output_rows': j['metrics']['output_rows'], 'checkpoints': len(j['checkpoints']),
                  'placements': j['placements']}
        if not samples or any(samples[-1][k] != v for k, v in sample.items()):
            samples.append({**sample, 'seconds': time.monotonic() - started})
            (f.root / (job + '-progress.json')).write_text(json.dumps(samples, indent=2) + '\n')
        return j if j['state'] == 'running' and int(j['metrics']['input_rows']) >= minimum else None
    return wait(poll, 40)


def owned_kill(f, process, expected_binary=BIN):
    assert process in f.processes and process.poll() is None
    proc = Path('/proc') / str(process.pid)
    args = proc.joinpath('cmdline').read_bytes().split(b'\0')[:-1]
    assert [a.decode() for a in args] == process.args
    assert proc.joinpath('cwd').resolve() == ROOT
    proof = {'pid': process.pid, 'argv': process.args,
             'start_ticks': proc.joinpath('stat').read_text().split(') ', 1)[1].split()[19],
             'exe_sha256': sha(proc / 'exe')}
    assert proof['exe_sha256'] == sha(expected_binary)
    process.kill()
    assert process.wait(timeout=10) == -9
    return proof


def admission_guards(f, deployment, point):
    origin = f.servers[0].upstream
    info = get(origin, '/rpc/v1/info')
    assert get(origin, '/rpc/v25/info') == CAPS
    before = f.workers()
    bad_root = f.root / 'must-not-be-created'
    checks = []
    variants = [
        ('version', lambda p: p.__setitem__('version', 24), 400),
        ('foreign-instance', lambda p: p['base'].__setitem__('worker_instance', 'foreign'), 409),
        ('attempt', lambda p: p['base'].__setitem__('attempt_id', '../escape'), 400),
        ('plan-version', lambda p: p['base']['plan'].__setitem__('wire_version', 8), 400),
        ('stage', lambda p: p.__setitem__('stage', None), 422),
        ('durable-options', lambda p: p.__setitem__('options', None), 422),
        ('parallelism', lambda p: p['base']['config'].__setitem__('parallelism', 2), 400),
        ('no-storage', lambda p: p['base'].__setitem__('checkpoint_root', None), 422),
        ('restore-sql', lambda p: (p['base'].__setitem__('restore_from', point['location']), p['base'].__setitem__('sql', 'changed')), 400),
    ]
    for name, mutate, status in variants:
        bad = copy.deepcopy(deployment)
        bad['base']['checkpoint_root'] = str(bad_root)
        bad['base']['job_id'], bad['base']['attempt_id'] = 'guard-job', 'guard-' + name
        mutate(bad)
        error = rpc(origin, '/rpc/v25/tasks/deploy', bad, status)
        assert f.workers() == before and not bad_root.exists(), (name, f.workers(), before)
        checks.append({'case': name, 'error': error})
    for version in [1, 11, 15, 16, 17, 19, 20, 22, 24]:
        error = rpc(origin, f'/rpc/v{version}/recovery/descriptor', {
            'worker_instance': info['instance_id'], 'location': point['location']}, 422)
        assert error['code'] == 'UnsupportedFeature'
        checks.append({'case': f'old-descriptor-{version}', 'error': error})
    old = {'version': 24, 'base': deployment['base'], 'stage': None, 'options': None}
    error = rpc(origin, '/rpc/v24/tasks/deploy', old, 400)
    assert 'Plan8' in error['message'] and f.workers() == before
    checks.append({'case': 'old-deploy-24', 'error': error})
    return checks


def callback_rejection(f, deployment, point, gate):
    """A real RPC owner rejects a fallible report; no new Source input may run."""
    origin = f.servers[0].upstream
    request = copy.deepcopy(deployment)
    base = request['base']
    attempt = base['attempt_id'] = 'reject-' + gate
    base['job_id'], base['restore_from'] = attempt, point['location']
    rpc(origin, '/rpc/v25/tasks/deploy', request, 200)
    identity = {'worker_instance': base['worker_instance'], 'coordinator_id': base['coordinator_id']}
    ack, rejection, events, hit = 0, None, [], False
    deadline = time.monotonic() + 30
    failed = None
    while time.monotonic() < deadline:
        reply = rpc(origin, f'/rpc/v3/tasks/{attempt}/exchange', {
            'request': {'identity': identity, 'ack': ack, 'cancel': False,
                        'command': None, 'callback_error': rejection}, 'command': None}, 200)
        for frame in reply['receipt']['events']:
            if frame['sequence'] <= ack:
                continue
            assert frame['sequence'] == ack + 1
            ack = frame['sequence']
            event = frame['event']
            events.append(frame)
            if event['type'] == gate:
                assert not hit
                hit = True
                rejection = [ack, {'code': 'Io', 'message': 'rejected-' + gate}]
            if event['type'] == 'failed':
                failed = event['payload']
        if failed:
            rpc(origin, f'/rpc/v3/tasks/{attempt}/exchange', {
                'request': {'identity': identity, 'ack': ack, 'cancel': False,
                            'command': None, 'callback_error': None}, 'command': None}, 200)
            break
        time.sleep(.02)
    assert hit and failed and failed['message'] == 'rejected-' + gate, (gate, events)
    assert not any(e['event']['type'] == 'changes' for e in events)
    if gate == 'checkpoint':
        assert not any(e['event']['type'] == 'restored' for e in events)
    return {'gate': gate, 'events': events}


def operations(root):
    dropped = set()
    def lose_reply(deployment, reply, f, server):
        for frame in reply['receipt']['events']:
            event = frame['event']
            if event['type'] in ['decided', 'committed', 'checkpoint'] and event.get('payload', {}).get('kind') in ['savepoint', 'stop']:
                key = (event['type'], event['payload']['kind'])
                if key not in dropped:
                    dropped.add(key)
                    return False
        return True
    with fixture(root, 'operations', workers=1, rpc_version=25, on_exchange=lose_reply) as f:
        start(f, 'whole')
        missing = f.root / 'not-opened.json'
        explained = f.api('/sql/explain', {'sql': f"CREATE TABLE a(k BIGINT) WITH('connector'='filesystem','path'='{missing}','format'='json');SELECT a.k FROM a FULL JOIN (VALUES(CAST(1 AS BIGINT))) b(k) ON a.k=b.k"})
        assert explained['plans'][0]['execution']['layout'] == 'single_task'
        assert not missing.exists() and not f.api('/jobs')['items'] and not f.requests
        job = f.submit(SQL)
        running = active(f, job)
        assert len(running['placements']) == 1 and running['placements'][0]['process_id'] == f.servers[0].worker.pid
        manual, stop = saved(f, job), saved(f, job, 'stop')
        stopped = wait(lambda: f.job(job, 'stopped'))
        cut = verify(stopped)
        assert int(stopped['metrics']['input_rows']) < 240
        assert cut['submission']['sql'] == SQL and stopped['checkpoint_scope'] == 'sql_change_task'
        deployment = f.requests[0]['deployment']
        wait(f.idle)
        guards = admission_guards(f, deployment, stop)
        before = {p: sha(p) for p in stopped['output_files']}
        rejected = [callback_rejection(f, deployment, stop, gate) for gate in ['checkpoint', 'restored']]
        assert {p: sha(p) for p in before} == before
        assert set(map(str, Path(cut['sink_root']).glob('part-*.json'))) == set(before)
        assert max(Path(stop['location']).parent.glob('change-task-*.json')).name == Path(stop['location']).name
        restored = f.api('/jobs/restore', {'location': stop['location']}, 202)
        done = wait(lambda: f.job(restored['job_ids'][0]), 180)
        assert f.api('/operations/' + restored['id'])['state'] == 'succeeded'
        verify(done)
        hashes = {p: sha(p) for p in done['output_files']}
        assert collections.Counter(tuple(r) for r in done['rows']) == collections.Counter({(str(k), '900'): 1 for k in range(4)})
        replays = []
        for _ in range(2):
            replay = f.api('/jobs/restore', {'location': done['checkpoints'][-1]['location']}, 202)
            terminal = wait(lambda: f.job(replay['job_ids'][0]))
            assert terminal['rows'] == done['rows'] and terminal['output_files'] == done['output_files']
            assert {p: sha(p) for p in terminal['output_files']} == hashes
            replays.append(terminal)
        assert dropped == {(event, kind) for event in ['decided', 'committed', 'checkpoint'] for kind in ['savepoint', 'stop']}
        return {'case': 'operations', 'explain': explained, 'running': running, 'manual': manual,
                'stopped': stopped, 'guards': guards, 'callback_rejections': rejected, 'done': done,
                'replays': replays, 'dropped_replies': sorted(dropped), 'sha256': hashes, **f.record()}


def oracle(root):
    cases, refs, proof = reference()
    checks = []
    with fixture(root, 'oracle', workers=1, rpc_version=25) as f:
        start(f, 'whole')
        for case in cases:
            for mode in ['streaming', 'batch']:
                expected = refs[case['id'], mode]
                text = f"SET 'execution.runtime-mode'='{mode}';SET 'lume.memory.limit'='16777216';" + case['sql']
                job = f.submit(text)
                done = wait(lambda: f.job(job), 45)
                types = [normalized_type(v['type']) for v in done['schema']]
                assert types == [normalized_type(v['type']) for v in expected['schema']]
                assert [(v['name'], v['nullable']) for v in done['schema']] == [(v['name'], v['nullable']) for v in expected['schema']]
                want = collections.Counter()
                for row in expected['rows']:
                    want[normalized_row(row['values'], types)] += 1 if row['kind'].startswith('+') else -1
                assert collections.Counter(normalized_row(r, types) for r in done['rows']) == +want, (case['id'], mode, done)
                assert len(done['placements']) == 1 and done['placements'][0]['process_id'] == f.servers[0].worker.pid
                if mode == 'streaming':
                    cut = payload(done['checkpoints'][-1]['location'])
                    assert cut['submission']['sql'] == text
                checks.append({'id': case['id'], 'mode': mode, 'done': done})
                print(case['id'], mode, 'Worker matches fixed Flink', flush=True)
        return {'case': 'oracle', 'reference_provenance': proof, 'checks': checks, **f.record()}


def faults(root):
    checks = []
    for gate in ['decided', 'committed', 'checkpoint']:
        state = {}
        def kill_at_boundary(deployment, reply, f, server):
            if state:
                return True
            for frame in reply['receipt']['events']:
                event = frame['event']
                point = event.get('payload', {})
                if event['type'] == gate and point.get('kind') == 'checkpoint' and int(point.get('source_offset', 0)) >= 24:
                    state.update({'point': point, 'killed': owned_kill(f, server.worker)})
                    return False
            return True
        with fixture(root, 'sigkill-' + gate, workers=2, rpc_version=25, on_exchange=kill_at_boundary) as f:
            configured(f, 'whole', restart=True)
            job = f.submit(SQL)
            done = wait(lambda: f.job(job), 180)
            assert state and done['restart_count'] == 1, (gate, done)
            verify(done)
            assert int(done['metrics']['input_rows']) == 240
            assert len(done['placements']) == 1 and done['placements'][0]['process_id'] != state['killed']['pid'], done['placements']
            assert len({r['deployment']['base']['worker_instance'] for r in f.requests}) == 2
            checks.append({'case': 'sigkill-' + gate, **state, 'done': done, **f.record(allow_stopped=True)})
            print('Worker SIGKILL at', gate, 'restores native SQL lineage', flush=True)
    return checks


def source_readiness(root):
    with fixture(root, 'source-readiness', workers=1, rpc_version=25) as f:
        start(f, 'whole')
        directory = f.root / 'input'
        directory.mkdir()
        for name in ['a', 'b']:
            (directory / name).mkdir()
            (directory / name / 'one.json').write_text('{"k":1,"v":2}\n{"k":2,"v":3}\n')
        driver = ROOT / 'target/debug/examples/change_sql_process'
        gate = kill_at_gate(directory, 'files', 'stop_decided', sha(driver), driver)
        cut = payload(gate['location'])
        assert not cut['sources']['inputs'][1]['ended']
        assert cut['sources']['inputs'][1]['state']['offset'] == 0
        (directory / 'b/one.json').write_text('{"k":99,"v":99}\n')
        restored = f.api('/jobs/restore', {'location': gate['location']}, 202)
        failed = wait(lambda: f.job(restored['job_ids'][0], 'failed'))
        operation = f.api('/operations/' + restored['id'])
        assert operation['state'] == 'failed' and failed['error']['code'] == 'Validation', (failed, operation)
        assert not any(e['kind'] == 'restored' for e in f.events)
        published = cut['prepared']['published']
        assert sha(published) == cut['prepared']['sha256']
        assert set(map(str, Path(cut['sink_root']).glob('part-*.json'))) == {published}
        return {'case': 'source-readiness', 'driver_sha256': sha(driver), 'gate': gate,
                'failed': failed, 'operation': operation, **f.record()}


def mixed_workers(root):
    assert sha(OLD) == '41fe3a5d8f53c649a48acc5f58e55ce8abb4ad02779a63380aa249a64223c9fc'
    with fixture(root, 'mixed', workers=2, rpc_version=25) as f:
        # Replace one owned, idle Worker before the tested Coordinator connects.
        server = f.servers[0]
        server.worker.send_signal(signal.SIGINT)
        assert server.worker.wait(timeout=15) == 0
        server.worker, server.upstream = f.start('worker', '--rpc-address', '127.0.0.1:0', worker=True, binary=OLD)
        start(f, 'whole')
        job = f.submit(SQL)
        active(f, job)
        stop = saved(f, job, 'stop')
        done = wait(lambda: f.job(job, 'stopped'))
        verify(done)
        assert all(r['deployment']['base']['worker_instance'] == f.workers()[1]['instance_id'] for r in f.requests)
        assert done['placements'][0]['process_id'] == f.servers[1].worker.pid
        # A legacy Plan8 Final written by the actual previous executable is
        # described through v25 and remains usable by the mixed current pool.
        legacy_sql = "CREATE TABLE a(k BIGINT) WITH('connector'='datagen','number-of-rows'='4');SELECT a.k,b.k FROM a JOIN (VALUES(CAST(2 AS BIGINT)),(CAST(3 AS BIGINT))) b(k) ON a.k=b.k"
        legacy_job = f.submit(legacy_sql)
        legacy = wait(lambda: f.job(legacy_job))
        # Round-robin starts at index 1 after the first Plan9; submit again if needed.
        if legacy['placements'][0]['process_id'] != server.worker.pid:
            legacy_job = f.submit(legacy_sql)
            legacy = wait(lambda: f.job(legacy_job))
        assert legacy['placements'][0]['process_id'] == server.worker.pid
        point = legacy['checkpoints'][-1]
        legacy_payload = json.loads(json.loads(Path(point['location']).read_text())['payload'])
        assert legacy_payload['version'] == 12 and legacy_payload['plan']['wire_version'] == 8
        replay = f.api('/jobs/restore', {'location': point['location']}, 202)
        terminal = wait(lambda: f.job(replay['job_ids'][0]))
        assert terminal['rows'] == legacy['rows']
        return {'case': 'mixed', 'old_binary_sha256': sha(OLD), 'stopped': done,
                'legacy': legacy, 'replayed_legacy': terminal, **f.record()}


def unsupported_layouts(root):
    checks = []
    for mode in ['blocking']:
        with fixture(root, 'reject-' + mode, workers=2 if 'pipeline' in mode else 1, rpc_version=25) as f:
            start(f, mode)
            before = f.workers()
            sid = f.api('/sql/sessions', {})['id']
            receipt = f.api('/sql/sessions/' + sid + '/statements', {'sql': SQL}, 422)
            assert receipt['code'] == 'UnsupportedFeature' and receipt['job_ids'] == []
            assert not f.api('/jobs')['items'] and f.workers() == before and not f.requests
            checks.append({'case': mode, 'receipt': receipt, **f.record()})
    return checks


def replacement(root):
    checks = []
    for upgrade in [True, False]:
        name = 'upgrade' if upgrade else 'downgrade'
        with fixture(root, name, workers=1, rpc_version=25,
                     worker_binary=OLD if upgrade else BIN) as f:
            configured(f, 'whole', restart=True)
            if upgrade:
                sid = f.api('/sql/sessions', {})['id']
                error = f.api('/sql/sessions/' + sid + '/statements', {'sql': SQL}, 422)
                assert error['job_ids'] == [] and error['code'] == 'UnsupportedFeature'
                text = SQL.replace('FULL JOIN', 'JOIN')
                # This root aggregate still selects Plan9; a plain inner query uses Plan8.
                text = text[:text.index('SELECT COALESCE')] + 'SELECT a.id,b.id FROM a JOIN b ON a.k=b.k'
            else:
                text = SQL
            job = f.submit(text)
            running = active(f, job)
            wait(lambda: len(f.api('/jobs/' + job)['checkpoints']) >= 2)
            server = f.servers[0]
            killed = owned_kill(f, server.worker, OLD if upgrade else BIN)
            server.worker, server.upstream = f.start('worker', '--rpc-address', '127.0.0.1:0',
                                                     worker=True, binary=BIN if upgrade else OLD)
            if upgrade:
                done = wait(lambda: f.job(job), 180)
                assert done['restart_count'] == 1 and len(done['rows']) == 3600
                next_job = f.submit(SQL)
                active(f, next_job)
                saved(f, next_job, 'stop')
                next_done = wait(lambda: f.job(next_job, 'stopped'))
                verify(next_done)
                assert f.requests[-1]['deployment']['base']['worker_instance'] == f.workers()[0]['instance_id']
            else:
                directory = Path(running['checkpoints'][-1]['location']).parent
                before = {str(p): sha(p) for p in directory.glob('change-task-*.json')}
                done = wait(lambda: f.job(job, 'failed'), 45)
                assert done['error']['code'] == 'UnsupportedFeature' and 'Worker25' in done['error']['message'], done
                assert before == {str(p): sha(p) for p in directory.glob('change-task-*.json')}
                assert len(f.requests) == 1 and f.workers()[0]['admitted_tasks'] == 0
                next_done = None
            checks.append({'case': name, 'running': running, 'killed': killed,
                           'done': done, 'after_refresh': next_done, **f.record()})
            print(name, 'refreshes Worker25 capability at the same Coordinator endpoint', flush=True)
    return checks


def main():
    binary = sha(BIN)
    root = Path(tempfile.mkdtemp(prefix='worker-changes-', dir=OUT))
    checks = []
    selected = os.environ.get('LUME_WORKER_CHANGES_CASE', 'all')
    assert selected in ['all', 'operations', 'oracle', 'faults', 'readiness', 'mixed', 'unsupported', 'replacement']
    for name, action in [('operations', operations), ('oracle', oracle), ('faults', faults),
                         ('readiness', source_readiness), ('mixed', mixed_workers), ('unsupported', unsupported_layouts),
                         ('replacement', replacement)]:
        if selected in ['all', name]:
            result = action(root)
            checks.extend(result if isinstance(result, list) else [result])
            print(name, 'passed', flush=True)
    assert sha(BIN) == binary
    report = OUT / ('worker-changes-acceptance.json' if selected == 'all' else f'worker-changes-{selected}.json')
    report.write_text(json.dumps({'status': 'passed', 'binary_sha256': binary,
                                 'evidence_root': str(root), 'checks': checks}, indent=2) + '\n')


if __name__ == '__main__':
    main()
