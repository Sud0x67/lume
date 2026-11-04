#!/usr/bin/env python3
"""Real colocated streaming readers, independent cuts and process recovery."""
import collections
import contextlib
import hashlib
import json
import pathlib
import signal
import subprocess
import tempfile
import threading
import urllib.parse

from concurrent_relational_acceptance import ROOT, fixture, wait
from explain_acceptance import start, call
from disposal_acceptance import saved, rpc

BIN = ROOT / 'target/debug/lume'
OLD = ROOT / 'test-results/lume-pre-stream-union'


def sha(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def hashes(out):
    return {p.name: sha(p) for p in out.glob('part-*.json')}


def sources():
    return ''.join(f"CREATE TABLE {name}(id BIGINT) WITH ('connector'='datagen','number-of-rows'='120','rows-per-second'='40');" for name in ['a', 'b'])


def sql(out, backend='disk'):
    return f"SET 'lume.state.backend'='{backend}';SET 'lume.memory.limit'='4194304';SET 'execution.checkpointing.interval'='200 ms';" + sources() + f"CREATE TABLE o(id BIGINT,src INT) WITH ('connector'='filesystem','path'='{out}','format'='json');INSERT INTO o SELECT id,1 AS src FROM a WHERE id%2=0 UNION ALL SELECT id,2 AS src FROM b WHERE id%3=0"


def inputs(f, job, n=12):
    return wait(lambda: (lambda j: j if int(j['metrics']['input_rows']) >= n else None)(f.api('/jobs/' + job)))


def physical(out):
    actual = collections.Counter((int(r['id']), int(r['src'])) for p in out.glob('part-*.json') for line in p.read_text().splitlines() if (r := json.loads(line)))
    expected = collections.Counter([(n, 1) for n in range(1, 121) if n % 2 == 0] + [(n, 2) for n in range(1, 121) if n % 3 == 0])
    assert actual == expected, (actual - expected, expected - actual)
    return {'physical_rows': sum(actual.values()), 'sha256': hashes(out)}


def payload(point):
    p = json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload'])
    assert p['version'] == 9 and p['plan']['wire_version'] == 6
    cut = p['stream_cut']
    assert cut['version'] == 1 and len(cut['inputs']) == 2
    assert int(point['source_offset']) == cut['input_rows'] == sum(i['state']['offset'] for i in cut['inputs'])
    assert cut['rows'] == int(p['state']['metrics']['input_rows']) == sum(i['delivered'] for i in cut['inputs'])
    assert cut['inputs'][0]['state']['offset'] == cut['inputs'][0]['delivered'] * 2
    assert cut['inputs'][1]['delivered'] == sum(n % 3 == 0 for n in range(1, cut['inputs'][1]['state']['offset'] + 1))
    return p


def stop_coordinator(f, kill=False):
    assert f.coordinator.poll() is None
    f.coordinator.send_signal(signal.SIGKILL if kill else signal.SIGINT)
    f.coordinator.wait(timeout=15)


def malformed(f, original):
    info = f.workers()[0]
    variants = [
        ('parallelism', lambda p: p['config'].__setitem__('parallelism', 2)),
        ('terminal-kind', lambda p: p.__setitem__('terminal', True)),
        ('cursor', lambda p: p['stream_cut'].__setitem__('cursor', 2)),
        ('raw-total', lambda p: p['stream_cut'].__setitem__('input_rows', 0)),
        ('mapped-total', lambda p: p['stream_cut'].__setitem__('rows', 0)),
        ('leaf-identity', lambda p: p['stream_cut']['inputs'][0].__setitem__('path', 'wrong')),
        ('missing-leaf', lambda p: p['stream_cut']['inputs'].pop()),
        ('ended-before-bound', lambda p: p['stream_cut']['inputs'][1].__setitem__('ended', True)),
        ('legacy-relabel', lambda p: p.__setitem__('version', 7)),
        ('legacy-plan-relabel', lambda p: p['plan'].__setitem__('wire_version', 3)),
    ]
    errors = []
    for name, mutate in variants:
        p = json.loads(json.dumps(original))
        mutate(p)
        raw = json.dumps(p)
        path = f.root / ('bad-' + name + '.json')
        path.write_text(json.dumps({'version': 1, 'sha256': hashlib.sha256(raw.encode()).hexdigest(), 'payload': raw}))
        error = rpc(f.servers[0].upstream, '/rpc/v20/recovery/descriptor', {'worker_instance': info['instance_id'], 'location': str(path)}, 400)
        assert error['code'] == 'Validation', error
        errors.append({'case': name, 'error': error})
    return errors


def malformed_deployments(f):
    request = f.requests[0]['deployment']
    server = next(s for s, info in zip(f.servers, f.workers()) if info['instance_id'] == request['base']['worker_instance'])
    before = [w['admitted_tasks'] for w in f.workers()]
    errors = []
    for name, mutate, status in [
        ('wrong-version', lambda p: p.__setitem__('version', 19), 400),
        ('wrong-owner', lambda p: p['base'].__setitem__('worker_instance', 'not-owner'), 409),
        ('wrong-plan', lambda p: p['base']['plan'].__setitem__('wire_version', 3), 400),
        ('aggregate-flag', lambda p: p['base']['plan']['kernel'].__setitem__('aggregate', True), 400),
    ]:
        bad = json.loads(json.dumps(request))
        mutate(bad)
        errors.append({'case': name, 'error': rpc(server.upstream, '/rpc/v20/tasks/deploy', bad, status)})
    assert [w['admitted_tasks'] for w in f.workers()] == before
    return errors


def basic(root):
    checks = []
    for mode in ['local', 'whole', 'durable']:
        with fixture(root, mode, rpc_version=20) as f:
            args = start(f, mode)
            out = f.root / 'out'
            job = f.submit(sql(out))
            inputs(f, job)
            point = saved(f, job, 'stop')
            wait(lambda: f.job(job, 'stopped'))
            p = payload(point)
            before = hashes(out)
            old = subprocess.run([str(OLD), 'job', 'restore', '--from', point['location']], cwd=ROOT, capture_output=True, text=True, timeout=15)
            assert old.returncode != 0 and 'unknown checkpoint payload version' in old.stderr, old.stderr
            assert hashes(out) == before
            rejected = malformed(f, p) if mode == 'whole' else []
            deployment_errors = malformed_deployments(f) if mode == 'whole' else []
            if mode == 'durable':
                stop_coordinator(f)
                old_start = subprocess.run([str(OLD), *args], cwd=ROOT, capture_output=True, text=True, timeout=15)
                assert old_start.returncode != 0 and 'unknown plan wire version' in old_start.stderr, old_start.stderr
                assert hashes(out) == before
                f.coordinator, f.endpoint = f.start(*args)
                assert f.api('/jobs/' + job)['state'] == 'stopped'
            resumed = f.api('/jobs/restore', {'location': point['location']}, 202)['job_ids'][0]
            done = wait(lambda: f.job(resumed), 35)
            assert done['metrics']['input_rows'] == '100', done
            assert done['checkpoint_scope'] == 'streaming_input_vector'
            assert any(n['label'] == 'Union All' for n in done['graph']['nodes']), done['graph']
            assert all(sha(out / n) == h for n, h in before.items())
            final = max(done['checkpoints'], key=lambda x: x['id'])
            final_payload = payload(final)
            assert final['kind'] == 'final' and all(i['ended'] for i in final_payload['stream_cut']['inputs'])
            frozen = hashes(out)
            terminal = f.api('/jobs/restore', {'location': final['location']}, 202)['job_ids'][0]
            wait(lambda: f.job(terminal), 20)
            assert hashes(out) == frozen
            checks.append({'case': 'stop-restore-' + mode, 'point': point, 'cut': p['stream_cut'], 'done': done, 'physical': physical(out), 'malformed': rejected, 'malformed_deployments': deployment_errors, 'old_reader_stderr': old.stderr, 'terminal_replay_unchanged': True, **f.record()})
            print(mode, 'independent CPF9 cuts, Stop/restore and 100 exact physical rows passed', flush=True)
    for backend in ['memory', 'disk']:
        with fixture(root, 'aggregate-' + backend, rpc_version=20) as f:
            start(f, 'whole')
            text = f"SET 'lume.state.backend'='{backend}';SET 'lume.memory.limit'='4194304';" + sources() + 'SELECT id%3 AS k,COUNT(*) AS n,SUM(id) AS total FROM (SELECT id FROM a UNION ALL SELECT id FROM b) u GROUP BY id%3'
            job = f.submit(text)
            inputs(f, job)
            point = saved(f, job, 'stop')
            wait(lambda: f.job(job, 'stopped'))
            resumed = f.api('/jobs/restore', {'location': point['location']}, 202)['job_ids'][0]
            done = wait(lambda: f.job(resumed), 35)
            expected = sorted([[str(k), '80', str(sum(n for n in range(1, 121) if n % 3 == k) * 2)] for k in range(3)])
            assert sorted(done['rows']) == expected and done['metrics']['input_rows'] == '240', done
            checks.append({'case': 'aggregate-restore-' + backend, 'point': point, 'done': done, **f.record()})
            print(backend, 'root grouped state restores over both independent readers', flush=True)
    return checks


def worker_failure(root):
    with fixture(root, 'worker-sigkill', rpc_version=20) as f:
        start(f, 'whole')
        out = f.root / 'out'
        job = f.submit(sql(out))
        inputs(f, job)
        point = saved(f, job)
        view = f.api('/jobs/' + job)
        pid = next(p['process_id'] for p in view['placements'] if p['role'] == 'whole')
        server = next(s for s in f.servers if s.worker.pid == pid)
        server.worker.kill()
        server.worker.wait(timeout=10)
        wait(lambda: f.job(job, 'failed'), 20)
        worker, _ = f.start('worker', '--rpc-address', urllib.parse.urlparse(server.upstream).netloc, worker=True)
        server.worker = worker
        start(f, 'whole')
        resumed = f.api('/jobs/restore', {'location': point['location']}, 202)['job_ids'][0]
        done = wait(lambda: f.job(resumed), 35)
        assert done['metrics']['input_rows'] == '100'
        return {'case': 'worker-sigkill-restore', 'killed_pid': pid, 'replacement_pid': worker.pid, 'done': done, 'physical': physical(out), **f.record()}


def coordinator_failure(root):
    state, gate, release, lock = {'armed': False}, threading.Event(), threading.Event(), threading.Lock()

    def hook(deployment, reply, f, server):
        for frame in reply.get('receipt', reply).get('events', []):
            event = frame['event']
            p = event.get('payload', {})
            with lock:
                hit = state['armed'] and event['type'] == 'decided' and p.get('kind') == 'savepoint' and int(p.get('source_offset', 0)) > 0
                if hit:
                    state['armed'], state['point'] = False, p
            if hit:
                gate.set()
                release.wait(20)
                return False
        return True

    with fixture(root, 'coordinator-sigkill', rpc_version=20, on_exchange=hook) as f, contextlib.ExitStack() as releases:
        releases.callback(release.set)
        args = start(f, 'durable')
        stop_coordinator(f)
        args += ['--restart-attempts', '3', '--restart-delay-ms', '10']
        f.coordinator, f.endpoint = f.start(*args)
        out = f.root / 'out'
        job = f.submit(sql(out))
        inputs(f, job)
        created = f.api('/jobs/' + job)['created_at']
        state['armed'] = True
        op = f.api('/jobs/' + job + '/actions', {'action': 'savepoint'}, 202)
        assert gate.wait(20)
        point = state['point']
        p = payload(point)
        prepared = p['prepared_sink']['handle']
        assert pathlib.Path(prepared['pending']).exists() and not pathlib.Path(prepared['published']).exists()
        stop_coordinator(f, True)
        release.set()
        f.coordinator, f.endpoint = f.start(*args)
        done = wait(lambda: f.job(job), 40)
        assert done['created_at'] == created and done['restart_count'] == 1 and done['metrics']['input_rows'] == '100', done
        original = f.api('/operations/' + op['id'])
        assert original['state'] in ['succeeded', 'recovery_required'], original
        return {'case': 'coordinator-unreported-decision-sigkill', 'point': point, 'cut': p['stream_cut'], 'original_operation': original, 'same_job': done, 'physical': physical(out), **f.record()}


def capability_boundaries(root):
    checks = []
    for name, mode, binary in [('old-worker', 'whole', OLD), ('pre-v21-pipeline', 'pipeline', ROOT / 'test-results/lume-pre-multi-source')]:
        with fixture(root, name, rpc_version=20, worker_binary=binary) as f:
            start(f, mode)
            source = f.root / 'not-opened.json'
            text = f"CREATE TABLE a(id BIGINT) WITH ('connector'='filesystem','path'='{source}','format'='json');SELECT id FROM a UNION ALL SELECT CAST(1 AS BIGINT) AS id"
            error = call(f.endpoint, '/sql/explain', {'sql': text}, 422)
            assert error['code'] == 'UnsupportedFeature' and not source.exists() and f.api('/jobs')['items'] == [], error
            assert all(w['admitted_tasks'] == 0 for w in f.workers())
            checks.append({'case': 'reject-' + name + '-before-input', 'error': error, **f.record()})
    return checks


def main():
    binary = sha(BIN)
    checks = []
    with tempfile.TemporaryDirectory(prefix='lume-stream-union-') as temp:
        root = pathlib.Path(temp)
        checks += basic(root)
        checks.append(worker_failure(root))
        print('actual Worker SIGKILL and vector restoration passed', flush=True)
        checks.append(coordinator_failure(root))
        print('actual Coordinator SIGKILL before decision acknowledgement and same-Job recovery passed', flush=True)
        checks += capability_boundaries(root)
    assert sha(BIN) == binary
    (ROOT / 'test-results/stream-union-acceptance.json').write_text(json.dumps({'status': 'passed', 'scope': 'colocated stateless streaming inputs, UNION ALL, root aggregate state, CPF9/Plan6/Worker20, explicit and durable whole-task recovery', 'binary_sha256': binary, 'historical_sha256': sha(OLD), 'checks': checks}, indent=2) + '\n')
    print(len(checks), 'native streaming UNION ALL scenarios passed', flush=True)


if __name__ == '__main__':
    main()
