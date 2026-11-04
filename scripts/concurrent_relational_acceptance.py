#!/usr/bin/env python3
"""Real-process ready-queue scheduling, cancellation, admission and recovery."""
import contextlib
import http.server
import json
import os
import pathlib
import select
import signal
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request

from relational_batch_acceptance import call

ROOT = pathlib.Path(__file__).resolve().parents[1]
BIN = str(ROOT / 'target/debug/lume')


def wait(poll, timeout=40):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = poll()
        if result:
            return result
        time.sleep(.025)
    raise AssertionError('condition was not observed')


def table(name, rows=40, rate=20):
    return f"CREATE TABLE {name}(k BIGINT) WITH ('connector'='datagen','number-of-rows'='{rows}','rows-per-second'='{rate}');"


def sql(rows=40, rate=20):
    return "SET 'execution.runtime-mode'='batch';" + table('a', rows, rate) + table('b', rows, rate) + 'SELECT COUNT(*) AS n FROM a JOIN b ON a.k=b.k'


class Fixture:
    def __init__(self, root, workers=2, slots=1, memory=536870912, gate=False, await_second=False, fail_journal=False, rpc_version=12, on_deploy=None, on_exchange=None, worker_binary=None, hide_v13=False, broadcast=False, hide_v14=False, hide_v15=False, hide_v16=False, on_maintenance=None, on_pull=None, on_rpc=None, additional_rpc_versions=()):
        self.root, self.processes, self.servers = root, [], []
        self.on_maintenance, self.maintenance_requests = on_maintenance, []
        self.on_pull = on_pull
        self.on_rpc = on_rpc
        self.deploy_paths = {f'/rpc/v{v}/tasks/deploy' for v in (rpc_version, *additional_rpc_versions)}
        self.lock, self.requests, self.events, self.errors = threading.Lock(), [], [], []
        self.gate, self.fast_join, self.slow_held = gate, threading.Event(), threading.Event()
        self.await_second = await_second
        self.fail_journal = fail_journal
        self.rpc_version, self.on_deploy, self.on_exchange = rpc_version, on_deploy, on_exchange
        self.hide_v16 = hide_v16
        self.hide_v15 = hide_v15
        self.hide_v13 = hide_v13
        self.broadcast, self.hide_v14 = broadcast, hide_v14
        self.second_started = threading.Event()
        self.origins = []
        fixture = self

        class Proxy(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                self.forward()

            def do_POST(self):
                self.forward()

            def forward(self):
                try:
                    self.inner()
                except (BrokenPipeError, ConnectionResetError):
                    pass
                except BaseException as error:
                    fixture.errors.append(repr(error))
                    self.connection.close()

            def inner(self):
                if (fixture.hide_v16 and self.path=='/rpc/v16/info') or (fixture.hide_v15 and self.path=='/rpc/v15/info') or (fixture.hide_v13 and self.path=='/rpc/v13/info') or (fixture.hide_v14 and self.path=='/rpc/v14/info'):
                    raw=json.dumps({'code':'NotFound','message':'capability not advertised'}).encode()
                    self.send_response(404);self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw)
                    return
                data = self.rfile.read(int(self.headers.get('Content-Length', '0'))) if self.command == 'POST' else None
                body = json.loads(data) if data else None
                maintenance = self.path.startswith('/rpc/v18/tasks/') and self.path.endswith('/dispose-savepoint')
                if maintenance and fixture.on_maintenance:
                    fixture.on_maintenance('before', body, None, fixture, self.server)
                deployment = None
                if self.path in fixture.deploy_paths:
                    deployment = body
                    action = body.get('action', {})
                    if fixture.gate and isinstance(action, dict) and action.get('execute', {}).get('stage') == 2:
                        fixture.fast_join.set()
                    if fixture.await_second and isinstance(action, dict) and action.get('execute', {}).get('stage') == 0:
                        assert fixture.second_started.wait(4), 'sibling input did not start before the failing Source'
                    if fixture.fail_journal and isinstance(action, dict) and action.get('execute', {}).get('stage') == 0:
                        assert fixture.second_started.wait(4), 'sibling input did not start before the journal failure'
                        # The deployment intent is already durable. Make the
                        # following deployment-fact atomic replacement fail.
                        graph = pathlib.Path(body['base']['checkpoint_root']) / body['base']['job_id'] / 'batch-graph.json'
                        graph.unlink()
                        graph.mkdir()
                    if fixture.on_deploy:
                        fixture.on_deploy(body, fixture, self.server)
                elif self.path.endswith('/exchange'):
                    attempt = self.path.split('/')[-2]
                    with fixture.lock:
                        deployment = next((r['deployment'] for r in fixture.requests if r['deployment']['base']['attempt_id'] == attempt), None)
                req = urllib.request.Request(self.server.upstream + self.path, data=data, headers={'Content-Type': 'application/json'})
                try:
                    with urllib.request.urlopen(req, timeout=15) as response:
                        status, raw = response.status, response.read()
                except urllib.error.HTTPError as error:
                    status, raw = error.code, error.read()
                except (urllib.error.URLError, OSError) as error:
                    status, raw = 502, json.dumps({'code': 'Io', 'message': str(error)}).encode()
                if status == 200 and raw and self.path.startswith(('/rpc/v3/tasks/', '/rpc/v21/tasks/')) and self.path.endswith('/pull') and fixture.on_pull:
                    raw = fixture.on_pull(body, raw, fixture, self.server)
                if self.path in fixture.deploy_paths:
                    with fixture.lock:
                        fixture.requests.append({'time': time.monotonic(), 'deployment': body, 'status': status})
                if status == 200 and deployment and self.path.endswith('/exchange'):
                    action = deployment.get('action', {})
                    stage = action.get('execute', {}).get('stage') if isinstance(action, dict) else None
                    reply = json.loads(raw)
                    request = body.get('request', body)
                    with fixture.lock:
                        if request.get('cancel'):
                            fixture.events.append({'time': time.monotonic(), 'stage': stage, 'kind': 'cancel'})
                    for event in reply.get('receipt', reply).get('events', []):
                        kind = event['event']['type']
                        with fixture.lock:
                            fixture.events.append({'time': time.monotonic(), 'stage': stage, 'kind': kind})
                        if stage == 1 and kind == 'started':
                            fixture.second_started.set()
                        if fixture.gate and stage in (4, 5) and kind == 'finished':
                            fixture.slow_held.set()
                            if not fixture.fast_join.wait(4):
                                fixture.errors.append('fast Join waited for unrelated slow Sources')
                    if fixture.on_exchange and not fixture.on_exchange(deployment, reply, fixture, self.server):
                        try:
                            self.connection.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass
                        self.connection.close()
                        return
                if maintenance:
                    decoded=json.loads(raw)
                    fixture.maintenance_requests.append({'path':self.path,'upstream':self.server.upstream,'request':body,'status':status,'reply':decoded})
                    if fixture.on_maintenance and fixture.on_maintenance('after',body,decoded,fixture,self.server) is False:
                        self.connection.close()
                        return
                if fixture.on_rpc:
                    observed = fixture.on_rpc(self.path, body, status, raw, fixture, self.server)
                    if observed is False:
                        try:
                            self.connection.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass
                        self.connection.close()
                        return
                    if isinstance(observed, bytes):
                        raw = observed
                self.send_response(status)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        for _ in range(workers):
            worker, upstream = self.start('worker', '--rpc-address', '127.0.0.1:0', '--slots', str(slots), '--memory-bytes', str(memory), worker=True, binary=worker_binary)
            server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Proxy)
            server.upstream = upstream
            server.worker = worker
            self.servers.append(server)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.origins.append(f'http://127.0.0.1:{server.server_address[1]}')
        self.coordinator, self.endpoint = self.start_coordinator()

    def start(self, *args, worker=False, binary=None, environment=None):
        log = (self.root / f'process-{len(self.processes)}.log').open('w')
        process = subprocess.Popen([str(binary or BIN), *args], cwd=ROOT, stdout=subprocess.PIPE, stderr=log, text=True,
                                   env=None if environment is None else {**os.environ, **environment})
        log.close()
        self.processes.append(process)
        assert select.select([process.stdout], [], [], 20)[0], args
        line = process.stdout.readline().strip()
        prefix = 'Lume Worker ' if worker else 'Lume Console '
        assert line.startswith(prefix), (args, line, process.poll())
        endpoint = line.removeprefix(prefix)
        # A bound listener announcement precedes the async serve loop. Tests
        # may immediately stop/restart an empty process, so wait for actual HTTP
        # readiness rather than racing that loop and its shutdown future.
        ready = '/rpc/v1/info' if worker else '/api/v1/cluster'
        with urllib.request.urlopen(endpoint + ready, timeout=10) as response:
            assert response.status == 200
            json.load(response)
        return process, endpoint

    def start_coordinator(self, plain=False):
        args = [] if plain else ['--batch-stages', '--batch-retries', '0', *(['--batch-broadcast'] if self.broadcast else [])]
        for origin in self.origins:
            args.extend(['--worker', origin])
        return self.start('start', *args, '--web-address', '127.0.0.1:0', '--data-dir', str(self.root / ('holder' if plain else 'state')))

    def api(self, path, body=None, expected=200, endpoint=None):
        return call(endpoint or self.endpoint, '/api/v1' + path, body, expected)

    def submit(self, text, endpoint=None):
        session = self.api('/sql/sessions', {}, endpoint=endpoint)['id']
        result = self.api('/sql/sessions/' + session + '/statements', {'sql': text}, 202, endpoint)
        assert not result.get('error') and len(result.get('job_ids', [])) == 1, result
        return result['job_ids'][0]

    def job(self, job, state='succeeded'):
        value = self.api('/jobs/' + job)
        assert state != 'succeeded' or value['state'] != 'failed', value
        return value if value['state'] == state else None

    def overlap(self, job):
        value = self.api('/jobs/' + job)
        running = [s for s in value.get('relational_stages') or [] if s['phase'] == 'running']
        return value if len(running) == 2 else None

    def workers(self):
        return [call(origin, '/rpc/v1/info') for origin in self.origins]

    def idle(self):
        current = self.workers()
        # admitted_tasks also counts retained idempotency identities. They are
        # neither live execution nor reserved reporting/storage resources.
        return current if all(w['active_tasks'] == w['reserved_bytes'] == w['queued_event_bytes'] == 0 for w in current) else None

    def record(self, allow_stopped=False):
        assert not self.errors, self.errors
        stopped = [{'pid':s.worker.pid, 'returncode':s.worker.poll()} for s in self.servers if s.worker.poll() is not None]
        assert allow_stopped or not stopped, stopped

        def live_idle():
            workers = [call(origin, '/rpc/v1/info') for origin,server in zip(self.origins,self.servers) if server.worker.poll() is None]
            return workers if all(w['active_tasks'] == w['reserved_bytes'] == w['queued_event_bytes'] == 0 for w in workers) else None

        return {'requests': self.requests, 'events': self.events, 'idle_workers': wait(live_idle, 15), 'stopped_workers':stopped}

    def close(self):
        self.fast_join.set()
        for process in reversed(self.processes):
            if process.poll() is None:
                process.send_signal(signal.SIGINT)
                process.wait(timeout=15)
        for server in self.servers:
            server.shutdown()
            server.server_close()


@contextlib.contextmanager
def fixture(root, name, **options):
    work = root / name
    work.mkdir()
    instance = Fixture(work, **options)
    try:
        yield instance
    except BaseException:
        for path in work.glob('process-*.log'):
            if path.stat().st_size:
                print(path.name, path.read_text()[-3000:])
        raise
    finally:
        instance.close()


def main():
    checks = []
    with tempfile.TemporaryDirectory(prefix='lume-concurrent-rel-') as directory:
        root = pathlib.Path(directory)
        with fixture(root, 'overlap') as f:
            job = f.submit(sql(200, 20))
            overlapping = wait(lambda: f.overlap(job))
            active = f.workers()
            assert sum(w['active_tasks'] for w in active) == 2, active
            env = {**os.environ, 'LUME_TEST_URL': f.endpoint, 'LUME_CONCURRENT_REL_JOB': job}
            subprocess.run(['npm', 'exec', '--', 'playwright', 'test', 'concurrent-relational.spec.ts', '--output', str(root / 'browser')], cwd=ROOT / 'web/lume-console', env=env, check=True, timeout=60)
            done = wait(lambda: f.job(job))
            assert done['rows'] == [['200']] and done['metrics']['input_rows'] == '400', done
            assert len(done['checkpoints']) == 1 and done['checkpoints'][0]['kind'] == 'final', done
            checks.append({'case': 'overlap', 'running': overlapping, 'active_workers': active, 'done': done, **f.record()})
            print('two real input tasks overlap; Console passed', flush=True)
        with fixture(root, 'ready', slots=2, gate=True) as f:
            text = "SET 'execution.runtime-mode'='batch';" + ''.join(table(n, 4, 1000) for n in ('a', 'b', 'c', 'd'))
            text += 'SELECT COUNT(*) FROM (SELECT a.k FROM a JOIN b ON a.k=b.k) AS fast JOIN (SELECT c.k FROM c JOIN d ON c.k=d.k) AS slow ON fast.k=slow.k'
            job = f.submit(text)
            done = wait(lambda: f.job(job))
            assert f.slow_held.is_set() and f.fast_join.is_set() and done['rows'] == [['4']], done
            checks.append({'case': 'ready_without_wave_barrier', 'done': done, **f.record()})
            print('fast branch advances while unrelated Source completion is held', flush=True)
        for name, options in [('one_slot', {'workers': 1, 'slots': 1}), ('byte_ceiling', {'workers': 1, 'slots': 4, 'memory': 80 * 1024 * 1024})]:
            with fixture(root, name, **options) as f:
                job = f.submit(sql())
                peak = 0
                deadline = time.monotonic() + 40
                while not (done := f.job(job)):
                    assert time.monotonic() < deadline, (name, f.workers())
                    peak = max(peak, sum(w['active_tasks'] for w in f.workers()))
                    time.sleep(.025)
                assert peak == 1 and done['rows'] == [['40']], (peak, done)
                assert done['batch_recovery']['retries'] == 0, done
                checks.append({'case': name, 'peak_active': peak, 'done': done, **f.record()})
                print(name + ' limits concurrency without graph retry', flush=True)
        with fixture(root, 'cancel') as f:
            job = f.submit(sql(100000, 20))
            wait(lambda: f.overlap(job))
            f.api('/jobs/' + job + '/actions', {'action': 'cancel'}, 202)
            done = wait(lambda: f.job(job, 'cancelled'), 20)
            assert done['rows'] == done['checkpoints'] == [] and done['batch_recovery']['retries'] == 0, done
            record = f.record()
            assert {e['stage'] for e in record['events'] if e['kind'] == 'cancel'} == {0, 1}, record
            checks.append({'case': 'cancel_all_running', 'done': done, **record})
            print('cancel retires both active inputs without output', flush=True)
        with fixture(root, 'restart') as f:
            job = f.submit(sql(100, 20))
            wait(lambda: f.overlap(job))
            f.coordinator.kill()
            f.coordinator.wait(timeout=10)
            f.coordinator, f.endpoint = f.start_coordinator()
            done = wait(lambda: f.job(job), 45)
            assert done['rows'] == [['100']] and done['metrics']['input_rows'] == '200', done
            assert done['batch_recovery']['coordinator_recoveries'] == 1 and done['batch_recovery']['retries'] == 0, done
            checks.append({'case': 'restart_two_running', 'done': done, **f.record()})
            print('same Job recovers after Coordinator SIGKILL with two live inputs', flush=True)
        with fixture(root, 'failed_sibling', await_second=True) as f:
            bad = f.root / 'bad.jsonl'
            bad.write_text('{"k":"not-an-integer"}\n')
            text = "SET 'execution.runtime-mode'='batch';" + f"CREATE TABLE a(k BIGINT) WITH ('connector'='filesystem','path'='{bad}','format'='json');"
            text += table('b', 100000, 20) + 'SELECT COUNT(*) FROM a JOIN b ON a.k=b.k'
            job = f.submit(text)
            done = wait(lambda: f.job(job, 'failed'), 20)
            assert f.second_started.is_set() and done['rows'] == done['checkpoints'] == [], done
            record = f.record()
            assert any(e['stage'] == 1 and e['kind'] == 'cancel' for e in record['events']), record
            assert not any(isinstance(r['deployment']['action'], dict) and r['deployment']['action'].get('execute', {}).get('stage') == 2 for r in record['requests']), record
            checks.append({'case': 'failure_cancels_live_sibling', 'done': done, **record})
            print('Source execution failure cancels its live sibling before Join', flush=True)
        with fixture(root, 'resource_failure', await_second=True) as f:
            large = f.root / 'large.jsonl'
            large.write_text(json.dumps({'s': 'x' * (256 * 1024)}) + '\n')
            text = "SET 'execution.runtime-mode'='batch';" + f"CREATE TABLE a(s STRING) WITH ('connector'='filesystem','path'='{large}','format'='json');"
            text += table('b', 100000, 20) + 'SELECT a.s FROM a CROSS JOIN b'
            started = time.monotonic()
            job = f.submit(text)
            done = wait(lambda: f.job(job, 'failed'), 20)
            elapsed = time.monotonic() - started
            assert elapsed < 8 and done['error']['code'] == 'ResourceExhausted', (elapsed, done)
            record = f.record()
            first = [r for r in record['requests'] if isinstance(r['deployment']['action'], dict) and r['deployment']['action'].get('execute', {}).get('stage') == 0]
            assert len(first) == 1 and first[0]['status'] == 200, first
            assert any(e['stage'] == 1 and e['kind'] == 'cancel' for e in record['events']), record
            checks.append({'case': 'execution_resource_failure_is_not_admission_retry', 'elapsed_seconds': elapsed, 'done': done, **record})
            print('admitted task resource failure fails promptly without admission retry', flush=True)
        with fixture(root, 'driver_ceiling', workers=1, slots=64, memory=4 * 1024 * 1024 * 1024) as f:
            # A balanced tree stays inside the public relation-depth bound while
            # presenting more independent ready Sources than the driver ceiling.
            def tree(names):
                if len(names) == 1:
                    return names[0]
                midpoint = len(names) // 2
                return f'({tree(names[:midpoint])} CROSS JOIN {tree(names[midpoint:])})'

            names = [f't{i}' for i in range(34)]
            text = "SET 'execution.runtime-mode'='batch';" + ''.join(table(name, 100000, 20) for name in names) + 'SELECT COUNT(*) FROM ' + tree(names)
            job = f.submit(text)

            def at_ceiling():
                current = f.api('/jobs/' + job)
                assert current['state'] != 'failed', current
                sources = [s for s in current.get('relational_stages') or [] if s['label'] == 'Input']
                if len([s for s in sources if s['phase'] == 'running']) == 32:
                    return current
                return None

            running = wait(at_ceiling)
            assert f.workers()[0]['active_tasks'] == 32
            time.sleep(.25)
            assert f.workers()[0]['active_tasks'] == 32
            f.api('/jobs/' + job + '/actions', {'action': 'cancel'}, 202)
            done = wait(lambda: f.job(job, 'cancelled'), 20)
            record = f.record()
            executed = [r for r in record['requests'] if isinstance(r['deployment']['action'], dict)]
            assert len(executed) == 32 and done['rows'] == done['checkpoints'] == [], (len(executed), done)
            checks.append({'case': 'driver_ceiling_32', 'running': running, 'done': done, **record})
            print('34 ready Sources on 64 slots run only 32 drivers; cancellation drains all', flush=True)
        with fixture(root, 'journal_failure', fail_journal=True) as f:
            job = f.submit(sql(100000, 20))
            done = wait(lambda: f.job(job, 'failed'), 20)
            assert f.second_started.is_set() and done['rows'] == done['checkpoints'] == [], done
            record = f.record()
            assert {e['stage'] for e in record['events'] if e['kind'] == 'cancel'} == {0, 1}, record
            checks.append({'case': 'journal_failure_cancels_live_drivers', 'done': done, **record})
            print('failed deployment-fact publication fences and cancels both drivers before EOF', flush=True)
        with fixture(root, 'contention', workers=1) as f:
            _, holder = f.start_coordinator(plain=True)
            busy = f.submit("SET 'execution.runtime-mode'='streaming';" + table('busy', 100000, 20) + 'SELECT k FROM busy', endpoint=holder)
            wait(lambda: f.workers()[0]['active_tasks'] == 1)
            job = f.submit(sql(4, 1000))
            wait(lambda: len([r for r in f.requests if r['status'] != 200]) >= 3)
            f.api('/jobs/' + busy + '/actions', {'action': 'cancel'}, 202, holder)
            done = wait(lambda: f.job(job))
            prepares = [r['deployment']['base']['attempt_id'] for r in f.requests if r['deployment']['action'] == 'prepare']
            registry = json.loads(json.loads((f.root / 'state/checkpoints' / job / 'batch-graph.json').read_text())['payload'])
            assert len(prepares) >= 4 and len(set(prepares)) == 1, prepares
            assert len([r for r in registry['runs'] if r['action'] == 'prepare']) == 1, registry
            assert done['rows'] == [['4']] and done['batch_recovery']['retries'] == 0, done
            checks.append({'case': 'contention_reuses_admission_intent', 'prepare_requests': len(prepares), 'done': done, **f.record()})
            print('resource contention waits with one persisted intent and zero graph retries', flush=True)
    report = {'status': 'passed', 'checks': checks}
    (ROOT / 'test-results/concurrent-relational-acceptance.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
    print(f'{len(checks)} concurrent relational scheduling cases passed', flush=True)


if __name__ == '__main__':
    main()
