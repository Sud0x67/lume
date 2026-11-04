#!/usr/bin/env python3
"""External DISTINCT: four actual layouts, physical output and process faults."""
import csv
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

ROOT = pathlib.Path(__file__).resolve().parents[1]
BIN = str(ROOT / 'target/debug/lume')
MEMORY = 4 * 1024 * 1024
UNIQUE = 8192
REPEATS = 3


def main():
    with tempfile.TemporaryDirectory(prefix='lume-distinct-') as directory:
        root = pathlib.Path(directory)
        processes, checks, servers = [], [], []

        def start(*args, worker=False):
            p = subprocess.Popen([BIN, *args], cwd=ROOT, stdout=subprocess.PIPE, stderr=(root / f'process-{len(processes)}.log').open('w'), text=True)
            processes.append(p)
            assert select.select([p.stdout], [], [], 20)[0], args
            line = p.stdout.readline().strip()
            prefix = 'Lume Worker ' if worker else 'Lume Console '
            assert line.startswith(prefix), (args, line)
            return p, line[len(prefix):]

        def stop(p, kill=False):
            if p.poll() is None:
                p.send_signal(signal.SIGKILL if kill else signal.SIGINT)
                p.wait(timeout=12)

        def api(url, path, body=None):
            request = urllib.request.Request(url + '/api/v1' + path, data=None if body is None else json.dumps(body).encode(), headers={'Content-Type': 'application/json'})
            with urllib.request.urlopen(request, timeout=15) as response:
                return json.load(response)

        def submit(url, sql):
            session = api(url, '/sql/sessions', {})['id']
            result = api(url, '/sql/sessions/' + session + '/statements', {'sql': sql})
            assert not result.get('error') and result.get('job_ids'), result
            return result['job_ids'][0]

        def wait(poll, description, seconds=70):
            until = time.monotonic() + seconds
            while time.monotonic() < until:
                result = poll()
                if result:
                    return result
                time.sleep(.02)
            raise AssertionError(description)

        def done(url, id):
            job = api(url, '/jobs/' + id)
            assert job['state'] != 'failed', job
            return job if job['state'] == 'succeeded' else None

        source = root / 'input.csv'
        padding = '流🦀' * 100
        records = [{'k': str(i % 64), 'tag': str(i), 'pad': padding} for i in range(UNIQUE)]
        ordered = sorted(records, key=lambda r: (-int(r['k']), int(r['tag'])))
        with source.open('w', newline='') as file:
            writer = csv.writer(file)
            writer.writerow(['k', 'tag', 'pad'])
            for repeat in range(REPEATS):
                for n in range(UNIQUE):
                    row = records[(n * 7919 + repeat) % UNIQUE]
                    writer.writerow([row['k'], row['tag'], row['pad']])
        assert source.stat().st_size > MEMORY * 4
        unique_bytes = sum(len(row['pad'].encode()) + 48 for row in records)
        assert unique_bytes > MEMORY

        def sql(output, ordered=False, limit=None):
            suffix = ' ORDER BY k DESC,tag' if ordered else ''
            if limit is not None:
                suffix += ' LIMIT ' + str(limit)
            return f"SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='{MEMORY}';CREATE TABLE events(k BIGINT,tag BIGINT,pad STRING) WITH ('connector'='filesystem','path'='{source}','format'='csv','csv.ignore-first-line'='true');CREATE TABLE output(k BIGINT,tag BIGINT,pad STRING) WITH ('connector'='filesystem','path'='{output}','format'='json');INSERT INTO output SELECT DISTINCT * FROM events" + suffix

        def verify(output, expected=records, ordered=False):
            files = list(output.glob('*.json'))
            assert len(files) == 1, files
            actual = [json.loads(line) for line in files[0].read_text().splitlines()]
            assert len(actual) == len(expected)
            if not ordered:
                actual = sorted(actual, key=lambda r: int(r['tag']))
                expected = sorted(expected, key=lambda r: int(r['tag']))
            assert actual == expected, (len(actual), actual[:1], expected[:1])

        try:
            for mode in ('local', 'worker', 'pipeline', 'batch'):
                workers = []
                args = ['--local'] if mode == 'local' else ['--pipeline'] if mode == 'pipeline' else ['--batch-stages'] if mode == 'batch' else []
                for _ in range(0 if mode == 'local' else 2 if mode == 'pipeline' else 1):
                    # Pipeline also reserves its bounded network channel on
                    # both participants; the other layouts need no channel.
                    p, url = start('worker', '--rpc-address', '127.0.0.1:0', '--slots', '1', '--memory-bytes', str((32 if mode == 'pipeline' else 16) * 1024 * 1024), worker=True)
                    workers.append(p)
                    args.extend(['--worker', url])
                data = root / ('state-' + mode)
                p, url = start('start', *args, '--web-address', '127.0.0.1:0', '--data-dir', str(data))
                output = root / ('output-' + mode)
                id = submit(url, sql(output))
                job = wait(lambda: done(url, id), 'DISTINCT did not complete: ' + mode)
                verify(output)
                progress = job['sort']
                assert job['distinct'] and progress['phase'] == 'completed' and int(progress['input_rows']) == UNIQUE * REPEATS and int(progress['output_rows']) == UNIQUE, job
                assert int(progress['spill_runs']) > 4 and int(progress['spill_bytes']) > MEMORY and int(progress['merge_passes']) > 0, progress
                assert 0 < int(progress['peak_buffer_bytes']) <= int(progress['buffer_budget_bytes']) == MEMORY // 4, progress
                assert progress['active_spill_bytes'] == '0' and not list(data.rglob('*.lsort'))
                assert job['preview_truncated'] and len(job['rows']) < 1000
                for limit in (0, 37):
                    limited = root / f'limited-{mode}-{limit}'
                    limited_id = submit(url, sql(limited, True, limit))
                    limited_job = wait(lambda: done(url, limited_id), 'ordered DISTINCT LIMIT did not complete')
                    # Empty file Sinks need not publish a physical part.
                    if limit:
                        verify(limited, ordered[:limit], True)
                    else:
                        assert not [line for f in limited.glob('*.json') for line in f.read_text().splitlines()]
                    assert limited_job['metrics']['output_rows'] == str(limit), limited_job
                special = root / ('special-' + mode)
                query = f"SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='{MEMORY}';CREATE TABLE output(f DOUBLE) WITH ('connector'='filesystem','format'='json','path'='{special}');INSERT INTO output SELECT DISTINCT CAST(v AS DOUBLE) AS f FROM (VALUES ('-Infinity'),('-0.0'),('0.0'),('Infinity'),('NaN'),('NaN'),(CAST(NULL AS STRING))) AS t(v) ORDER BY f NULLS LAST"
                special_id = submit(url, query)
                wait(lambda: done(url, special_id), 'special DOUBLE DISTINCT failed')
                values = [json.loads(line)['f'] for f in special.glob('*.json') for line in f.read_text().splitlines()]
                expected_special = ['-inf', '-0x0.0p+0', '0x0.0p+0', 'inf', 'nan', None]
                assert [None if v is None else float(v).hex() for v in values] == expected_special, values
                read = f"SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='{MEMORY}';CREATE TABLE t(f DOUBLE) WITH ('connector'='filesystem','format'='json','path'='{special}');SELECT DISTINCT f FROM t ORDER BY f NULLS LAST"
                read_id = submit(url, read)
                read_job = wait(lambda: done(url, read_id), 'special DOUBLE JSON roundtrip failed')
                assert [None if r[0] is None else float(r[0]).hex() for r in read_job['rows']] == expected_special, read_job
                hidden = source.with_suffix('.hidden')
                source.rename(hidden)
                try:
                    location = job['checkpoints'][-1]['location']
                    restored = api(url, '/jobs/restore', {'location': location})['job_ids'][0]
                    replay = wait(lambda: done(url, restored), 'terminal DISTINCT replay failed without Source')
                    assert len(replay['checkpoints']) == 1 and replay['sort'] is None, replay
                    verify(output)
                finally:
                    hidden.rename(source)
                if mode == 'batch':
                    subprocess.run(['npm', 'exec', '--', 'playwright', 'test', 'distinct.spec.ts', '--output', str(root / 'browser')], cwd=ROOT / 'web/lume-console', env={**os.environ, 'LUME_TEST_URL': url, 'LUME_DISTINCT_JOB': id}, check=True, timeout=60)
                stop(p)
                for worker in workers:
                    stop(worker)
                checks.append({'layout': mode, 'input_rows': UNIQUE * REPEATS, 'unique_rows': UNIQUE, 'source_bytes': source.stat().st_size, 'unique_value_bytes_lower_bound': unique_bytes, 'sort': progress, 'ordered_limits': [0, 37], 'terminal_replay_without_source': True, 'nonfinite_json_roundtrip': True})
                print(mode + ' DISTINCT passed', flush=True)

            # Kill a real Compute after it has written DISTINCT runs. The
            # sealed Source partition must serve the replacement, even after
            # its original source disappears.
            worker_source = root / 'worker-input.csv'
            raw = source.read_bytes(); header, content = raw.split(b'\n', 1)
            worker_source.write_bytes(header + b'\n' + content * 5)
            hidden_worker_source = worker_source.with_suffix('.hidden')
            fault_state = {'killed': False, 'roles': {}, 'errors': []}
            fault_lock = threading.Lock()

            class Proxy(http.server.BaseHTTPRequestHandler):
                def log_message(self, *_):
                    pass

                def do_GET(self):
                    self.forward()

                def do_POST(self):
                    self.forward()

                def forward(self):
                    try:
                        self.forward_inner()
                    except (BrokenPipeError, ConnectionResetError):
                        pass
                    except BaseException as error:
                        fault_state['errors'].append(repr(error))
                        self.connection.close()

                def forward_inner(self):
                    data = self.rfile.read(int(self.headers.get('Content-Length', '0'))) if self.command == 'POST' else None
                    if self.path == '/rpc/v5/tasks/deploy':
                        body = json.loads(data)
                        fault_state['roles'][body['base']['attempt_id']] = body['stage']['role']
                    request = urllib.request.Request(self.server.upstream + self.path, data=data, headers={'Content-Type': 'application/json'})
                    try:
                        with urllib.request.urlopen(request, timeout=15) as response:
                            code, body = response.status, response.read()
                    except urllib.error.HTTPError as error:
                        code, body = error.code, error.read()
                    except (urllib.error.URLError, OSError) as error:
                        code, body = 502, json.dumps({'code': 'Io', 'message': str(error)}).encode()
                    if code == 200 and self.path.endswith('/resources'):
                        progress = json.loads(body).get('sort')
                        with fault_lock:
                            if not fault_state['killed'] and progress and progress['phase'] == 'collecting' and int(progress['spill_runs']) > 0:
                                stop(self.server.worker, kill=True)
                                worker_source.rename(hidden_worker_source)
                                fault_state['killed'] = True
                                try:
                                    self.connection.shutdown(socket.SHUT_RDWR)
                                except OSError:
                                    pass
                                self.connection.close()
                                return
                    try:
                        self.send_response(code); self.send_header('Content-Length', str(len(body))); self.end_headers(); self.wfile.write(body)
                    except OSError:
                        pass

            workers, origins = [], []
            for _ in range(2):
                worker, url = start('worker', '--rpc-address', '127.0.0.1:0', '--slots', '1', '--memory-bytes', str(16 * 1024 * 1024), worker=True)
                workers.append(worker)
                proxy = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Proxy)
                proxy.worker, proxy.upstream = worker, url
                servers.append(proxy)
                threading.Thread(target=proxy.serve_forever, daemon=True).start()
                origins.append(f'http://127.0.0.1:{proxy.server_address[1]}')
            args = ['start', '--batch-stages', '--batch-retries', '2', '--web-address', '127.0.0.1:0', '--data-dir', str(root / 'worker-fault')]
            for url in origins:
                args.extend(['--worker', url])
            p, url = start(*args)
            output = root / 'worker-fault-output'
            id = submit(url, sql(output, True).replace(str(source), str(worker_source)))
            job = wait(lambda: done(url, id), 'DISTINCT Worker retry failed', 100)
            assert fault_state['killed'] and not fault_state['errors'], fault_state
            counts = {role: list(fault_state['roles'].values()).count(role) for role in ('produce', 'consume', 'restore_final')}
            assert counts == {'produce': 1, 'consume': 2, 'restore_final': 0}, counts
            assert job['metrics']['input_rows'] == str(UNIQUE * REPEATS * 5) and len(job['stage_failures']) == 1, job
            verify(output, ordered, True)
            assert not list((root / 'worker-fault').rglob('*.lsort')) and not list((root / 'worker-fault').rglob('*.lshuf'))
            stop(p)
            for worker in workers:
                stop(worker)
            checks.append({'fault': 'actual-compute-worker', 'input_rows': UNIQUE * REPEATS * 5, 'physical_unique_rows': UNIQUE, 'stage_deployments': counts, 'retry_without_original_source': True})
            print('actual DISTINCT Compute Worker SIGKILL passed', flush=True)

            for phase in ('spill', 'merge', 'decided', 'committed', 'corrupt', 'missing'):
                data, output = root / ('fault-' + phase), root / ('fault-output-' + phase)
                script = root / (phase + '.sql')
                script.write_text(sql(output, True))
                fault = subprocess.Popen([str(ROOT / 'target/debug/examples/sort_fault'), str(script), str(data), 'spill' if phase in ('corrupt', 'missing') else phase], cwd=ROOT, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=(root / f'fault-{phase}.log').open('w'), text=True)
                processes.append(fault)
                assert select.select([fault.stdout], [], [], 25)[0], phase
                assert fault.stdout.readline().startswith('READY '), phase
                if phase in ('corrupt', 'missing'):
                    path = next(data.rglob('*.lsort'))
                    if phase == 'missing':
                        path.unlink()
                    else:
                        raw = bytearray(path.read_bytes()); raw[-1] ^= 1; path.write_bytes(raw)
                    fault.stdin.write('\n'); fault.stdin.flush(); fault.wait(timeout=20)
                    assert fault.returncode != 0, phase
                else:
                    stop(fault, kill=True)
                final = list(data.rglob('checkpoint-*.json'))
                p, url = start('start', '--local', '--web-address', '127.0.0.1:0', '--data-dir', str(data))
                if phase in ('decided', 'committed'):
                    assert len(final) == 1, final
                    hidden = source.with_suffix('.hidden'); source.rename(hidden)
                    try:
                        id = api(url, '/jobs/restore', {'location': str(final[0])})['job_ids'][0]
                        wait(lambda: done(url, id), 'decided DISTINCT output did not reconcile')
                    finally:
                        hidden.rename(source)
                else:
                    assert not final and not list(output.glob('*.json'))
                    assert not list(data.rglob('*.lsort')), 'startup left owned old-attempt runs'
                    id = submit(url, sql(output, True))
                    wait(lambda: done(url, id), 'clean DISTINCT resubmission failed')
                verify(output, ordered, True)
                assert not list(data.rglob('*.lsort'))
                stop(p)
                checks.append({'fault': phase, 'physical_unique_rows': UNIQUE, 'final_reconciliation': phase in ('decided', 'committed')})
                print(phase + ' DISTINCT fault passed', flush=True)

            p, url = start('start', '--local', '--web-address', '127.0.0.1:0', '--data-dir', str(root / 'cancel'))
            query = f"SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='{MEMORY}';CREATE TABLE t(v BIGINT) WITH ('connector'='datagen','number-of-rows'='500000','rows-per-second'='10000');SELECT DISTINCT v FROM t"
            id = submit(url, query)
            wait(lambda: (j if (j := api(url, '/jobs/' + id))['sort'] and int(j['sort']['spill_runs']) else None), 'DISTINCT did not Spill before cancellation')
            before = time.monotonic()
            api(url, '/jobs/' + id + '/actions', {'action': 'cancel'})
            job = wait(lambda: (j if (j := api(url, '/jobs/' + id))['state'] == 'cancelled' else None), 'DISTINCT cancellation failed', 3)
            assert time.monotonic() - before < 2 and not job['checkpoints']
            assert not list((root / 'cancel').rglob('*.lsort'))
            stop(p)
            checks.append({'fault': 'cancel', 'no_final': True, 'owned_runs_removed': True})
            report = {'status': 'passed', 'scope': 'external SELECT DISTINCT on one Compute in four layouts; typed projected rows, final merge deduplication and post-dedup LIMIT; not parallel distinct, distributed global merging or external COUNT(DISTINCT)', 'memory_setting': MEMORY, 'unique_rows': UNIQUE, 'checks': checks}
            (ROOT / 'test-results/distinct-acceptance.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
            print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
        finally:
            for p in reversed(processes):
                stop(p)
            for server in servers:
                server.shutdown(); server.server_close()


if __name__ == '__main__':
    main()
