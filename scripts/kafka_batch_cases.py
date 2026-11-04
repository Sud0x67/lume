"""Real single-slot batch Worker faults using kafka_acceptance's isolated broker."""
import http.server
import json
import pathlib
import select
import signal
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
BIN = str(ROOT / 'target/debug/lume')


def run(root, brokers, topic, produce, hash_partitions=False, parallel=False, automatic=False):
    tag="auto-" if automatic else "parallel-" if parallel else "hash-" if hash_partitions else ""
    input_topic=tag+"stage-input"
    topic(input_topic)
    produce(input_topic, 2, 1, 20)
    evidence = []

    def call(url, path, body=None, expected=200):
        request = urllib.request.Request(url + path, data=None if body is None else json.dumps(body).encode(), headers={'Content-Type': 'application/json'})
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                code, data = response.status, json.load(response)
        except urllib.error.HTTPError as error:
            code, data = error.code, json.load(error)
        assert code == expected, (path, code, data)
        return data

    for mode in ('rematerialize', 'decision', 'committed'):
        work = root / (tag+'batch-' + mode)
        work.mkdir()
        processes, servers, deployments, errors = [], [], {}, []
        injected = threading.Event()
        injection_lock = threading.Lock()
        output, markers = tag+'stage-output-' + mode, tag+'stage-markers-' + mode
        topic(output)
        topic(markers, partitions=1, compact=True)

        def start(*args, worker=False):
            process = subprocess.Popen([BIN, *args], cwd=ROOT, stdout=subprocess.PIPE, stderr=(work / f'process-{len(processes)}.log').open('w'), text=True)
            processes.append(process)
            assert select.select([process.stdout], [], [], 20)[0], args
            line = process.stdout.readline().strip()
            prefix = 'Lume Worker ' if worker else 'Lume Console '
            assert line.startswith(prefix), (args, line)
            return process, line[len(prefix):]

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
                    errors.append(repr(error))
                    self.connection.close()

            def forward_inner(self):
                server = self.server
                data = self.rfile.read(int(self.headers.get('Content-Length', '0'))) if self.command == 'POST' else None
                body = json.loads(data) if data else None
                if self.path in ('/rpc/v5/tasks/deploy','/rpc/v8/tasks/deploy','/rpc/v9/tasks/deploy','/rpc/v10/tasks/deploy'):
                    if self.path=='/rpc/v10/tasks/deploy':
                        outer=body['stage'];body={**body,'stage':{'role':'produce' if outer['kind']=='produce' else 'restore_final' if outer['kind']=='restore_final' else 'consume'}}
                        if outer['kind']=='compute':body['spec']=outer['spec']
                    role = body['spec']['stage']['kind'] if 'spec' in body else body['stage']['role']
                    deployments[body['base']['attempt_id']] = role
                    if mode == 'rematerialize' and role in ('consume','partition'):
                        with injection_lock:
                            if not injected.is_set():
                                info = call(server.upstream, '/rpc/v1/info')
                                assert info['active_tasks'] == 0 and info['reserved_bytes'] == 0, info
                                shuffle = pathlib.Path(body['base']['checkpoint_root']) / body['base']['job_id'] / 'shuffle'
                                if hash_partitions:
                                    saved=json.loads(json.loads((shuffle/('set-'+(body['spec']['producer'] if 'spec' in body else body['stage']['producer'])+'.json')).read_text())['payload']);assert len(saved['files'])==4
                                    (shuffle/saved['files'][0]['file']).unlink()
                                else:next(shuffle.glob('data-*.lshuf')).unlink()
                                # New records arrive after the initial latest
                                # boundary and must remain outside this batch.
                                produce(input_topic, 2, 21, 20)
                                injected.set()
                request = urllib.request.Request(server.upstream + self.path, data=data, headers={'Content-Type': 'application/json'})
                try:
                    with urllib.request.urlopen(request, timeout=15) as response:
                        code, raw = response.status, response.read()
                except urllib.error.HTTPError as error:
                    code, raw = error.code, error.read()
                except (urllib.error.URLError, OSError) as error:
                    code, raw = 502, json.dumps({'code': 'Io', 'message': str(error)}).encode()
                if code == 200 and mode != 'rematerialize' and self.path.endswith('/exchange'):
                    response = json.loads(raw)
                    events = response.get('receipt', response).get('events', [])
                    kind = 'decided' if mode == 'decision' else 'committed'
                    with injection_lock:
                        if not injected.is_set() and any(event['event']['type'] == kind for event in events):
                            server.worker.kill()
                            server.worker.wait(timeout=5)
                            injected.set()
                            try:
                                self.connection.shutdown(socket.SHUT_RDWR)
                            except OSError:
                                pass
                            self.connection.close()
                            return
                self.send_response(code)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        try:
            origins = []
            for _ in range(1 if mode == 'rematerialize' else 2):
                worker, url = start('worker', '--rpc-address', '127.0.0.1:0', '--slots', '1', worker=True)
                proxy = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Proxy)
                proxy.worker, proxy.upstream = worker, url
                servers.append(proxy)
                threading.Thread(target=proxy.serve_forever, daemon=True).start()
                origins.append(f'http://127.0.0.1:{proxy.server_address[1]}')
            args = ['start', '--batch-stages', '--batch-retries', '2' if mode == 'rematerialize' else '0', '--web-address', '127.0.0.1:0', '--data-dir', str(work / 'state')]
            if hash_partitions and not automatic:args.extend(["--batch-partitions","4","--batch-hash-key","id"])
            if parallel and not automatic:args.extend(["--batch-parallelism","2"])
            for url in origins:
                args.extend(['--worker', url])
            _, endpoint = start(*args)
            api = lambda path, body=None, expected=200: call(endpoint, '/api/v1' + path, body, expected)

            def submit(sql):
                session = api('/sql/sessions', {})['id']
                response = api('/sql/sessions/' + session + '/statements', {'sql': sql}, 202)
                assert not response.get('error') and len(response['job_ids']) == 1, response
                return response['job_ids'][0]

            def finished(job_id):
                until = time.monotonic() + 60
                while time.monotonic() < until:
                    job = api('/jobs/' + job_id)
                    assert job['state'] not in ('failed', 'cancelled'), job
                    if job['state'] == 'succeeded':
                        return job
                    time.sleep(.025)
                raise AssertionError(mode + ' did not complete')

            stop = "'scan.bounded.mode'='latest-offset'" if mode == 'rematerialize' else "'scan.bounded.mode'='specific-offsets','scan.bounded.specific-offsets'='partition:0,offset:10;partition:1,offset:10'"
            prefix = "SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='4194304';"
            if automatic:prefix+="SET 'parallelism.default'='4';"
            source = f"CREATE TABLE events(id BIGINT) WITH ('connector'='kafka','topic'='{input_topic}','properties.bootstrap.servers'='{brokers}','format'='json','scan.startup.mode'='earliest-offset',{stop});"
            sink = f"CREATE TABLE output(id BIGINT) WITH ('connector'='kafka','topic'='{output}','properties.bootstrap.servers'='{brokers}','format'='json','sink.delivery-guarantee'='exactly-once','sink.transactional-id-prefix'='lume-{tag}stage-{mode}','lume.kafka.commit-marker-topic'='{markers}');"
            job = finished(submit(prefix + source + sink + 'INSERT INTO output SELECT id FROM events ORDER BY id'))
            assert injected.is_set() and not errors, errors
            counts = {role: list(deployments.values()).count(role) for role in ('produce', 'consume', 'restore_final')}
            if parallel:counts={role:list(deployments.values()).count(role) for role in ('produce','partition','finalize','restore_final')}
            expected = {'produce': 2, 'consume': 2, 'restore_final': 0} if mode == 'rematerialize' else {'produce': 1, 'consume': 1, 'restore_final': 1}
            if parallel:expected={'produce':2,'partition':5,'finalize':1,'restore_final':0} if mode=='rematerialize' else {'produce':1,'partition':4,'finalize':1,'restore_final':1}
            assert counts == expected, counts
            assert job['metrics']['input_rows'] == '20', job
            final = job['checkpoints'][-1]['location']
            snapshot = json.loads(json.loads(pathlib.Path(final).read_text())['payload'])
            partitions = snapshot['state']['source']['kafka']['partitions']
            assert len(partitions) == 2 and all(p['next_offset'] == 10 and p['stop_offset'] == 10 for p in partitions), partitions
            assert not list((work / 'state').rglob('*.lshuf'))
            # Final replay may only finish the original commit.
            finished(api('/jobs/restore', {'location': final}, 202)['job_ids'][0])
            read = f"CREATE TABLE result(id BIGINT) WITH ('connector'='kafka','topic'='{output}','properties.bootstrap.servers'='{brokers}','format'='json','scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset','properties.isolation.level'='read_committed');SELECT id FROM result ORDER BY id"
            physical = finished(submit(prefix + read))
            assert physical['rows'] == [[str(i)] for i in range(1, 21)], physical
            assert not errors, errors
            if hash_partitions:assert job['hash_shuffle']['partition_count']==4 and job['hash_shuffle']['consumer_tasks']==(4 if parallel else 1),job
            evidence.append(f'{tag}blocking batch {mode}: actual single-slot Worker stages, original two-partition 0..10 boundaries, exactly 20 unique read_committed Sink records after Final replay; stage attempts {counts}')
            print('Kafka blocking batch ' + mode + ' passed', flush=True)
        finally:
            for process in reversed(processes):
                if process.poll() is None:
                    process.send_signal(signal.SIGINT)
                    process.wait(timeout=12)
            for server in servers:
                server.shutdown()
                server.server_close()
    return evidence
