#!/usr/bin/env python3
"""Real isolated Kafka + Lume processes: bounds, isolation, offsets and recovery."""
import json
import hashlib
import base64
import os
import pathlib
import select
import signal
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid

ROOT = pathlib.Path(__file__).resolve().parents[1]
PIPELINE = os.environ.get('LUME_KAFKA_PIPELINE') == '1'
AUTOMATIC = os.environ.get('LUME_KAFKA_RESTART') == '1'
BATCH = os.environ.get('LUME_KAFKA_BATCH') == '1'
HASH = os.environ.get('LUME_KAFKA_HASH') == '1'
PARALLEL = os.environ.get('LUME_KAFKA_PARALLEL') == '1'
SQL_AUTO = os.environ.get('LUME_KAFKA_AUTO') == '1'
COMPUTED = os.environ.get('LUME_KAFKA_COMPUTED') == '1'
COORDINATOR = os.environ.get('LUME_KAFKA_COORDINATOR') == '1'
SQL_SESSIONS = os.environ.get('LUME_KAFKA_SQL_SESSIONS') == '1'
DISPOSAL = os.environ.get('LUME_KAFKA_DISPOSAL') == '1'
CUMULATE = os.environ.get('LUME_KAFKA_CUMULATE') == '1'
INTERVAL = os.environ.get('LUME_KAFKA_INTERVAL') == '1'
STREAM_UNION = os.environ.get('LUME_KAFKA_STREAM_UNION') == '1'
REL_TIME = os.environ.get('LUME_KAFKA_REL_TIME') == '1'
BATCH_REL_TIME = os.environ.get('LUME_KAFKA_BATCH_REL_TIME') == '1'
STREAM_JOIN = os.environ.get('LUME_KAFKA_STREAM_JOIN') == '1'
USING_JOIN = os.environ.get('LUME_KAFKA_USING_JOIN') == '1'
JOIN = os.environ.get('LUME_KAFKA_JOIN') == '1'
SHARED_CTE = os.environ.get('LUME_KAFKA_SHARED_CTE') == '1'
PARALLEL_DISTINCT = os.environ.get('LUME_KAFKA_PARALLEL_DISTINCT') == '1'
CTE = os.environ.get('LUME_KAFKA_CTE') == '1'
UNION = os.environ.get('LUME_KAFKA_UNION') == '1'
JOIN_BROADCAST = os.environ.get('LUME_KAFKA_JOIN_BROADCAST') == '1'
JOIN_PARALLEL = int(os.environ.get('LUME_KAFKA_JOIN_PARALLEL', '1'))
assert 1 <= JOIN_PARALLEL <= 32
JOIN_STAGES = os.environ.get('LUME_KAFKA_JOIN_STAGES') == '1' or JOIN_PARALLEL > 1 or JOIN_BROADCAST
IMAGE = 'apache/kafka:3.9.1@sha256:4ceccc577f03f51f6af8dbfda55194d0d892f4fa7913ffbded567ce3895622ed'


def main():
    binary_sha256 = hashlib.sha256((ROOT / 'target/debug/lume').read_bytes()).hexdigest()
    name = 'lume-kafka-acceptance-' + uuid.uuid4().hex[:10]
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
    brokers = f'127.0.0.1:{port}'
    environment = {
        'CLUSTER_ID': base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip('='),
        'KAFKA_NODE_ID': '1', 'KAFKA_PROCESS_ROLES': 'broker,controller',
        'KAFKA_LISTENERS': 'INTERNAL://:9092,EXTERNAL://:9094,CONTROLLER://:9093',
        'KAFKA_ADVERTISED_LISTENERS': f'INTERNAL://localhost:9092,EXTERNAL://{brokers}',
        'KAFKA_LISTENER_SECURITY_PROTOCOL_MAP': 'INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT',
        'KAFKA_INTER_BROKER_LISTENER_NAME': 'INTERNAL',
        'KAFKA_CONTROLLER_LISTENER_NAMES': 'CONTROLLER',
        'KAFKA_CONTROLLER_QUORUM_VOTERS': '1@localhost:9093',
        'KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR': '1',
        'KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR': '1',
        'KAFKA_TRANSACTION_STATE_LOG_MIN_ISR': '1',
        'KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS': '0',
        'KAFKA_AUTO_CREATE_TOPICS_ENABLE': 'false',
        'KAFKA_HEAP_OPTS': '-Xms256m -Xmx512m',
    }
    command = ['docker', 'run', '--rm', '-d', '--name', name, '--memory', '1g', '--cpus', '2', '-p', f'127.0.0.1:{port}:9094']
    for key, value in environment.items():
        command.extend(['-e', f'{key}={value}'])
    command.append(IMAGE)
    process = None
    workers = []
    endpoint = None
    evidence = []
    broker_started = False
    with tempfile.TemporaryDirectory(prefix='lume-kafka-') as directory:
        root = pathlib.Path(directory)

        def broker_tool(*args, check=True):
            return subprocess.run(['docker', 'exec', name, '/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server', 'localhost:9092', *args], capture_output=True, text=True, check=check, timeout=25)

        def topic(name, partitions=2, compact=False):
            args = ['--create', '--topic', name, '--partitions', str(partitions), '--replication-factor', '1']
            if compact:
                args.extend(['--config', 'cleanup.policy=compact'])
            broker_tool(*args)

        def produce(topic_name, partitions, start, rows, mode='normal', partition=None):
            command = [str(ROOT / 'target/debug/examples/kafka_fixture'), brokers, topic_name, str(partitions), str(start), str(rows), mode]
            if partition is not None:
                command.append(str(partition))
            subprocess.run(command, check=True, capture_output=True, text=True, timeout=40)

        def start(automatic=False):
            nonlocal process, endpoint
            args=['--local']
            if PIPELINE:
                args=['--pipeline']
                for _ in range(3 if automatic else 2):
                    worker=subprocess.Popen([str(ROOT/'target/debug/lume'),'worker','--rpc-address','127.0.0.1:0'],cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
                    workers.append(worker)
                    assert select.select([worker.stdout],[],[],20)[0],'Worker startup timed out'
                    line=worker.stdout.readline().strip();assert line.startswith('Lume Worker http://'),line
                    args.extend(['--worker',line.split('Lume Worker ')[1]])
            if automatic:
                args.extend(['--restart-attempts','2','--restart-delay-ms','200'])
            process = subprocess.Popen([str(ROOT / 'target/debug/lume'), 'start', *args, '--web-address', '127.0.0.1:0', '--data-dir', str(root / 'state')], cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            assert select.select([process.stdout], [], [], 20)[0], 'engine startup timed out'
            line = process.stdout.readline().strip()
            assert line.startswith('Lume Console http://'), line
            endpoint = line.split('Lume Console ')[1]

        def stop(kill=False):
            nonlocal process
            if process is not None and process.poll() is None:
                process.send_signal(signal.SIGKILL if kill else signal.SIGINT)
                process.wait(timeout=10)
            process = None
            for worker in workers:
                if worker.poll() is None:
                    worker.send_signal(signal.SIGKILL if kill else signal.SIGINT)
                    worker.wait(timeout=10)
            workers.clear()

        def api(path, body=None, expected=200):
            request = urllib.request.Request(endpoint + '/api/v1' + path, data=None if body is None else json.dumps(body).encode(), headers={'Content-Type': 'application/json'})
            try:
                with urllib.request.urlopen(request, timeout=15) as response:
                    code, data = response.status, json.load(response)
            except urllib.error.HTTPError as error:
                code, data = error.code, json.load(error)
            assert code == expected, (path, code, data)
            return data

        def submit(sql):
            session = api('/sql/sessions', {})['id']
            response = api('/sql/sessions/' + session + '/statements', {'sql': sql}, 202)
            assert len(response['job_ids']) == 1, response
            return response['job_ids'][0]

        def wait_for(predicate, description, timeout=25):
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                result = predicate()
                if result:
                    return result
                time.sleep(.025)
            raise AssertionError(description)

        def job_when(job_id, predicate, allow_failure=False):
            def poll():
                job = api('/jobs/' + job_id)
                assert allow_failure or job['state'] != 'failed', job
                return job if predicate(job) else None
            return wait_for(poll, 'job did not reach expected condition: ' + job_id)

        def ddl(topic_name, extra='', watermark=False):
            wm = ", WATERMARK FOR ts AS ts - INTERVAL '0' SECOND" if watermark else ''
            return f"CREATE TABLE events(id BIGINT,amount DECIMAL(18,2),ts TIMESTAMP(3){wm}) WITH ('connector'='kafka','topic'='{topic_name}','properties.bootstrap.servers'='{brokers}','format'='json','scan.startup.mode'='earliest-offset'{extra});"

        try:
            subprocess.run(command, check=True, capture_output=True, text=True, timeout=180)
            broker_started = True
            wait_for(lambda: broker_tool('--list', check=False).returncode == 0, 'Kafka broker did not start', timeout=120)
            print('Kafka ready on ' + brokers, flush=True)
            image = subprocess.check_output(['docker', 'image', 'inspect', IMAGE, '--format', '{{json .RepoDigests}}'], text=True).strip()
            topic('orders')
            topic('transactions')
            topic('watermarks')
            topic('empty')
            produce('orders', 2, 1, 24)
            start()
            bounded = ddl('orders', ",'scan.bounded.mode'='latest-offset'")
            job = job_when(submit("SET 'execution.runtime-mode'='batch';" + bounded + 'SELECT COUNT(*),SUM(amount) FROM events'), lambda job: job['state'] == 'succeeded')
            assert job['rows'] == [['24', '2.40']], job
            specific = ddl('orders', ",'scan.bounded.mode'='specific-offsets','scan.bounded.specific-offsets'='partition:0,offset:8;partition:1,offset:8'").replace("'earliest-offset'", "'specific-offsets','scan.startup.specific-offsets'='partition:0,offset:2;partition:1,offset:2'")
            job = job_when(submit("SET 'execution.runtime-mode'='batch';" + specific + 'SELECT COUNT(*),SUM(id) FROM events'), lambda job: job['state'] == 'succeeded')
            assert job['rows'] == [['12', '126']], job
            job = job_when(submit("SET 'execution.runtime-mode'='batch';" + ddl('empty', ",'scan.bounded.mode'='latest-offset'") + 'SELECT COUNT(*) FROM events'), lambda job: job['state'] == 'succeeded')
            assert job['rows'] == [['0']], job
            evidence.append('real two-partition Kafka sources honor latest/specific exclusive batch boundaries and empty EOF')

            output = root / 'output'
            stream = ddl('orders', ",'scan.topic-partition-discovery.interval'='200 ms'").replace("'earliest-offset'", "'latest-offset'")
            job_id = submit("SET 'execution.checkpointing.interval'='100 ms';" + stream + f"CREATE TABLE output(id BIGINT,amount DECIMAL(18,2),ts TIMESTAMP(3)) WITH ('connector'='filesystem','path'='{output}','format'='json'); INSERT INTO output SELECT * FROM events")
            # A latest source starts with no new records. Idle still permits checkpoints.
            job_when(job_id, lambda job: job['state'] == 'running' and len(job['checkpoints']) > 0)
            assert api('/jobs/' + job_id)['metrics']['input_rows'] == '0'
            produce('orders', 2, 25, 16)
            job_when(job_id, lambda job: job['metrics']['input_rows'] == '16' and any(c['source_offset'] == '16' for c in job['checkpoints']))
            stop(kill=True)
            lineage = root / 'state/checkpoints' / job_id
            latest = max(lineage.glob('checkpoint-*.json'))
            saved = json.loads(json.loads(latest.read_text())['payload'])
            assert saved['version'] == 4 and saved['state']['source']['offset'] == 16, saved
            assert [p['next_offset'] for p in saved['state']['source']['kafka']['partitions']] == [20, 20], saved
            broker_tool('--alter', '--topic', 'orders', '--partitions', '3')
            produce('orders', 3, 41, 18)
            start()
            restored = api('/jobs/restore', {'location': str(latest)}, 202)['job_ids'][0]
            job_when(restored, lambda job: job['metrics']['input_rows'] == '34')
            api('/jobs/' + restored + '/actions', {'action': 'stop'}, 202)
            job = job_when(restored, lambda job: job['state'] == 'stopped')
            rows = [json.loads(line) for path in output.glob('*.json') for line in path.read_text().splitlines()]
            assert sorted(int(row['id']) for row in rows) == list(range(25, 59)), rows
            final = json.loads(json.loads(pathlib.Path(job['checkpoints'][-1]['location']).read_text())['payload'])
            assert len(final['state']['source']['kafka']['partitions']) == 3
            assert [(p['partition'], p['next_offset']) for p in job['checkpoints'][-1]['source_partitions']] == [(0, '26'), (1, '26'), (2, '6')]
            evidence.append('SIGKILL + new engine resumes latest-start offsets without reselecting latest; discovers a new partition; 34 unique physically published rows')
            evidence.append('idle Kafka sources checkpoint and stop without emitting EOF or draining windows')

            produce('transactions', 2, 11, 2)
            produce('transactions', 2, 7, 4, 'abort')
            produce('transactions', 2, 1, 6, 'commit')
            for isolation, count in [('read_committed', '8'), ('read_uncommitted', '12')]:
                job = job_when(submit("SET 'execution.runtime-mode'='batch';" + ddl('transactions', f",'scan.bounded.mode'='latest-offset','properties.isolation.level'='{isolation}'") + 'SELECT COUNT(*) FROM events'), lambda job: job['state'] == 'succeeded')
                assert job['rows'] == [[count]], job
            evidence.append('read_committed excludes aborted transactions; batch completes across transaction control-record gaps')

            windows = submit("SET 'lume.state.backend'='disk'; SET 'lume.memory.limit'='4194304';" + ddl('watermarks', watermark=True) + "SELECT window_start,window_end,COUNT(*) FROM TABLE(TUMBLE(TABLE events,DESCRIPTOR(ts),INTERVAL '10' SECOND)) GROUP BY window_start,window_end")
            job_when(windows, lambda job: job['state'] == 'running')
            produce('watermarks', 2, 20, 1, partition=0)
            job = job_when(windows, lambda job: job['metrics']['input_rows'] == '1')
            assert job['metrics']['watermark'] is None and not job['rows'], job
            produce('watermarks', 2, 1, 1, partition=1)
            job = job_when(windows, lambda job: job['metrics']['input_rows'] == '2')
            assert job['metrics']['late_rows'] == '0' and not job['rows'], job
            api('/jobs/' + windows + '/actions', {'action': 'stop'}, 202)
            saved_windows = job_when(windows, lambda job: job['state'] == 'stopped')
            assert not saved_windows['rows'], 'stop must not drain event-time windows'
            windows = api('/jobs/restore', {'location': saved_windows['checkpoints'][-1]['location']}, 202)['job_ids'][0]
            job_when(windows, lambda job: job['state'] == 'running')
            produce('watermarks', 2, 20, 1, partition=1)
            job = job_when(windows, lambda job: job['metrics']['input_rows'] == '3')
            assert len(job['rows']) == 1 and job['rows'][0][2] == '1', job
            before = time.monotonic()
            api('/jobs/' + windows + '/actions', {'action': 'cancel'}, 202)
            job_when(windows, lambda job: job['state'] == 'cancelled')
            assert time.monotonic() - before < 2
            evidence.append('Watermark waits for the slow partition, survives stop/restore with pending windows, and preserves its early event; idle cancellation responds in under two seconds')

            topic('lume-commit-markers', partitions=1, compact=True)
            for phase in ('decision', 'prepared', 'commit'):
                output_topic = 'sink-' + phase
                topic(output_topic)
                fault = subprocess.Popen([str(ROOT / 'target/debug/examples/kafka_sink_fault'), brokers, output_topic, 'lume-commit-markers', str(root / 'sink-faults'), phase], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                try:
                    assert select.select([fault.stdout], [], [], 45)[0], 'fault point timed out: ' + phase
                    line = fault.stdout.readline().strip()
                    assert line.startswith('FAULT ' + phase + ' '), (phase, line, fault.poll())
                    location = pathlib.Path(line.split(' ', 2)[2])
                    snapshot = json.loads(json.loads(location.read_text())['payload'])
                    print('Kafka sink fault reached: ' + phase, flush=True)
                    source_offset = snapshot['state']['source']['offset']
                    assert 0 < source_offset < 40, snapshot
                    assert snapshot['prepared_sink']['kind'] == 'kafka'
                    assert snapshot['state_backend']['backend'] == 'disk' and snapshot['disk_state']['entries'] > 0
                    if phase == 'prepared':
                        # Data is already present in an open Kafka transaction,
                        # yet a read_committed consumer must see none of it.
                        invisible = subprocess.run(['docker', 'exec', name, '/opt/kafka/bin/kafka-console-consumer.sh', '--bootstrap-server', 'localhost:9092', '--topic', output_topic, '--from-beginning', '--isolation-level', 'read_committed', '--timeout-ms', '1000', '--max-messages', '1'], capture_output=True, text=True, timeout=15)
                        assert not invisible.stdout.strip(), invisible.stdout
                    fault.send_signal(signal.SIGKILL)
                    fault.wait(timeout=10)
                    journal = pathlib.Path(snapshot['prepared_sink']['handle']['journal'])
                    if phase == 'decision':
                        original = journal.read_bytes()
                        journal.write_bytes(b'damaged journal\n')
                        broken = api('/jobs/restore', {'location': str(location)}, 202)['job_ids'][0]
                        failed = job_when(broken, lambda job: job['state'] == 'failed', allow_failure=True)
                        assert 'checksum' in failed['error']['message'], failed
                        journal.write_bytes(original)
                        evidence.append('an uncommitted journal with a changed checksum fails recovery before publishing Kafka data')
                    if phase == 'commit':
                        journal.unlink()
                    recovery = api('/jobs/restore', {'location': str(location)}, 202)['job_ids'][0]
                    result = job_when(recovery, lambda job: job['state'] == 'succeeded')
                    assert result['metrics']['input_rows'] == '40', result
                    retained = [json.loads(json.loads(path.read_text())['payload']) for path in location.parent.glob('checkpoint-*.json')]
                    assert len([item for item in retained if item['kind'] == 'checkpoint']) == 3, retained
                    journals = {pathlib.Path(item['prepared_sink']['handle']['journal']) for item in retained if item['prepared_sink'] is not None and item['prepared_sink']['kind'] == 'kafka'}
                    assert set(location.parent.glob('kafka-journal-*.jsonl')) == journals
                    assert int(result['checkpoint_cleanup']['unlinked_files']) > 0, result
                    read = "SET 'execution.runtime-mode'='batch';" + ddl(output_topic, ",'scan.bounded.mode'='latest-offset','properties.isolation.level'='read_committed'") + 'SELECT COUNT(*),COUNT(DISTINCT id),SUM(amount) FROM events'
                    physical = job_when(submit(read), lambda job: job['state'] == 'succeeded')
                    assert physical['rows'] == [['40', '40', '820.00']], (phase, physical)
                    # A terminal commit with a lost ACK must also be idempotent.
                    final = result['checkpoints'][-1]['location']
                    replay = api('/jobs/restore', {'location': final}, 202)['job_ids'][0]
                    job_when(replay, lambda job: job['state'] == 'succeeded')
                    physical = job_when(submit(read), lambda job: job['state'] == 'succeeded')
                    assert physical['rows'] == [['40', '40', '820.00']], (phase, physical)
                    evidence.append('disk window state + Kafka exactly-once output survive real SIGKILL at ' + phase + ': 40 unique committed rows; obsolete journals reclaimed; terminal replay adds no rows')
                    print('Kafka sink recovery verified: ' + phase, flush=True)
                except BaseException:
                    if fault.poll() is not None:
                        print(fault.stderr.read(), flush=True)
                    raise
                finally:
                    if fault.poll() is None:
                        fault.kill()
                        fault.wait(timeout=10)

            topic('sink-default')
            at_least_once = "SET 'execution.runtime-mode'='batch';" + f"CREATE TABLE output(id BIGINT) WITH ('connector'='kafka','topic'='sink-default','properties.bootstrap.servers'='{brokers}','format'='json'); INSERT INTO output SELECT v FROM (VALUES (1),(2),(3)) AS t(v)"
            job_when(submit(at_least_once), lambda job: job['state'] == 'succeeded')
            read = "SET 'execution.runtime-mode'='batch';" + ddl('sink-default', ",'scan.bounded.mode'='latest-offset'") + 'SELECT COUNT(*),SUM(id) FROM events'
            assert job_when(submit(read), lambda job: job['state'] == 'succeeded')['rows'] == [['3', '6']]
            evidence.append('default at-least-once Kafka sink flushes real broker acknowledgements and writes JSON numeric values')

            topic('sink-batch')
            topic('lume-batch-markers', partitions=1, compact=True)
            exact_batch = at_least_once.replace("'sink-default'", "'sink-batch'").replace("'format'='json'", "'format'='json','sink.delivery-guarantee'='exactly-once','sink.transactional-id-prefix'='lume-batch','lume.kafka.commit-marker-topic'='lume-batch-markers'")
            batch = job_when(submit(exact_batch), lambda job: job['state'] == 'succeeded')
            final = batch['checkpoints'][-1]['location']
            decision = json.loads(json.loads(pathlib.Path(final).read_text())['payload'])
            assert decision['terminal'] and decision['prepared_sink']['kind'] == 'kafka'
            pathlib.Path(decision['prepared_sink']['handle']['journal']).unlink()
            replay = api('/jobs/restore', {'location': final}, 202)['job_ids'][0]
            job_when(replay, lambda job: job['state'] == 'succeeded')
            read_batch = read.replace("'sink-default'", "'sink-batch'").replace("'format'='json'", "'format'='json','properties.isolation.level'='read_committed'")
            assert job_when(submit(read_batch), lambda job: job['state'] == 'succeeded')['rows'] == [['3', '6']]
            evidence.append('batch final Kafka transaction replays idempotently even after the already-committed local journal is removed')

            topic('lume-unsafe-markers', partitions=1)
            unsafe = exact_batch.replace("'lume-batch-markers'", "'lume-unsafe-markers'")
            failed = job_when(submit(unsafe), lambda job: job['state'] == 'failed', allow_failure=True)
            assert 'cleanup.policy=compact' in failed['error']['message'], failed
            evidence.append('exactly-once output refuses a marker topic with delete retention')

            broker_tool('--delete', '--topic', 'lume-batch-markers')
            wait_for(lambda: 'lume-batch-markers' not in broker_tool('--list').stdout.splitlines(), 'marker topic was not deleted')
            topic('lume-batch-markers', partitions=1, compact=True)
            missing = api('/jobs/restore', {'location': final}, 202)['job_ids'][0]
            failed = job_when(missing, lambda job: job['state'] == 'failed', allow_failure=True)
            assert 'genesis' in failed['error']['message'], failed
            assert job_when(submit(read_batch), lambda job: job['state'] == 'succeeded')['rows'] == [['3', '6']]
            evidence.append('deleting and recreating the marker topic fails closed instead of replaying already-visible output')

            for mode in ('stream', 'batch'):
                output_topic = 'revenue-' + mode
                topic(output_topic)
                script = (ROOT / f'examples/kafka-orders-{mode}.sql').read_text().replace('localhost:9092', brokers).replace("'revenue'", "'" + output_topic + "'").replace("'lume-commits'", "'lume-commit-markers'")
                if mode == 'stream':
                    # Same finite boundary as batch: this proves the documented
                    # streaming plan produces the same final relation on EOF.
                    script = script.replace("'scan.startup.mode' = 'earliest-offset',", "'scan.startup.mode' = 'earliest-offset',\n    'scan.bounded.mode' = 'latest-offset',", 1)
                result = job_when(submit(script), lambda job: job['state'] == 'succeeded')
                expected = [['2025-01-01 00:00:00.000', '2025-01-01 00:01:00.000', '5.80']]
                assert result['rows'] == expected and result['metrics']['input_rows'] == '58', result
                read_revenue = f"SET 'execution.runtime-mode'='batch'; CREATE TABLE result(window_start TIMESTAMP(3),window_end TIMESTAMP(3),total DECIMAL(38,2)) WITH ('connector'='kafka','topic'='{output_topic}','properties.bootstrap.servers'='{brokers}','format'='json','scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset','properties.isolation.level'='read_committed'); SELECT total FROM result"
                assert job_when(submit(read_revenue), lambda job: job['state'] == 'succeeded')['rows'] == [['5.80']]
            evidence.append('documented Kafka SQL examples execute streaming and batch windows over the same 58 events and publish the same exact 5.80 result through transactional Kafka sinks')

            subprocess.run(['npm', 'exec', '--', 'playwright', 'test', 'tests/kafka.spec.ts', '--output', str(root/'browser-artifacts')], cwd=ROOT / 'web/lume-console', env={**os.environ, 'LUME_TEST_URL': endpoint, 'LUME_KAFKA_JOB': restored}, check=True, timeout=60)
            evidence.append('Console displays the three real partition offsets from the restored Kafka savepoint')

            if AUTOMATIC:
                assert PIPELINE, 'LUME_KAFKA_RESTART requires LUME_KAFKA_PIPELINE=1'
                stop();start(automatic=True)
                topic('auto-input');topic('auto-output');topic('auto-markers',partitions=1,compact=True)
                sql="SET 'execution.checkpointing.interval'='100 ms'; SET 'lume.state.backend'='disk';"+ddl('auto-input').replace("'earliest-offset'","'latest-offset'")+f"CREATE TABLE output(id BIGINT) WITH ('connector'='kafka','topic'='auto-output','properties.bootstrap.servers'='{brokers}','format'='json','sink.delivery-guarantee'='exactly-once','sink.transactional-id-prefix'='lume-auto','lume.kafka.commit-marker-topic'='auto-markers'); INSERT INTO output SELECT id FROM events"
                automatic=submit(sql)
                job_when(automatic,lambda j:bool(j['checkpoints']))
                produce('auto-input',2,1,20)
                original=job_when(automatic,lambda j:any(p['source_offset']=='20' for p in j['checkpoints']))
                compute=next(p for p in original['placements'] if p['role']=='compute')
                victim=next(w for w in workers if w.pid==compute['process_id'])
                victim.kill();victim.wait(timeout=5)
                produce('auto-input',2,21,20)
                resumed=job_when(automatic,lambda j:j['restart_count']==1 and j['restarts'][0]['ready_at'] is not None)
                assert resumed['id']==automatic and compute['worker_id'] not in {p['worker_id'] for p in resumed['placements']},resumed
                job_when(automatic,lambda j:any(p['source_offset']=='40' for p in j['checkpoints']))
                api('/jobs/'+automatic+'/actions',{'action':'stop'},202)
                job_when(automatic,lambda j:j['state']=='stopped')
                read=f"SET 'execution.runtime-mode'='batch'; CREATE TABLE result(id BIGINT) WITH ('connector'='kafka','topic'='auto-output','properties.bootstrap.servers'='{brokers}','format'='json','scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset','properties.isolation.level'='read_committed'); SELECT id FROM result ORDER BY id"
                actual=job_when(submit(read),lambda j:j['state']=='succeeded')['rows']
                assert actual==[[str(n)] for n in range(1,41)],actual
                evidence.append('actual Compute Worker SIGKILL automatically restores the same latest-start Kafka job on surviving Workers; rows produced during downtime are retained, and transactional output contains exactly 40 unique read_committed records without manual Restore')

            report = {'status': 'passed', 'scope': 'two-Worker aligned Source/Compute recovery with real Kafka; fault generators are local kernels and recovery executes on the two-stage graph; not multi-input or automatic recovery' if PIPELINE else 'local Kafka source, filesystem output and Kafka sink transactions; not distributed verification', 'broker_image': json.loads(image), 'checks': evidence}
            if AUTOMATIC:
                report['scope']='real Kafka with aligned recovery and live-Coordinator automatic restart after actual Compute Worker SIGKILL; not Coordinator restart, HA or multi-input recovery; other three commit fault generators remain local'
            if BATCH:
                from kafka_batch_cases import run
                stop()
                evidence.extend(run(root, brokers, topic, produce))
                report['scope'] += '; plus real blocking batch Worker stages, fixed Kafka bounds on rematerialization and actual Compute SIGKILL at durable Final decision/commit; not general Hash Shuffle or persistent batch Coordinator'
            if SQL_AUTO:
                from kafka_batch_cases import run
                stop();evidence.extend(run(root,brokers,topic,produce,hash_partitions=True,parallel=True,automatic=True))
                report['scope'] += '; plus SQL parallelism inferred hash DAG using Worker v10, graph v4 and Checkpoint v5, original Kafka boundaries and idempotent Final/commit recovery'
            if PARALLEL:
                from kafka_batch_cases import run
                stop();evidence.extend(run(root,brokers,topic,produce,hash_partitions=True,parallel=True))
                report['scope'] += '; plus v9 four-partition computation and one global Kafka Sink, original bounded offsets after Source rematerialization and zero-budget Final/commit Worker SIGKILL'
            if HASH:
                from kafka_batch_cases import run
                stop();evidence.extend(run(root,brokers,topic,produce,hash_partitions=True))
                report['scope'] += '; plus v8 four-way hash partition sets with one Compute consumer, original Kafka bounds on rematerialization and Final decision/commit Worker SIGKILL; not parallel reducers'
            if COMPUTED:
                from kafka_computed_cases import run
                stop();start()
                evidence.extend(run(root,brokers,topic,produce,submit,job_when,api))
                report['scope'] += '; plus derived-column per-partition event time, v4 state recovery and physical-column transactional Sink output'
            if COORDINATOR or SQL_SESSIONS:
                from kafka_coordinator_cases import run
                stop()
                evidence.extend(run(root,brokers,topic,produce,close_sessions=SQL_SESSIONS))
                report['scope'] += '; plus actual durable Coordinator SIGKILL with whole/v3 latest-start Kafka and transactional output; no HA; SQL/control registry replay is verified separately'
            if SQL_SESSIONS:report['scope'] += '; SQL session close retains frozen jobs and exact SQL receipts across Coordinator loss, with no Catalog resurrection'
            if CUMULATE:
                from kafka_cumulate_cases import run
                stop();evidence.extend(run(root,brokers,topic,produce))
                report['scope'] += '; plus v19 CUMULATE, exact integer AVG, partition Watermarks, partial lateness and durable Coordinator loss with disk state and transactional publication'
            if INTERVAL:
                from kafka_cumulate_cases import run
                stop();evidence.extend(run(root,brokers,topic,produce,fractional=True))
                report['scope'] += '; plus fractional/compound day-time intervals, millisecond window offsets/Watermarks, whole/v3 Stop/restore and durable Coordinator loss with exactly 160 read_committed windows per case'
            if STREAM_JOIN:
                from kafka_stream_join_cases import run
                stop();evidence.extend(run(root,brokers,topic,produce))
                report['scope'] += '; plus Worker24 incremental regular Join, two Sources/four partitions, CPF12 state, durable decision recovery and exact read_committed multiplicities'
            if BATCH_REL_TIME:
                from kafka_batch_relational_time_cases import run
                stop();evidence.extend(run(root,brokers,topic,produce))
                report['scope'] += '; plus Worker23 batch relational CUMULATE, fixed four-partition offsets, profile7 artifacts, CPF11 final reconciliation and exactly15 read_committed windows'
            if REL_TIME:
                from kafka_relational_time_cases import run
                stop();evidence.extend(run(root,brokers,topic,produce))
                report['scope'] += '; plus Worker22 relational windows, minimum multi-Source watermarks, CPF10 disk state and partial lateness, unreported decision recovery and transactional exactly-once output'
            if STREAM_UNION:
                from kafka_stream_union_cases import run
                stop();evidence.extend(run(root,brokers,topic,produce))
                report['scope'] += '; plus Worker20 colocated streaming UNION ALL: two latest-start source vectors, Stop/restore, Coordinator loss before decided acknowledgement, fixed bounded duplicate reads and read_committed exact publication'
            if DISPOSAL:
                from kafka_disposal_cases import run
                stop();evidence.extend(run(root,brokers,topic,produce))
                report['scope'] += '; plus v18 live manual savepoint disposal, old Kafka journal reference reclamation, lost reply, latest restoration and read_committed exact output; not disposal of the latest recovery decision'
            if USING_JOIN:
                from kafka_join_cases import run
                stop();evidence.extend(run(root,brokers,topic,produce,stages=True,parallelism=4,using=True))
                report['scope'] += '; plus FULL JOIN USING coalesced keys on v13 Hash stages, fixed two-source cuts, CPF6, Worker decision/commit SIGKILL and artifact-free transactional replay'
            elif PARALLEL_DISTINCT:
                from kafka_shared_cte_cases import run
                stop();evidence.extend(run(root,brokers,topic,produce,stages=True,parallelism=4,parallel_distinct=True))
                report['scope'] += '; plus v17 whole-row partitioned DISTINCT, four reducers, shared Kafka producer with frozen stops, CPF8, Worker final decision/commit SIGKILL and artifact-free exactly-once replay'
            elif SHARED_CTE:
                from kafka_shared_cte_cases import run
                stop();evidence.extend(run(root,brokers,topic,produce,stages=True,parallelism=4))
                report['scope'] += '; plus shared CTE v16 DAG, single physical Kafka cut, duplicate-preserving UNION ALL, CPF8, Worker decision/commit SIGKILL and artifact-free exactly-once publication replay'
            elif CTE:
                from kafka_cte_cases import run
                # The CTE case pins the v15 serial UNION contract: the planner
                # rewrites UNION DISTINCT to the v17 partition-parallel distinct
                # pipeline only at parallelism > 1, and that pipeline has its own
                # dedicated case below.
                stop();evidence.extend(run(root,brokers,topic,produce,stages=True))
                report['scope'] += '; plus bounded CTE binding into v15 relational UNION, original Kafka stops, CPF7, Worker decision/commit SIGKILL and artifact-free exactly-once replay'
            elif UNION:
                from kafka_union_cases import run
                # Like the CTE case this pins the v15 serial UNION contract; the
                # v17 parallel distinct variant is covered by PARALLEL_DISTINCT.
                stop();evidence.extend(run(root,brokers,topic,produce,stages=True))
                report['scope'] += '; plus v15 bounded UNION distinct with original Kafka stops, CPF7, Worker SIGKILL at decision/commit and artifact-free transactional terminal replay; not streaming UNION'
            elif JOIN_STAGES:
                from kafka_join_cases import run
                stop();evidence.extend(run(root,brokers,topic,produce,stages=True,parallelism=JOIN_PARALLEL,broadcast=JOIN_BROADCAST))
                report['scope'] += ('; plus v14 Broadcast RIGHT Join, global unmatched-right reduction and CPF6 transactional replay on a default-layout Coordinator' if JOIN_BROADCAST else '; plus v13 partitioned Hash Join, deduplicated two-input cuts after Source/Exchange recomputation, one transactional Final and Worker SIGKILL at Final decision/commit; not streaming Join' if JOIN_PARALLEL > 1 else '; plus v12 relational DAG tasks with two Kafka inputs, original cuts after Source artifact corruption/recomputation and Worker SIGKILL at Final decision/commit; not parallel Hash Join or streaming Join')
            if JOIN:
                from kafka_join_cases import run
                stop();evidence.extend(run(root,brokers,topic,produce))
                report['scope'] += '; plus actual v11 whole-Worker two-Kafka-input Join, CPF6 source cuts and Kafka decision/committed Worker SIGKILL followed by fresh Worker/Coordinator terminal replay; not multi-Worker Join or streaming Join'
            assert hashlib.sha256((ROOT / 'target/debug/lume').read_bytes()).hexdigest() == binary_sha256, 'binary changed during acceptance'
            report['binary_sha256'] = binary_sha256
            (ROOT / 'test-results').mkdir(exist_ok=True)
            (ROOT / ('test-results/kafka-stream-join-acceptance.json' if STREAM_JOIN else 'test-results/kafka-batch-rel-time-acceptance.json' if BATCH_REL_TIME else 'test-results/kafka-rel-time-acceptance.json' if REL_TIME else 'test-results/kafka-stream-union-acceptance.json' if STREAM_UNION else 'test-results/kafka-interval-acceptance.json' if INTERVAL else 'test-results/kafka-cumulate-acceptance.json' if CUMULATE else 'test-results/kafka-disposal-acceptance.json' if DISPOSAL else 'test-results/kafka-sql-sessions-acceptance.json' if SQL_SESSIONS else 'test-results/kafka-parallel-distinct-acceptance.json' if PARALLEL_DISTINCT else 'test-results/kafka-using-join-acceptance.json' if USING_JOIN else 'test-results/kafka-shared-cte-acceptance.json' if SHARED_CTE else 'test-results/kafka-cte-acceptance.json' if CTE else 'test-results/kafka-union-acceptance.json' if UNION else 'test-results/kafka-broadcast-join-acceptance.json' if JOIN_BROADCAST else 'test-results/kafka-parallel-join-acceptance.json' if JOIN_PARALLEL > 1 else 'test-results/kafka-relational-dag-acceptance.json' if JOIN_STAGES else 'test-results/kafka-join-acceptance.json' if JOIN else 'test-results/kafka-automatic-acceptance.json' if SQL_AUTO else 'test-results/kafka-parallel-acceptance.json' if PARALLEL else 'test-results/kafka-hash-acceptance.json' if HASH else 'test-results/kafka-coordinator-acceptance.json' if COORDINATOR else 'test-results/kafka-computed-acceptance.json' if COMPUTED else 'test-results/kafka-batch-acceptance.json' if BATCH else 'test-results/kafka-restart-acceptance.json' if AUTOMATIC else 'test-results/kafka-barrier-acceptance.json' if PIPELINE else 'test-results/kafka-acceptance.json')).write_text(json.dumps(report, indent=2) + '\n')
            print(json.dumps(report, indent=2), flush=True)
        except BaseException:
            if broker_started:
                print(subprocess.run(['docker', 'logs', '--tail', '35', name], capture_output=True, text=True).stdout)
            raise
        finally:
            stop()
            if broker_started:
                subprocess.run(['docker', 'rm', '-f', name], capture_output=True, check=True)


if __name__ == '__main__':
    main()
