"""Real Kafka Source vectors and transactional streaming UNION ALL recovery."""
import collections
import contextlib
import json
import os
import pathlib
import signal
import threading

from concurrent_relational_acceptance import fixture, wait
from explain_acceptance import start
from disposal_acceptance import saved


def run(root, brokers, topic, produce):
    evidence = []
    modes = ['whole', 'durable', 'bounded-duplicate']
    if os.environ.get('LUME_KAFKA_MULTI_SOURCE') == '1':
        modes += ['pipeline', 'durable-pipeline', 'bounded-duplicate-pipeline']
    for mode in modes:
        network = 'pipeline' in mode
        bounded = mode.startswith('bounded-duplicate')
        durable = mode in ['durable', 'durable-pipeline'] or bounded
        gate, release, lock = threading.Event(), threading.Event(), threading.Lock()
        state = {'armed': False}

        def hook(deployment, reply, f, server):
            for frame in reply.get('receipt', reply).get('events', []):
                event = frame['event']
                p = event.get('payload', {})
                with lock:
                    hit = state['armed'] and event['type'] == 'decided' and (
                        p.get('kind') == 'savepoint' and int(p.get('source_offset', 0)) == 20
                        if not bounded else p.get('kind') == 'checkpoint' and int(p.get('source_offset', 0)) == 0
                    )
                    if hit:
                        state['armed'], state['point'] = False, p
                if hit:
                    gate.set()
                    release.wait(20)
                    return False
            return True

        with fixture(root, 'kafka-stream-union-' + mode, workers=3 if network else 2, slots=4 if network else 1, rpc_version=21 if network else 20, on_exchange=hook) as f, contextlib.ExitStack() as releases:
            releases.callback(release.set)
            args = start(f, 'durable-pipeline' if network and durable else 'pipeline' if network else 'whole' if mode == 'whole' else 'durable')
            if durable:
                f.coordinator.send_signal(signal.SIGINT)
                f.coordinator.wait(timeout=15)
                args += ['--restart-attempts', '3', '--restart-delay-ms', '10']
                f.coordinator, f.endpoint = f.start(*args)
            a, b, output, markers = ['su-' + mode + '-' + s for s in ['a', 'b', 'out', 'markers']]
            for name in [a, b, output]:
                topic(name)
            topic(markers, partitions=1, compact=True)
            produce(a, 2, 1, 10)
            produce(b, 2, 1, 10)

            def source(name, table):
                bound = ",'scan.bounded.mode'='latest-offset'" if bounded else ''
                startup = 'earliest-offset' if bounded else 'latest-offset'
                return f"CREATE TABLE {table}(id BIGINT) WITH ('connector'='kafka','topic'='{name}','properties.bootstrap.servers'='{brokers}','scan.startup.mode'='{startup}'{bound},'format'='json');"

            ddl = source(a, 'a') + source(b, 'b') + f"CREATE TABLE o(id BIGINT,src INT) WITH ('connector'='kafka','topic'='{output}','properties.bootstrap.servers'='{brokers}','format'='json','sink.delivery-guarantee'='exactly-once','sink.transactional-id-prefix'='su-{mode}','lume.kafka.commit-marker-topic'='{markers}');"
            query = 'INSERT INTO o SELECT id,1 AS src FROM a UNION ALL SELECT id,2 AS src FROM ' + ('a' if bounded else 'b')
            state['armed'] = bounded
            job = f.submit("SET 'execution.runtime-mode'='streaming';SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='4194304';SET 'execution.checkpointing.interval'='60 s';" + ddl + query)
            if bounded:
                assert gate.wait(20)
                point = state['point']
                p = json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload'])
                cuts = p['stream_cut']['inputs']
                assert p['version'] == 9 and cuts[0]['state'] == cuts[1]['state']
                assert sum(v['stop_offset'] for v in cuts[0]['state']['kafka']['partitions']) == 10
                produce(a, 2, 11, 10)
                release.set()
                done = wait(lambda: f.job(job), 45)
                assert done['metrics']['input_rows'] == '20'
                final = max(done['checkpoints'], key=lambda c: c['id'])
                p = json.loads(json.loads(pathlib.Path(final['location']).read_text())['payload'])
                assert all(c['ended'] for c in p['stream_cut']['inputs'])
                expected = collections.Counter([(n, 1) for n in range(1, 11)] + [(n, 2) for n in range(1, 11)])
            else:
                # Ready + (for durable) initial CPF9 proves both Latest selections
                # occurred before new records are produced.
                wait(lambda: (lambda j: j if j['state'] == 'running' and j['metrics']['input_rows'] == '0' and j['placements'] and (not durable or j['checkpoints']) else None)(f.api('/jobs/' + job)), 40)
                # Started can precede reader initialization. A completed zero
                # cut proves both Latest positions were selected before publish.
                zero = saved(f, job)
                zero_payload = json.loads(json.loads(pathlib.Path(zero['location']).read_text())['payload'])
                assert zero_payload['stream_cut']['rows'] == 0
                assert all(sum(part['next_offset'] for part in c['state']['kafka']['partitions']) == 10 for c in zero_payload['stream_cut']['inputs'])
                produce(a, 2, 11, 10)
                produce(b, 2, 101, 10)
                wait(lambda: f.api('/jobs/' + job)['metrics']['input_rows'] == '20', 40)
                if durable:
                    state['armed'] = True
                    f.api('/jobs/' + job + '/actions', {'action': 'savepoint'}, 202)
                    assert gate.wait(20)
                    point = state['point']
                    p = json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload'])
                    assert p['prepared_sink']['kind'] == 'kafka' and p['version'] == 9
                    created = f.api('/jobs/' + job)['created_at']
                    f.coordinator.kill()
                    f.coordinator.wait(timeout=15)
                    release.set()
                    # Append before recovery: a new Latest selection would lose it.
                    produce(a, 2, 21, 10)
                    produce(b, 2, 111, 10)
                    f.coordinator, f.endpoint = f.start(*args)
                    wait(lambda: (lambda j: j if j['state'] == 'running' and j['metrics']['input_rows'] == '40' and j['restart_count'] == 1 and j['created_at'] == created else None)(f.api('/jobs/' + job)), 45)
                else:
                    point = saved(f, job, 'stop')
                    wait(lambda: f.job(job, 'stopped'))
                    produce(a, 2, 21, 10)
                    produce(b, 2, 111, 10)
                    job = f.api('/jobs/restore', {'location': point['location']}, 202)['job_ids'][0]
                    wait(lambda: f.api('/jobs/' + job)['metrics']['input_rows'] == '40', 40)
                point = saved(f, job, 'stop')
                wait(lambda: f.job(job, 'stopped'))
                p = json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload'])
                assert p['stream_cut']['input_rows'] == 40 and len(point['source_partitions']) == 4
                expected = collections.Counter([(n, 1) for n in range(11, 31)] + [(n, 2) for n in range(101, 121)])
                # Repeated original cut restoration must add no business rows.
                restored = f.api('/jobs/restore', {'location': point['location']}, 202)['job_ids'][0]
                wait(lambda: f.api('/jobs/' + restored)['metrics']['input_rows'] == '40', 40)
                saved(f, restored, 'stop')
                wait(lambda: f.job(restored, 'stopped'))
            read = f"SET 'execution.runtime-mode'='batch';CREATE TABLE r(id BIGINT,src INT) WITH ('connector'='kafka','topic'='{output}','properties.bootstrap.servers'='{brokers}','scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset','properties.isolation.level'='read_committed','format'='json');SELECT * FROM r"
            read_job = f.submit(read)
            result = wait(lambda: f.job(read_job), 40)
            actual = collections.Counter((int(r[0]), int(r[1])) for r in result['rows'])
            assert actual == expected, (mode, actual - expected, expected - actual)
            f.record()
            evidence.append(f'real Worker{21 if network else 20} streaming UNION ALL ({mode}): two independent CPF9 Source cuts; original Kafka positions and read_committed exactly {sum(expected.values())} expected rows without duplicate commits')
            print('Kafka streaming UNION ALL', mode, 'passed', flush=True)
    return evidence
