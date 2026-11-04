#!/usr/bin/env python3
"""Real v17 process faults for whole-row distributed DISTINCT and final publication."""
import decimal
import hashlib
import json
import os
import pathlib
import shutil
import signal
import subprocess
import tempfile
import threading
from concurrent_relational_acceptance import ROOT, fixture, wait
from shared_cte_acceptance import coordinator, stage
from relational_batch_acceptance import call


def manifest(request, ref):
    folder = pathlib.Path(request['base']['checkpoint_root']) / request['base']['job_id'] / 'relations'
    sealed = folder / f'stage-{ref["stage"]}-{ref["attempt"]}'
    return sealed, json.loads(json.loads((sealed / 'sealed.json').read_text())['payload'])


def main():
    checks = []
    legacy = pathlib.Path(os.environ.get('LUME_PRE_V17_BINARY', str(ROOT / 'test-results/lume-pre-v17')))
    old_reader = {'status': 'not_run', 'reason': 'provide LUME_PRE_V17_BINARY'}
    with tempfile.TemporaryDirectory(prefix='lume-pdistinct-') as tmp:
        root = pathlib.Path(tmp)
        for mode in ['normal', 'corrupt', 'adopt', 'restart', 'decision', 'committed']:
            injected, held, release = threading.Event(), threading.Event(), threading.Event()
            injection_lock = threading.Lock()
            sources, adopted = [], []

            def remove_sources():
                for p in sources:
                    p.unlink(missing_ok=True)

            def deploy(request, f, server):
                if injected.is_set():
                    return
                if stage(request) != (2 if mode == 'corrupt' else 7):
                    return
                if mode == 'restart':
                    injected.set(); held.set()
                    assert release.wait(20), 'restart gate not released'
                elif mode == 'corrupt':
                    injected.set()
                    parent = request['action']['execute']['inputs'][0]
                    sealed, artifact = manifest(request, parent)
                    assert artifact['version'] == 6
                    (sealed / artifact['data']['hash'][0]['file']).write_bytes(b'corrupt')
                    source_request = next(r['deployment'] for r in f.requests if stage(r['deployment']) == 1)
                    sealed, artifact = manifest(source_request, source_request['action']['execute']['inputs'][0])
                    (sealed / artifact['data']['table']['file']).write_bytes(b'corrupt')
                    (sources[0].parent / 'late.jsonl').write_text('{"k":99}\n')

            def exchange(request, reply, f, server):
                current = stage(request)
                target = current in range(2, 6) if current is not None and mode == 'adopt' else current == 7
                event = 'finished' if mode == 'adopt' else 'decided' if mode == 'decision' else 'committed'
                if mode not in ['adopt', 'decision', 'committed'] or not target:
                    return True
                if not any(e['event']['type'] == event for e in reply.get('receipt', reply).get('events', [])):
                    return True
                with injection_lock:
                    if injected.is_set():
                        return True
                    if mode == 'adopt':
                        _, artifact = manifest(request, {'stage': current, 'attempt': request['base']['attempt_id']})
                        if artifact['cut']['rows'] == 0:
                            return True
                        adopted.append(current)
                    injected.set()
                server.worker.kill(); server.worker.wait(timeout=5)
                remove_sources()
                if mode != 'adopt':
                    shutil.rmtree(pathlib.Path(request['base']['checkpoint_root']) / request['base']['job_id'] / 'relations')
                return False

            try:
                with fixture(root, mode, rpc_version=17, on_deploy=deploy, on_exchange=exchange, broadcast=(mode == 'restart')) as f:
                    f.coordinator.send_signal(signal.SIGINT); f.coordinator.wait(timeout=10)
                    args = coordinator(f, retries=0 if mode in ['decision', 'committed'] else 2, broadcast=(mode == 'restart'))
                    f.coordinator, f.endpoint = f.start(*args)
                    directory = f.root / 'input'; directory.mkdir()
                    source = directory / 'input.jsonl'
                    source.write_text(''.join(json.dumps({'k': k}) + '\n' for k in [1, 1, 2, 2, 3, 3]))
                    sources.append(source)
                    text = f"SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';CREATE TABLE s(k INT) WITH ('connector'='filesystem','path'='{directory}','format'='json');CREATE TABLE o(k INT,d DECIMAL(38,2)) WITH ('connector'='filesystem','path'='{f.root / 'out'}','format'='json');INSERT INTO o SELECT DISTINCT k,CAST('12345678901234567890.12' AS DECIMAL(38,2)) AS d FROM s ORDER BY k DESC"
                    job = f.submit(text)
                    if mode == 'restart':
                        assert held.wait(20)
                        f.coordinator.kill(); f.coordinator.wait(timeout=10)
                        remove_sources(); release.set()
                        args = coordinator(f, retries=0, broadcast=False)
                        f.coordinator, f.endpoint = f.start(*args)
                    done = wait(lambda: f.job(job), 60)
                    assert done['rows'] == [[str(k), '12345678901234567890.12'] for k in [3, 2, 1]], done
                    assert done['metrics']['input_rows'] == '6' and done['metrics']['output_rows'] == '3', done
                    stages = done['relational_stages']
                    assert [s['label'] for s in stages] == ['Input', 'Distinct Exchange', *['Partition Distinct'] * 4, 'Gather', 'Finalize'], stages
                    assert [s['partition'] for s in stages[2:6]] == list(range(4)), stages
                    assert all(s['phase'] == 'completed' for s in stages), stages
                    assert len(done['output_files']) == 1
                    lines = [json.loads(line, parse_float=decimal.Decimal) for line in pathlib.Path(done['output_files'][0]).read_text().splitlines()]
                    assert [(str(r['k']), str(r['d'])) for r in lines] == [(str(k), '12345678901234567890.12') for k in [3, 2, 1]], lines
                    counts = {i: len({r['deployment']['base']['attempt_id'] for r in f.requests if stage(r['deployment']) == i}) for i in range(8)}
                    assert all(r['deployment']['profile'] == 6 for r in f.requests), f.requests
                    if mode == 'corrupt':
                        assert injected.is_set() and counts[0] == counts[1] == 2, counts
                    if mode == 'adopt':
                        assert adopted and counts[adopted[0]] == 1 and done['batch_recovery']['retries'] == 1, (counts, adopted, done)
                    if mode == 'restart':
                        assert done['batch_recovery']['retry_limit'] == 2, done
                    if mode in ['decision', 'committed']:
                        assert injected.is_set() and done['batch_recovery']['retries'] == 0, done
                    envelope = json.loads((f.root / 'state/checkpoints' / job / 'batch-graph.json').read_text())
                    assert envelope['version'] == 10
                    assert hashlib.sha256(envelope['payload'].encode()).hexdigest() == envelope['sha256']
                    record = json.loads(envelope['payload'])
                    assert record['parallel_distinct'] is True and record['plan']['wire_version'] == 2, record
                    if mode == 'restart':
                        assert record['layout'] == 'broadcast', record
                    if mode == 'normal':
                        assert len({s['process_id'] for s in stages}) == 2, stages
                        before = f.workers()
                        invalid = json.loads(json.dumps(f.requests[0]['deployment']))
                        invalid['profile'] = 5
                        rejected = call(f.origins[0], '/rpc/v17/tasks/deploy', invalid, 400)
                        assert rejected['code'] == 'Validation', rejected
                        assert [w['admitted_tasks'] for w in f.workers()] == [w['admitted_tasks'] for w in before]
                        if os.environ.get('LUME_PDIST_BROWSER') == '1':
                            subprocess.run(['npm', 'exec', '--', 'playwright', 'test', 'parallel-distinct.spec.ts', '--output', str(root / 'browser')], cwd=ROOT / 'web/lume-console', env={**os.environ, 'LUME_TEST_URL': f.endpoint, 'LUME_PDIST_JOB': job}, check=True, timeout=60)
                        f.coordinator.send_signal(signal.SIGINT); f.coordinator.wait(timeout=10)
                        remove_sources(); shutil.rmtree(f.root / 'state/checkpoints' / job / 'relations')
                        if legacy.is_file():
                            old = subprocess.run([str(legacy), *args], cwd=ROOT, capture_output=True, text=True, timeout=15)
                            assert old.returncode != 0 and 'unknown batch journal version' in old.stderr, (old.stdout, old.stderr)
                            replay = subprocess.run([str(legacy), 'job', 'restore', '--from', done['checkpoints'][-1]['location']], cwd=ROOT, capture_output=True, text=True, timeout=15)
                            assert replay.returncode == 0, (replay.stdout, replay.stderr)
                            old_reader = {'status': 'passed', 'binary_sha256': hashlib.sha256(legacy.read_bytes()).hexdigest(), 'journal_stderr': old.stderr, 'unchanged_CPF6_replay': json.loads(replay.stdout)}
                        f.coordinator, f.endpoint = f.start(*args)
                        history = f.job(job)
                        assert history and history['rows'] == done['rows'] and history['relational_stages'] == stages, history
                        for _ in range(2):
                            replay = f.api('/jobs/restore', {'location': done['checkpoints'][-1]['location']}, 202)['job_ids'][0]
                            restored = wait(lambda: f.job(replay))
                            assert restored['rows'] == done['rows'] and restored['output_files'] == done['output_files'], restored
                            assert [n['label'] for n in restored['graph']['nodes']] == ['Finalize'], restored
                    checks.append({'case': mode, 'done': done, 'stage_attempt_counts': counts, 'adopted_stage': adopted, **f.record(allow_stopped=mode in ['adopt', 'decision', 'committed'])})
                    print(mode + ' parallel DISTINCT passed', flush=True)
            finally:
                release.set()
        with fixture(root, 'one_slot', workers=1, slots=1, memory=16 * 1024 * 1024, rpc_version=17) as f:
            for partitions in [4, 32]:
                job = f.submit(f"SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='{partitions}';SET 'lume.memory.limit'='4194304';SELECT DISTINCT n FROM (VALUES (1),(1),(2),(2)) t(n) ORDER BY n")
                done = wait(lambda: f.job(job), 60)
                assert done['rows'] == [['1'], ['2']] and done['metrics']['input_rows'] == '4', done
                assert len([s for s in done['relational_stages'] if s['label'] == 'Partition Distinct']) == partitions
                checks.append({'case': f'one_slot_p{partitions}', 'done': done, **f.record()})
        with fixture(root, 'cli_example', workers=1, slots=1, memory=16 * 1024 * 1024, rpc_version=17) as f:
            result = subprocess.run([str(ROOT / 'target/debug/lume'), 'sql', '--endpoint', f.endpoint, '--file', str(ROOT / 'examples/parallel-distinct-batch.sql')], cwd=ROOT, capture_output=True, text=True, timeout=20)
            assert result.returncode == 0, (result.stdout, result.stderr)
            done = wait(lambda: f.job(json.loads(result.stdout)['job_ids'][0]))
            assert done['rows'] == [['2'], ['1']] and done['metrics']['input_rows'] == '7', done
            checks.append({'case': 'documented_cli_example', 'done': done, **f.record()})
        with fixture(root, 'spill', rpc_version=17) as f:
            source = f.root / 'input.jsonl'
            blob = 'x' * 256
            with source.open('w') as output:
                for i in range(65536):
                    output.write(json.dumps({'k': i % 8192, 'payload': blob}) + '\n')
            text = f"SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';SET 'lume.memory.limit'='4194304';CREATE TABLE s(k BIGINT,payload STRING) WITH ('connector'='filesystem','path'='{source}','format'='json');SELECT DISTINCT k,payload FROM s ORDER BY k DESC LIMIT 10"
            job = f.submit(text)
            done = wait(lambda: f.job(job), 90)
            assert done['rows'] == [[str(k), blob] for k in range(8191, 8181, -1)] and done['metrics']['input_rows'] == '65536', done
            assert sum(int(s['rows']) for s in done['relational_stages'] if s['label'] == 'Partition Distinct') == 8192, done
            assert done['sort'] and int(done['sort']['spill_bytes']) > 0 and done['sort']['active_spill_bytes'] == '0', done['sort']
            checks.append({'case': '4mib_external_partitioned_distinct_global_order_limit', 'done': done, **f.record()})
        with fixture(root, 'cancel', rpc_version=17) as f:
            source = f.root / 'input.jsonl'
            blob = 'x' * 128
            with source.open('w') as output:
                for i in range(262144):
                    output.write(json.dumps({'k': i, 'payload': blob}) + '\n')
            text = f"SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';SET 'lume.memory.limit'='4194304';CREATE TABLE s(k BIGINT,payload STRING) WITH ('connector'='filesystem','path'='{source}','format'='json');SELECT DISTINCT k,payload FROM s"
            job = f.submit(text)
            def active_reducers():
                current = f.api('/jobs/' + job)
                running = [s for s in current['relational_stages'] or [] if s['label'] == 'Partition Distinct' and s['phase'] == 'running']
                return current if len(running) >= 2 else None
            active = wait(active_reducers, 60)
            assert sum(w['active_tasks'] for w in f.workers()) >= 2
            f.api('/jobs/' + job + '/actions', {'action': 'cancel'}, 202)
            done = wait(lambda: f.job(job, 'cancelled'), 20)
            assert done['rows'] == done['checkpoints'] == [] and not done['output_files'], done
            record = f.record()
            cancelled = {e['stage'] for e in record['events'] if e['kind'] == 'cancel'}
            assert cancelled >= {s['id'] for s in active['relational_stages'] if s['label'] == 'Partition Distinct' and s['phase'] == 'running'}, record
            checks.append({'case': 'concurrent_reducer_cancel_drains_resources', 'active': active, 'done': done, **record})
        if legacy.is_file():
            with fixture(root, 'missing_v17', workers=1, rpc_version=17, worker_binary=legacy) as f:
                session = f.api('/sql/sessions', {})['id']
                rejected = f.api('/sql/sessions/' + session + '/statements', {'sql': "SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';SELECT DISTINCT n FROM (VALUES (1),(1),(2)) t(n)"}, 422)
                assert rejected['job_ids'] == [] and rejected['code'] == 'UnsupportedFeature', rejected
                assert f.api('/jobs')['items'] == [] and f.workers()[0]['admitted_tasks'] == 0
                checks.append({'case': 'actual_pre_v17_worker_rejected', 'rejected': rejected, **f.record()})
    report = {'checks': checks, 'old_reader': old_reader, 'binary_sha256': hashlib.sha256((ROOT / 'target/debug/lume').read_bytes()).hexdigest()}
    (ROOT / 'test-results/parallel-distinct-acceptance.json').write_text(json.dumps(report, indent=2) + '\n')
    print(str(len(checks)) + ' native parallel DISTINCT scenarios passed', flush=True)


if __name__ == '__main__':
    main()
