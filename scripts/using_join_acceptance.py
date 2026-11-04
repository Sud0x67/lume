#!/usr/bin/env python3
"""Real USING execution, frozen cuts, crash recovery, Console and old Workers."""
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


def stage(request):
    action = request['action']
    return action.get('execute', {}).get('stage') if isinstance(action, dict) else None


def coordinator(f, retries=2):
    args = ['start', '--batch-stages', '--batch-retries', str(retries)]
    for origin in f.origins:
        args += ['--worker', origin]
    return args + ['--web-address', '127.0.0.1:0', '--data-dir', str(f.root / 'state')]


def main():
    checks = []
    legacy = pathlib.Path(os.environ.get('LUME_PRE_V16_BINARY', str(ROOT / 'test-results/lume-pre-v16')))
    wide = '12345678901234567890.12'
    expected = [['1', '1', '1', wide], ['2', '2', None, wide], ['3', None, '3', wide]]
    with tempfile.TemporaryDirectory(prefix='lume-using-') as tmp:
        root = pathlib.Path(tmp)
        for mode in ['normal', 'corrupt', 'adopt', 'restart', 'decision', 'committed']:
            injected, held, release = threading.Event(), threading.Event(), threading.Event()
            sources = []

            def remove_sources():
                for path in sources:
                    path.unlink(missing_ok=True)

            def deploy(request, f, server):
                if injected.is_set():
                    return
                if mode == 'restart' and stage(request) == 3:
                    injected.set()
                    held.set()
                    assert release.wait(20)
                if mode != 'corrupt' or stage(request) != 2:
                    return
                injected.set()
                parent = request['action']['execute']['inputs'][0]
                sealed = pathlib.Path(request['base']['checkpoint_root']) / request['base']['job_id'] / 'relations' / f'stage-0-{parent["attempt"]}'
                artifact = json.loads(json.loads((sealed / 'sealed.json').read_text())['payload'])
                assert artifact['version'] == 1
                (sealed / artifact['file']['file']).write_bytes(b'corrupt')
                (sources[0].parent / 'late.jsonl').write_text('{"k":99}\n')

            def exchange(request, reply, f, server):
                target, event = (2, 'finished') if mode == 'adopt' else (3, 'decided' if mode == 'decision' else 'committed')
                if mode not in ['adopt', 'decision', 'committed'] or injected.is_set() or stage(request) != target:
                    return True
                if not any(e['event']['type'] == event for e in reply.get('receipt', reply).get('events', [])):
                    return True
                injected.set()
                server.worker.kill()
                server.worker.wait(timeout=5)
                remove_sources()
                if mode != 'adopt':
                    shutil.rmtree(pathlib.Path(request['base']['checkpoint_root']) / request['base']['job_id'] / 'relations')
                return False

            try:
                with fixture(root, mode, rpc_version=12, on_deploy=deploy, on_exchange=exchange) as f:
                    f.coordinator.send_signal(signal.SIGINT)
                    f.coordinator.wait(timeout=10)
                    args = coordinator(f, retries=0 if mode in ['decision', 'committed'] else 2)
                    f.coordinator, f.endpoint = f.start(*args)
                    for side, values in [('left', [1, 2]), ('right', [1, 3])]:
                        directory = f.root / side
                        directory.mkdir()
                        path = directory / 'input.jsonl'
                        path.write_text(''.join(json.dumps({'k': k}) + '\n' for k in values))
                        sources.append(path)
                    text = f"SET 'execution.runtime-mode'='batch';CREATE TABLE l(k INT) WITH ('connector'='filesystem','path'='{sources[0].parent}','format'='json');CREATE TABLE r(k INT) WITH ('connector'='filesystem','path'='{sources[1].parent}','format'='json');CREATE TABLE o(k INT,ak INT,bk INT,d DECIMAL(38,2)) WITH ('connector'='filesystem','path'='{f.root/'out'}','format'='json');INSERT INTO o SELECT k,a.k AS ak,b.k AS bk,CAST('{wide}' AS DECIMAL(38,2)) AS d FROM l a FULL JOIN r b USING(k) ORDER BY 1"
                    job = f.submit(text)
                    if mode == 'restart':
                        assert held.wait(20)
                        f.coordinator.kill()
                        f.coordinator.wait(timeout=10)
                        remove_sources()
                        release.set()
                        f.coordinator, f.endpoint = f.start(*coordinator(f, 0))
                    done = wait(lambda: f.job(job), 60)
                    assert done['rows'] == expected, done
                    assert done['metrics']['input_rows'] == '4' and done['metrics']['output_rows'] == '3', done
                    stages = done['relational_stages']
                    assert [s['label'] for s in stages] == ['Input', 'Input', 'Join', 'Finalize'], stages
                    assert all(s['phase'] == 'completed' for s in stages), stages
                    assert len(done['output_files']) == 1
                    counts = {i: len({r['deployment']['base']['attempt_id'] for r in f.requests if stage(r['deployment']) == i}) for i in range(4)}
                    if mode == 'corrupt':
                        (ROOT/'test-results/using-corrupt-evidence.json').write_text(json.dumps({'injected':injected.is_set(),'counts':counts,'requests':f.requests,'events':f.events,'done':done},indent=2)+'\n')
                        assert injected.is_set(), 'corruption gate not reached'
                        assert counts[0] == 2 and counts[1] == 1, counts
                    if mode == 'adopt':
                        assert injected.is_set() and counts[2] == 1 and done['batch_recovery']['retries'] == 1, (counts, done)
                    if mode == 'restart':
                        assert done['batch_recovery']['retry_limit'] == 2 and done['batch_recovery']['coordinator_recoveries'] == 1, done
                    if mode in ['decision', 'committed']:
                        assert injected.is_set() and done['batch_recovery']['retries'] == 0, done
                    envelope = json.loads((f.root / 'state/checkpoints' / job / 'batch-graph.json').read_text())
                    assert envelope['version'] == 5 and hashlib.sha256(envelope['payload'].encode()).hexdigest() == envelope['sha256']
                    assert json.loads(envelope['payload'])['plan']['wire_version'] == 2
                    old_reader = None
                    if mode == 'normal':
                        assert len({s['process_id'] for s in stages}) == 2, stages
                        subprocess.run(['npm', 'exec', '--', 'playwright', 'test', 'using-join.spec.ts', '--output', str(ROOT / 'test-results/using-browser')], cwd=ROOT / 'web/lume-console', env={**os.environ, 'LUME_TEST_URL': f.endpoint, 'LUME_USING_JOB': job}, check=True, timeout=60)
                        f.coordinator.send_signal(signal.SIGINT)
                        f.coordinator.wait(timeout=10)
                        if legacy.is_file():
                            f.coordinator, f.endpoint = f.start(*args, binary=legacy)
                            history = f.job(job)
                            assert history['rows'] == done['rows'] and history['relational_stages'] == stages, history
                            old_reader = {'status': 'passed', 'binary_sha256': hashlib.sha256(legacy.read_bytes()).hexdigest(), 'actual_coordinator_pid': f.coordinator.pid}
                            f.coordinator.send_signal(signal.SIGINT)
                            f.coordinator.wait(timeout=10)
                        f.coordinator, f.endpoint = f.start(*args)
                        remove_sources()
                        shutil.rmtree(f.root / 'state/checkpoints' / job / 'relations')
                        for _ in range(2):
                            replay = f.api('/jobs/restore', {'location': done['checkpoints'][-1]['location']}, 202)['job_ids'][0]
                            restored = wait(lambda: f.job(replay))
                            assert restored['rows'] == done['rows'] and restored['output_files'] == done['output_files'], restored
                    checks.append({'case': mode, 'done': done, 'stage_attempt_counts': counts, 'old_reader': old_reader, **f.record(allow_stopped=mode in ['adopt', 'decision', 'committed'])})
                    print(mode + ' USING passed', flush=True)
            finally:
                release.set()
        for broadcast in [False, True]:
            with fixture(root, 'one_slot_' + str(broadcast), workers=1, slots=1, memory=16 * 1024 * 1024, rpc_version=14 if broadcast else 13, broadcast=broadcast) as f:
                job = f.submit("SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';SET 'lume.memory.limit'='4194304';SELECT k,a.k AS ak,b.k AS bk FROM (VALUES (1),(2)) a(k) FULL JOIN (VALUES (1),(3)) b(k) USING(k) ORDER BY 1")
                done = wait(lambda: f.job(job))
                assert done['rows'] == [row[:3] for row in expected], done
                assert done['metrics']['input_rows'] == '4', done
                checks.append({'case': 'one_slot_broadcast' if broadcast else 'one_slot_hash', 'done': done, **f.record()})
        with fixture(root, 'cli', rpc_version=13) as f:
            cli = subprocess.run([str(ROOT / 'target/debug/lume'), 'sql', '--endpoint', f.endpoint, '--file', str(ROOT / 'examples/using-join-batch.sql')], cwd=ROOT, capture_output=True, text=True, timeout=20)
            assert cli.returncode == 0, (cli.stdout, cli.stderr)
            done = wait(lambda: f.job(json.loads(cli.stdout)['job_ids'][0]))
            assert done['rows'] == [row[:3] for row in expected], done
            checks.append({'case': 'documented_cli', 'done': done, **f.record()})
        if legacy.is_file():
            with fixture(root, 'historical_worker', workers=1, rpc_version=12, worker_binary=legacy) as f:
                job = f.submit("SET 'execution.runtime-mode'='batch';SELECT k,a.k AS ak,b.k AS bk FROM (VALUES (1),(2)) a(k) FULL JOIN (VALUES (1),(3)) b(k) USING(k) ORDER BY 1")
                done = wait(lambda: f.job(job))
                assert done['rows'] == [row[:3] for row in expected], done
                checks.append({'case': 'actual_historical_worker', 'historical_binary_sha256': hashlib.sha256(legacy.read_bytes()).hexdigest(), 'done': done, **f.record()})
    report = {'status': 'passed', 'binary_sha256': hashlib.sha256((ROOT / 'target/debug/lume').read_bytes()).hexdigest(), 'checks': checks}
    (ROOT / 'test-results/using-join-acceptance.json').write_text(json.dumps(report, indent=2) + '\n')
    print(str(len(checks)) + ' real USING scenarios passed', flush=True)


if __name__ == '__main__':
    main()
