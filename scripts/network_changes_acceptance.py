#!/usr/bin/env python3
"""Plan9 raw Source Workers and one changing Compute: real native API evidence."""
import collections
import subprocess
import signal
import copy
import json
import os
from pathlib import Path
import tempfile

from concurrent_relational_acceptance import ROOT, fixture, wait
from multi_source_network_acceptance import configured
from worker_changes_acceptance import active, owned_kill
from change_sql_acceptance import SQL, payload, verify
from disposal_acceptance import saved
from change_task_acceptance import sha

OUT = ROOT / 'test-results'


def topology(job):
    placements = sorted(job['placements'], key=lambda p: p['task_id'])
    assert [p['task_id'] for p in placements] == [0, 1, 2], placements
    assert [p['role'] for p in placements] == ['source', 'source', 'compute'], placements
    assert len({p['process_id'] for p in placements}) == 3, placements
    assert job['checkpoint_scope'] == 'multi_source_change_aligned', job
    nodes = job['graph']['nodes']
    assert len([n for n in nodes if n['label'] == 'Arrow Exchange']) == 2, nodes
    assert {p['process_id'] for p in placements} <= {n.get('worker_pid') for n in nodes}, nodes
    return placements


def operations(root, mode):
    with fixture(root, mode, workers=3, rpc_version=27) as f:
        args = configured(f, mode)
        before = f.workers()
        explain = f.api('/sql/explain', {'sql': SQL})['plans'][0]
        assert len(explain['execution']['edges']) == 2 and len(explain['nodes']) == 3, explain
        assert f.workers() == before, 'EXPLAIN admitted a Task'
        job = f.submit(SQL)
        active(f, job)
        manual, stop = saved(f, job), saved(f, job, 'stop')
        stopped = wait(lambda: f.job(job, 'stopped'))
        cut = verify(stopped)
        placements = topology(stopped)
        zero = payload(min(Path(stop['location']).parent.glob('change-task-*.json')))
        assert zero['id'] == 1 and zero['kind'] == 'checkpoint'
        assert [s['state']['offset'] for s in zero['sources']['inputs']] == [0, 0]
        assert cut['sources']['rows'] == cut['sources']['input_rows'] == sum(s['delivered'] for s in cut['sources']['inputs'])
        assert len(f.requests) == 3 and all(r['deployment']['version'] == 27 for r in f.requests), f.requests
        historical = None
        if mode == 'durable-pipeline':
            journals(f, job)
            f.coordinator.send_signal(signal.SIGINT)
            assert f.coordinator.wait(timeout=15) == 0
            frozen = {str(p): sha(p) for p in (f.root/'state/checkpoints').rglob('*.json')}
            old = ROOT/'test-results/lume-pre-network-changes'
            rejected = subprocess.run([str(old), *args], cwd=ROOT, capture_output=True, text=True, timeout=20)
            assert rejected.returncode != 0 and 'journal version' in rejected.stderr, rejected.stderr
            assert frozen == {str(p): sha(p) for p in (f.root/'state/checkpoints').rglob('*.json')}
            f.coordinator, f.endpoint = f.start(*args)
            assert f.api('/jobs/'+job)['state'] == 'stopped'
            historical = {'sha256': sha(old), 'stderr': rejected.stderr, 'frozen_json_sha256': frozen}
        restore = f.api('/jobs/restore', {'location': stop['location']}, 202)
        done = wait(lambda: f.job(restore['job_ids'][0]), 90)
        verify(done)
        topology(done)
        assert done['metrics']['input_rows'] == '240'
        assert sorted(done['rows']) == [[str(k), '900'] for k in range(4)]
        hashes = {p: sha(p) for p in done['output_files']}
        replay = f.api('/jobs/restore', {'location': done['checkpoints'][-1]['location']}, 202)
        terminal = wait(lambda: f.job(replay['job_ids'][0]), 30)
        assert terminal['rows'] == done['rows'] and terminal['output_files'] == done['output_files']
        assert len(terminal['placements']) == 1 and terminal['placements'][0]['role'] == 'compute'
        assert terminal['placements'][0]['task_id'] is None and [n['label'] for n in terminal['graph']['nodes']] == ['Reconcile']
        assert hashes == {p: sha(p) for p in done['output_files']}
        return {'case': mode, 'manual': manual, 'stopped': stopped, 'done': done, 'replay': terminal,
                'placements': placements, 'historical_journal_rejection': historical, 'output_sha256': hashes, **f.record()}


def journals(f, job):
    path = f.root / 'state/checkpoints' / job / 'durable-job.json'
    value = json.loads(path.read_text())
    assert value['version'] == 5 and value['job']['layout'] == 'source_compute'
    assert value['job']['plan']['wire_version'] == 9
    import hashlib
    data = json.dumps([5, 'raw_sources_one_change_compute', value['job'], value['controls']], separators=(',', ':'), ensure_ascii=False)
    assert hashlib.sha256(data.encode()).hexdigest() == value['sha256']
    registry = f.root / 'state/checkpoints/sql-registry.json'
    assert json.loads(registry.read_text())['version'] == 4
    return {'job_journal': str(path), 'sql_journal': str(registry)}


def worker_faults(root):
    checks = []
    for role in ['source', 'compute']:
        state = {}
        def kill(deployment, reply, f, server):
            if state or deployment.get('stage', {}).get('role') != 'compute': return True
            for frame in reply['receipt']['events']:
                event = frame['event']
                if event['type'] == 'decided' and int(event.get('payload', {}).get('source_offset', 0)) >= 24:
                    target = server.worker
                    if role == 'source':
                        source = next(r['deployment'] for r in f.requests if r['deployment'].get('stage', {}).get('role') == 'source')
                        target = next(s.worker for s, info in zip(f.servers, f.workers()) if info['instance_id'] == source['base']['worker_instance'])
                    state.update({'point': event['payload'], 'killed': owned_kill(f, target)})
                    return False
            return True
        with fixture(root, 'kill-' + role, workers=3, slots=2, rpc_version=27, on_exchange=kill) as f:
            configured(f, 'durable-pipeline', restart=True)
            job = f.submit(SQL)
            done = wait(lambda: f.job(job), 100)
            verify(done)
            assert state and done['restart_count'] == 1 and done['metrics']['input_rows'] == '240', done
            assert sorted(p['task_id'] for p in done['placements']) == [0, 1, 2]
            checks.append({'case': 'kill-' + role, **state, 'done': done, **journals(f, job), **f.record(allow_stopped=True)})
            print(role, 'SIGKILL restored full Source/state cut', flush=True)
    return checks


def interop(root):
    with fixture(root, 'interop', workers=3, rpc_version=27, additional_rpc_versions=(25,26)) as f:
        stages = []
        previous = None
        for mode in ['local', 'pipeline', 'whole', 'pipeline']:
            configured(f, mode)
            job = f.submit(SQL) if previous is None else f.api('/jobs/restore', {'location': previous['location']}, 202)['job_ids'][0]
            if len(stages) == 3:
                done = wait(lambda: f.job(job), 90)
                verify(done)
                assert done['metrics']['input_rows'] == '240'
            else:
                active(f, job, 16 + 16 * len(stages))
                previous = saved(f, job, 'stop')
                done = wait(lambda: f.job(job, 'stopped'))
                verify(done)
            stages.append({'layout': mode, 'done': done})
        final = stages[-1]['done']
        hashes = {p: sha(p) for p in final['output_files']}
        old = ROOT / 'test-results/lume-pre-network-changes'
        replay = subprocess.run([str(old), 'job', 'restore', '--from', final['checkpoints'][-1]['location']], cwd=ROOT, capture_output=True, text=True, timeout=30)
        assert replay.returncode == 0, replay.stderr
        assert hashes == {p: sha(p) for p in final['output_files']}
        return {'case': 'interop', 'stages': stages, 'historical_reader_sha256': sha(old), 'historical_stdout': replay.stdout, **f.record()}


def guards(root):
    from worker_changes_acceptance import rpc
    checks = []
    with fixture(root, 'guards', workers=3, rpc_version=27) as f:
        configured(f, 'pipeline')
        job = f.submit(SQL)
        active(f, job)
        saved(f, job, 'stop')
        wait(lambda: f.job(job, 'stopped'))
        wait(f.idle)
        before = f.workers()
        for role in ['source', 'compute']:
            template = next(r['deployment'] for r in f.requests if r['deployment']['stage']['role'] == role)
            origin = next(s.upstream for s, info in zip(f.servers, f.workers()) if info['instance_id'] == template['base']['worker_instance'])
            variants = [
                ('version', lambda p: p.__setitem__('version', 21), 400),
                ('plan', lambda p: p['base']['plan'].__setitem__('wire_version', 8), 400),
                ('pin', lambda p: p['options'].__setitem__('pin_source', False), 400),
                ('options', lambda p: p.pop('options'), 400),
                ('restore-sql', lambda p: (p['base'].__setitem__('restore_from', f.api('/jobs/'+job)['checkpoints'][-1]['location']), p['base'].__setitem__('sql', 'changed'), p['options'].__setitem__('initial_checkpoint', False)), 400),
            ]
            if role == 'source':
                variants += [('leaf', lambda p: p['stage'].__setitem__('leaf', 64), 400)]
            else:
                variants += [('width', lambda p: p['stage']['inputs'].pop(), 400), ('url', lambda p: p['stage']['inputs'][0].__setitem__('producer_url', 'http://localhost:1/?invalid'), 400)]
            for name, mutate, status in variants:
                request = copy.deepcopy(template)
                mutate(request)
                error = rpc(origin, '/rpc/v27/tasks/deploy', request, status)
                assert f.workers() == before
                checks.append({'case': role+'-'+name, 'error': error})
            oldroute = copy.deepcopy(template); oldroute['version'] = 21
            checks.append({'case': role+'-old-route', 'error': rpc(origin, '/rpc/v21/tasks/deploy', oldroute, 400)})
        capacity_job = f.submit("SELECT a.k FROM (VALUES(1),(2)) a(k) FULL JOIN (VALUES(2),(3)) b(k) ON a.k=b.k UNION ALL SELECT 9")
        failed = wait(lambda: f.job(capacity_job, 'failed'))
        assert failed['error']['code'] == 'ResourceExhausted' and failed['metrics']['input_rows'] == '0', failed
        assert not failed['checkpoints'] and not failed['output_files']
        assert not list((f.root/'state/checkpoints'/capacity_job).rglob('genesis-source.json'))
        checks.append({'case': 'insufficient-slots-before-input', 'failed': failed})
        evidence = f.record()
    with fixture(root, 'old-workers', workers=3, rpc_version=27, worker_binary=ROOT/'test-results/lume-pre-network-changes') as f:
        configured(f, 'pipeline')
        before = f.workers()
        session = f.api('/sql/sessions', {})['id']
        error = f.api('/sql/sessions/'+session+'/statements', {'sql': SQL}, 422)
        assert error['code'] == 'UnsupportedFeature' and not error['job_ids'] and f.workers() == before and not f.requests, error
        evidence_old = f.record()
    return {'case': 'guards', 'checks': checks, 'evidence': evidence, 'old_workers': evidence_old, 'old_rejection': error}

def main():
    binary = sha(ROOT / 'target/debug/lume')
    root = Path(tempfile.mkdtemp(prefix='network-changes-', dir=OUT))
    selected = os.environ.get('LUME_NETWORK_CHANGES_CASE', 'all')
    cases = []
    def record(batch):
        cases.extend(batch)
        report = {'status': 'running', 'binary_sha256': binary, 'evidence_root': str(root), 'cases': cases}
        (root / 'progress.json').write_text(json.dumps(report, indent=2) + '\n')
        print('passed:', ', '.join(c['case'] for c in batch), flush=True)
    if selected in ['all', 'operations']:
        modes = os.environ.get('LUME_NETWORK_CHANGES_MODES', 'pipeline,durable-pipeline').split(',')
        for mode in modes: record([operations(root, mode)])
    if selected in ['all', 'worker']: record(worker_faults(root))
    if selected in ['all', 'interop']: record([interop(root)])
    if selected in ['all', 'guards']: record([guards(root)])
    from durable_changes_acceptance import coordinator_faults, pre_input_controls, oracle
    if selected in ['all', 'coordinator']:
        record(coordinator_faults(root, mode='durable-pipeline', workers=3, rpc_version=27,
                                 journal_check=journals, additional_rpc_versions=(26,)))
    if selected in ['all', 'pre-input']:
        record(pre_input_controls(root, mode='durable-pipeline', workers=3, rpc_version=27, journal_check=journals))
    if selected in ['all', 'oracle']:
        record([oracle(root, mode='durable-pipeline', workers=3, rpc_version=27, journal_check=journals, slots=4)])
    assert cases, selected
    assert sha(ROOT / 'target/debug/lume') == binary
    source = [p for directory in ['crates', 'scripts', 'web/lume-console/src', 'web/lume-console/tests']
              for p in (ROOT / directory).rglob('*') if p.is_file() and p.suffix in ['.rs', '.py', '.ts', '.tsx', '.toml']]
    report = {'status': 'passed', 'binary_sha256': binary, 'evidence_root': str(root), 'cases': cases,
              'source_sha256': {str(p.relative_to(ROOT)): sha(p) for p in sorted(source)}}
    (OUT / 'network-changes-acceptance.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps({'cases': len(cases), 'evidence_root': str(root)}))


if __name__ == '__main__':
    main()
