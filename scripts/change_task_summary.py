#!/usr/bin/env python3
"""Audit retained native-task evidence, current build and unchanged public contracts."""
import collections
import datetime
import hashlib
import json
import os
import re
import urllib.request
from pathlib import Path
from change_task_acceptance import PHASES, physical, scalar

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def read(name):
    return json.loads((OUT / name).read_text())


def decision(path):
    envelope = json.loads(Path(path).read_text())
    assert envelope['version'] == 1
    assert hashlib.sha256(envelope['payload'].encode()).hexdigest() == envelope['sha256']
    value = json.loads(envelope['payload'])
    assert value['version'] == 1 and value['profile'] == 'local_change_task'
    return value


def idle(workers):
    assert all(w['active_tasks'] == w['reserved_bytes'] == w['queued_event_bytes'] == 0
               for w in workers)


def main():
    binary = sha(ROOT / 'target/debug/lume')
    driver = sha(ROOT / 'target/debug/examples/change_task_process')
    parent = read('change-graph-summary.json')
    assert sha(OUT / 'lume-pre-change-task') == parent['binary_sha256']
    report = read('change-task-acceptance.json')
    assert report['status'] == 'passed'
    assert report['main_binary_sha256'] == binary and report['driver_sha256'] == driver
    assert [c['phase'] for c in report['checks']] == list(PHASES)
    evidence = Path(report['evidence_root']).resolve()
    assert evidence.parent == OUT and evidence.is_dir()
    artifacts = {}
    for check in report['checks']:
        point = Path(check['gate_decision'])
        assert point.is_relative_to(evidence) and sha(point) == check['gate_decision_sha256']
        cut = decision(point)
        assert cut['sources'] == check['raw_cut'] and cut['relation'] == check['relation_cut']
        for raw, relation in zip(cut['sources']['inputs'], cut['relation']['ports'], strict=True):
            assert raw['state']['offset'] == raw['delivered'] == relation['sequence']
            assert raw['ended'] == relation['ended']
        result = check['result']
        final = decision(result['latest'])
        assert final['kind'] == 'final' and all(c['ended'] for c in final['sources']['inputs'])
        assert [f['path'] for f in final['files']] == result['output_files']
        assert [f['epoch'] for f in final['files']] == sorted({f['epoch'] for f in final['files']})
        assert final['sources']['input_rows'] == result['input_rows']
        assert final['relation']['emitted'] == result['changes']
        assert {str(p) for p in Path(final['sink_root']).glob('part-*.json')} == set(result['output_files'])
        for stage in Path(final['sink_root']).glob('.lume-staging-*'):
            assert not list(stage.glob('.pending-*'))
        actual, count = physical(result['output_files'])
        expected = collections.Counter({tuple(r['row']): r['count'] for r in check['expected_materialized']})
        preview = collections.Counter(tuple(map(scalar, row)) for row in result['rows'])
        assert actual == expected == preview and count == check['physical_changes'] == result['changes']
        assert {p: sha(p) for p in result['output_files']} == check['physical_files_sha256']
        if check['phase'] == 'initial':
            for source in final['sources']['inputs']:
                assert all(not f['path'].endswith('later.json') for f in source['state']['files'])
        if check['phase'] == 'final_decided':
            assert [r['client'] for r in check['legacy_cli_rejections']] == ['current', 'historical']
            for rejection in check['legacy_cli_rejections']:
                assert rejection['returncode'] != 0 and sha(rejection['log']) == rejection['log_sha256']
                assert rejection['binary_sha256'] == (binary if rejection['client'] == 'current' else parent['binary_sha256'])
            assert all(not Path(f['path']).exists() for s in final['sources']['inputs'] for f in s['state']['files'])
        assert sha(check['run_log']) == check['run_log_sha256']
        assert sha(check['restore_log']) == check['restore_log_sha256']
        for index in range(2):
            assert 'task completed:' in (evidence / check['phase'] / f'final-replay-{index}.log').read_text()
        history = sorted(Path(result['latest']).parent.glob('change-task-*.json'))
        previous = None
        for index, path in enumerate(history, start=1):
            current = decision(path)
            assert current['id'] == index and current['fingerprint'] == final['fingerprint']
            assert current['sources']['input_rows'] <= final['sources']['input_rows']
            refs = [current['relation']['ledger']] + [next(iter(s.values()))['state']
                                                     for s in current['relation']['operators'].values()]
            for ref in refs:
                state_path = Path(ref['path'])
                assert state_path.is_relative_to(evidence)
                assert state_path.stat().st_size == ref['bytes'] and sha(state_path) == ref['sha256']
            if previous is not None:
                assert current['files'][:len(previous['files'])] == previous['files']
            previous = current
        assert previous == final
    for path in sorted(evidence.rglob('*')):
        if path.is_file():
            artifacts[str(path.relative_to(ROOT))] = sha(path)
    regressions = read('change-task-regressions.json')
    assert regressions['status'] == 'passed' and regressions['binary_sha256'] == binary
    assert [r['name'] for r in regressions['reports']] == ['graph', 'sql', 'inner']
    for item in regressions['reports']:
        assert sha(OUT / f"change-task-{item['name']}-regression.json") == item['report_sha256']
        assert sha(OUT / item['original']) == item['historical_sha256']
    graph = read('change-task-graph-regression.json')
    assert graph['driver_sha256'] == sha(ROOT / 'target/debug/examples/change_graph_oracle')
    assert graph['main_binary_sha256'] == binary and graph['flink_prefixes'] == 162
    assert graph['cross_backend_restored_prefixes'] == len(graph['checks']) == 324
    proof = graph['reference_provenance']
    assert proof['source_sha256'] == sha(ROOT / 'compatibility/change-graph-cases.json')
    assert proof['reference_sha256'] == sha(OUT / 'change-graph-oracle/reference.json')
    for path, digest in {**proof['fixtures_sha256'], **proof['jars_sha256']}.items():
        assert sha(path) == digest
    sql = read('change-task-sql-regression.json')
    assert sql['binary_sha256'] == binary and sql['sql_cases'] == 12
    assert sql['join_aggregate_restore_cases'] == 3
    for check in sql['checks']:
        if 'worker_evidence' in check:
            idle(check['worker_evidence']['idle_workers'])
    inner = read('change-task-inner-regression.json')
    assert inner['binary_sha256'] == binary and len(inner['checks']) == 15
    for check in inner['checks']:
        idle(check['idle_workers'])
    rust = (OUT / 'change-task-rust.log').read_text()
    assert sum(map(int, re.findall(r'test result: ok\. (\d+) passed', rust))) == 354
    assert 'test result: FAILED' not in rust and '10 passed; 0 failed' in rust
    red = (OUT / 'change-task-redirect-before-fix.log').read_text()
    assert 'redirected_staging_is_rejected_before_removing_any_pending_alias ... FAILED' in red
    assert 'No such file or directory' in red
    assert 'redirected_staging_is_rejected_before_removing_any_pending_alias ... ok' in rust
    assert 'unbounded_datagen_sources_resume_from_their_actual_positions_without_eof ... ok' in rust
    assert (OUT / 'change-task-fmt.log').read_text() == ''
    for name in ('clippy', 'build', 'driver-build'):
        assert 'Finished' in (OUT / f'change-task-{name}.log').read_text()
    assert (OUT / 'change-task-architecture.log').read_text().count('passed') == 4
    allowed = {
        'crates/lume-core/src/change_graph.rs', 'crates/lume-engine/src/change_graph.rs',
        'crates/lume-engine/src/lib.rs', 'crates/lume-engine/src/sink.rs',
        'crates/lume-engine/src/stream_state.rs',
    }
    for name, digest in parent['source_sha256'].items():
        if (name.endswith(('.rs', 'Cargo.toml')) or name == 'Cargo.lock') and name not in allowed:
            assert sha(ROOT / name) == digest, ('unplanned change', name)
    for name, digest in parent['frontend_sha256'].items():
        assert sha(ROOT / name) == digest
    fleet = read('current-preview-fleet.json')
    assert fleet['binary_sha256'] == parent['existing_sql_previews']['binary_sha256']
    live = []
    for group in ('workers', 'coordinators'):
        for entry in fleet[group]:
            proc = Path('/proc') / str(entry['pid'])
            assert sha(proc / 'exe') == fleet['binary_sha256']
            assert os.readlink(proc / 'cwd') == entry['cwd']
            assert (proc / 'cmdline').read_bytes().split(b'\0')[:-1] == [a.encode() for a in entry['argv']]
            assert (proc / 'stat').read_text().rsplit(')', 1)[1].split()[19] == entry['start_ticks']
            route = '/rpc/v1/info' if group == 'workers' else '/api/v1/jobs'
            with urllib.request.urlopen(f"http://127.0.0.1:{entry['port']}{route}", timeout=5) as response:
                view = json.load(response)
            if group == 'workers':
                idle([view])
            else:
                assert all(j['state'] in ('succeeded', 'stopped', 'failed', 'cancelled') for j in view['items'])
            live.append({'pid': entry['pid'], 'port': entry['port'], 'binary_sha256': fleet['binary_sha256']})
    paths = sorted((ROOT / 'crates').rglob('*.rs')) + sorted((ROOT / 'crates').rglob('Cargo.toml'))
    paths += sorted((ROOT / 'docs').glob('*.md'))
    paths += [ROOT / p for p in ('README.md', 'Cargo.toml', 'Cargo.lock', 'compatibility/features.json',
                                'scripts/change_task_acceptance.py', 'scripts/change_task_regressions.py',
                                'scripts/change_task_summary.py', 'scripts/check_architecture.py')]
    reports = ('change-task-acceptance.json', 'change-task-regressions.json',
               'change-task-graph-regression.json', 'change-task-sql-regression.json',
               'change-task-inner-regression.json', 'change-graph-summary.json')
    result = {
        'at': datetime.datetime.now(datetime.timezone.utc).isoformat(),
        'status': 'passed_scoped_local_change_task_acceptance', 'full_p0_p7_complete': False,
        'local_change_task_api_available': True, 'outer_sql_available': False,
        'distributed_rowop_tasks_available': False, 'binary_sha256': binary, 'driver_sha256': driver,
        'parent_binary_sha256': parent['binary_sha256'], 'rust_tests': 354, 'task_tests': 10,
        'real_sigkill_scenarios': 6, 'final_replays': 12, 'staging_redirect_red_green': 'passed', 'unbounded_source_stop_restore_runs': 3,
        'regressions': {'flink_relation_prefixes': 162, 'graph_restores': 324,
                        'sql_cases': 12, 'historical_worker_restores': 3, 'inner_process_scenarios': 15},
        'fmt': 'passed', 'clippy': 'passed', 'architecture': 'passed',
        'reports': {name: sha(OUT / name) for name in reports},
        'source_sha256': {str(path.relative_to(ROOT)): sha(path) for path in paths},
        'frontend_sha256': parent['frontend_sha256'], 'retained_evidence_sha256': artifacts,
        'logs_sha256': {p.name: sha(p) for p in sorted(OUT.glob('change-task-*.log'))
                        if p.name != 'change-task-summary.log'},
        'existing_sql_previews': {'binary_sha256': fleet['binary_sha256'],
                                  'new_task_build_deployed': False, 'processes': live},
        'remaining': ['public streaming outer-Join SQL planning and Plan/Worker/CPF admission',
                      'Arrow RowOp transport and distributed task integration',
                      'Kafka Source/transactional Sink task binding and Console acceptance',
                      'checkpoint retention, state/scratch reclamation and long-running quotas',
                      'shared producer fanout, Upsert normalization, state partitioning and full P0-P7'],
    }
    assert sha(ROOT / 'target/debug/lume') == binary
    (OUT / 'change-task-summary.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    print('Local task accepted: 354 Rust, six real SIGKILLs, 12 Final replays, retained physical evidence; public SQL/Worker integration pending')


if __name__ == '__main__':
    main()
