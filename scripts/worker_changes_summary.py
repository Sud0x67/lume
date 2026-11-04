#!/usr/bin/env python3
"""Audit the exact Worker25 build and retained local acceptance evidence."""
import collections
import datetime
import hashlib
import json
import re
import urllib.request
from pathlib import Path

from change_sql_summary import audit, idle
from change_sql_acceptance import expected
from change_task_acceptance import sha, physical

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'


def read(name):
    return json.loads((OUT / name).read_text())


def verify(job):
    point = job['checkpoints'][-1]['location']
    cut = audit(point, 'sql_change_task')
    a, b = [source['state']['offset'] for source in cut['sources']['inputs']]
    actual, count = physical(job['output_files'])
    assert actual == expected(a, b) and count == int(job['metrics']['output_rows'])
    assert collections.Counter(tuple(map(int, r)) for r in job['rows']) == actual
    assert int(job['metrics']['input_rows']) == a + b
    assert [f['path'] for f in cut['files']] == job['output_files']
    # Earlier Stop views describe an immutable prefix of a resumed lineage.
    if Path(point) == max(Path(point).parent.glob('change-task-*.json')):
        assert set(map(str, Path(cut['sink_root']).glob('part-*.json'))) == set(job['output_files'])
        assert not list(Path(cut['sink_root']).glob('.lume-staging-*/.pending-*'))
    return cut


def main():
    binary = sha(ROOT / 'target/debug/lume')
    parent = read('change-sql-summary.json')
    assert sha(OUT / 'lume-pre-worker-changes') == parent['binary_sha256']
    names = ['worker-changes-acceptance.json', 'worker-changes-browser-acceptance.json',
             'worker-changes-cli-acceptance.json', 'worker-changes-regressions.json']
    reports = {name: read(name) for name in names}
    assert all(r['status'] == 'passed' and r['binary_sha256'] == binary for r in reports.values())
    main_report = reports[names[0]]
    cases = {c['case']: c for c in main_report['checks']}
    assert len(cases) == len(main_report['checks']) == 13
    assert set(cases) == {'operations', 'oracle', 'sigkill-decided', 'sigkill-committed',
                          'sigkill-checkpoint', 'source-readiness', 'mixed', 'pipeline',
                          'durable', 'durable-pipeline', 'blocking', 'upgrade', 'downgrade'}
    for case in cases.values():
        idle(case['idle_workers'])
    operations = cases['operations']
    assert len(operations['guards']) == 19 and len(operations['callback_rejections']) == 2
    assert len(operations['dropped_replies']) == 6 and len(operations['replays']) == 2
    for case in operations['callback_rejections']:
        assert case['gate'] in ['checkpoint', 'restored']
        assert any(e['event']['type'] == case['gate'] for e in case['events'])
        assert not any(e['event']['type'] in ['changes', 'finished'] for e in case['events'])
        assert case['events'][-1]['event']['payload']['message'] == 'rejected-' + case['gate']
    for job in [operations['stopped'], operations['done'], *operations['replays']]:
        verify(job)
        audit(job['checkpoints'][-1]['location'], 'sql_change_task')
    assert operations['done']['metrics']['input_rows'] == '240'
    for name, value in operations['sha256'].items():
        assert sha(name) == value
    oracle = cases['oracle']
    assert len(oracle['checks']) == 28
    proof = oracle['reference_provenance']
    assert proof['cases_sha256'] == sha(ROOT / 'compatibility/change-sql-cases.json')
    runner = ROOT / 'compatibility/flink-2.0-runner'
    assert proof['runner_source_sha256'] == sha(runner / 'src/main/java/dev/lume/Reference.java')
    assert proof['runner_class_sha256'] == sha(runner / 'target/classes/dev/lume/Reference.class')
    assert proof['reference_sha256'] == sha(OUT / 'change-sql-oracle/reference.json')
    for path, digest in proof['jars_sha256'].items():
        assert sha(path) == digest
    reference = read('change-sql-oracle/reference.json')
    assert reference['flink_version'] == '2.0.0' and len(reference['results']) == 28
    assert all(c['accepted'] for c in reference['results'])
    for gate in ['decided', 'committed', 'checkpoint']:
        case = cases['sigkill-' + gate]
        assert case['killed']['exe_sha256'] == binary and case['killed']['start_ticks']
        assert case['done']['restart_count'] == 1
        assert case['done']['placements'][0]['process_id'] != case['killed']['pid']
        audit(case['point']['location'], 'sql_change_task')
        verify(case['done'])
    failure = cases['source-readiness']
    assert failure['failed']['state'] == failure['operation']['state'] == 'failed'
    assert failure['failed']['error']['code'] == 'Validation'
    assert failure['driver_sha256'] == sha(ROOT / 'target/debug/examples/change_sql_process')
    assert not any(e['kind'] == 'restored' for e in failure['events'])
    assert cases['mixed']['old_binary_sha256'] == parent['binary_sha256']
    assert cases['mixed']['legacy']['rows'] == cases['mixed']['replayed_legacy']['rows']
    assert cases['upgrade']['killed']['exe_sha256'] == parent['binary_sha256']
    assert cases['upgrade']['done']['restart_count'] == 1
    assert cases['downgrade']['killed']['exe_sha256'] == binary
    assert cases['downgrade']['done']['error']['code'] == 'UnsupportedFeature'
    for name in ['pipeline', 'durable', 'durable-pipeline', 'blocking']:
        assert cases[name]['receipt']['code'] == 'UnsupportedFeature' and not cases[name]['requests']
    browser = reports[names[1]]
    assert len(browser['jobs']) == 2
    for job in browser['jobs']:
        assert job['state'] == 'stopped' and len(job['placements']) == 1
        verify(job)
    idle(browser['worker_evidence']['idle_workers'])
    for path, digest in browser['screenshots_sha256'].items():
        assert sha(OUT / path) == digest
    cli = reports[names[2]]
    assert len(cli['checks']) == 4 and cli['endpoint'] == 'http://127.0.0.1:8141'
    for check in cli['checks']:
        if 'job' in check:
            assert collections.Counter(map(tuple, check['job']['rows'])) == collections.Counter({(str(k), '25'): 1 for k in range(4)})
    regression = reports[names[3]]
    assert [r['name'] for r in regression['reports']] == ['local', 'legacy', 'native', 'graph', 'sql', 'inner']
    for item in regression['reports']:
        assert sha(item['report']) == item['report_sha256'] and sha(item['log']) == item['log_sha256']
        assert sha(OUT / item['original']) == item['historical_sha256']
    local = read('worker-changes-local-regression.json')
    assert len(local['checks']) == 5 and local['checks'][0]['readiness_failure']['operation']['state'] == 'failed'
    legacy = read('worker-changes-legacy-regression.json')
    assert legacy['writer_sha256'] == sha(OUT / 'change-task-v1-driver')
    assert legacy['reader_sha256'] == sha(ROOT / 'target/debug/examples/change_task_process')
    audit(legacy['old_point'], 'local_change_task')
    audit(legacy['current_final'], 'local_change_task')
    native = read('worker-changes-native-regression.json')
    assert len(native['checks']) == 6
    assert native['driver_sha256'] == sha(ROOT / 'target/debug/examples/change_task_process')
    graph = read('worker-changes-graph-regression.json')
    assert graph['flink_prefixes'] == 162 and graph['cross_backend_restored_prefixes'] == len(graph['checks']) == 324
    assert graph['driver_sha256'] == sha(ROOT / 'target/debug/examples/change_graph_oracle')
    sql = read('worker-changes-sql-regression.json')
    assert sql['sql_cases'] == 12 and sql['join_aggregate_restore_cases'] == 3
    inner = read('worker-changes-inner-regression.json')
    assert len(inner['checks']) == 15
    for c in inner['checks']:
        idle(c['idle_workers'])
    assert regression['ui']['passed'] == 12 and regression['ui']['specialized_skipped'] == 42
    assert sha(regression['ui']['log']) == regression['ui']['log_sha256']
    rust = (OUT / 'worker-changes-rust.log').read_text()
    assert sum(map(int, re.findall(r'test result: ok\. (\d+) passed', rust))) == 362
    assert 'test result: FAILED' not in rust
    assert 'change_task_report_and_readiness_propagate_callback_rejection ... ok' in rust
    assert (OUT / 'worker-changes-fmt.log').read_text() == ''
    assert (OUT / 'worker-changes-architecture.log').read_text().count('passed') == 4
    for name in ['clippy', 'build']:
        assert 'Finished' in (OUT / f'worker-changes-{name}.log').read_text()
    assert 'built in' in (OUT / 'worker-changes-web-build.log').read_text()
    fleet = read('worker-changes-preview-fleet.json')
    assert fleet['binary_sha256'] == binary
    for p in fleet['processes']:
        proc = Path('/proc') / str(p['pid'])
        assert proc.joinpath('cmdline').read_bytes().split(b'\0')[:-1] == [a.encode() for a in p['argv']]
        assert proc.joinpath('cwd').resolve() == ROOT
        assert proc.joinpath('stat').read_text().split(') ', 1)[1].split()[19] == p['start_ticks']
        assert sha(proc / 'exe') == binary == p['exe_sha256']
    for worker in fleet['workers']:
        with urllib.request.urlopen(worker['endpoint'] + '/rpc/v1/info', timeout=10) as response:
            info = json.load(response)
        assert info['instance_id'] == worker['info']['instance_id']
        idle([info])
    # Audit retained decisions and immutable state/log references, not report flags alone.
    roots = [Path(main_report['evidence_root']), Path(browser['evidence_root'])]
    decisions = []
    for root in roots:
        for path in root.rglob('change-task-*.json'):
            audit(str(path), 'sql_change_task')
            decisions.append(path)
    assert decisions
    source_paths = [ROOT / 'Cargo.toml', ROOT / 'Cargo.lock', ROOT / 'compatibility/features.json']
    source_paths.extend((ROOT / 'crates').rglob('Cargo.toml'))
    for folder, pattern in [('crates', '*.rs'), ('docs', '*.md'), ('scripts', '*.py'), ('web/lume-console/src', '*.ts*'), ('web/lume-console/tests', '*.ts')]:
        source_paths.extend((ROOT / folder).rglob(pattern))
    result = {
        'status': 'passed', 'scope': 'Worker25 whole-plan Plan9 SQL and shared-path regressions',
        'full_p0_p7_complete': False, 'binary_sha256': binary,
        'accepted_at': datetime.datetime.now(datetime.timezone.utc).isoformat(),
        'parent_summary_sha256': sha(OUT / 'change-sql-summary.json'),
        'reports_sha256': {name: sha(OUT / name) for name in names},
        'gates_sha256': {p.name: sha(p) for p in OUT.glob('worker-changes-*.log') if p.is_file()},
        'source_sha256': {str(p.relative_to(ROOT)): sha(p) for p in sorted(set(source_paths))},
        'retained_decisions_sha256': {str(p): sha(p) for p in decisions},
        'preview_fleet_sha256': sha(OUT / 'worker-changes-preview-fleet.json'),
        'observation_limits': {
            'concurrent_disk_test_sql_progress_timeout_evidence': str(OUT / 'worker-changes-6osszef3'),
            'concurrent_disk_test_browser_timeout_evidence': str(OUT / 'worker-changes-browser-795x9srl'),
            'isolated_same_build_passed_without_input_or_timeout_reduction': True,
            'performance_root_cause_or_slo_proven': False,
        },
        'remaining': ['Plan9 pipeline and durable Coordinator journal', 'RowOp data transport and sharding',
                      'Kafka and external change Sinks', 'windows, shared producers and Upsert',
                      'retention, reclamation and the remaining P0-P7 requirements'],
    }
    (OUT / 'worker-changes-summary.json').write_text(json.dumps(result, indent=2) + '\n')
    print('Worker25 exact-build acceptance audited;', len(decisions), 'retained decisions; full P0-P7 remains incomplete', flush=True)


if __name__ == '__main__':
    main()
