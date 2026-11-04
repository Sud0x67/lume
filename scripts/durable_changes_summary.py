#!/usr/bin/env python3
"""Audit Worker26, native journal v4, retained decisions and the live preview."""
import collections
import datetime
import hashlib
import json
from pathlib import Path
import re
import urllib.request

from change_sql_summary import audit, idle, digest
from change_sql_acceptance import expected
from change_task_acceptance import sha, physical

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'


def read(name):
    return json.loads((OUT / name).read_text())


def result(job, point=None):
    point = point or job['checkpoints'][-1]['location']
    cut = audit(point, 'sql_change_task')
    a, b = [p['state']['offset'] for p in cut['sources']['inputs']]
    files = [f['path'] for f in cut['files']]
    rows, changes = physical(files)
    assert rows == expected(a, b)
    assert collections.Counter(tuple(map(int, row)) for row in job['rows']) == rows
    assert int(job['metrics']['input_rows']) == a + b and int(job['metrics']['output_rows']) == changes
    if job['state'] != 'cancelled': assert job['output_files'] == files
    if Path(point) == max(Path(point).parent.glob('change-task-*.json')):
        assert set(map(str, Path(cut['sink_root']).glob('part-*.json'))) == set(files)
    return cut


def journal(path):
    encoded = json.loads(path.read_text())
    if path.name == 'sql-registry.json':
        registry = encoded['registry']
        want = digest([4, 'sql_change_task', registry]) if encoded['version'] == 4 else digest(registry)
        assert encoded['sha256'] == want
        if any(x['plan'].get('wire_version') == 9 for e in registry['entries'] for x in e['executions']):
            assert encoded['version'] == 4
    else:
        job, controls = encoded['job'], encoded['controls']
        if job['plan'].get('wire_version') == 9:
            assert encoded['version'] == 4 and job['layout'] == 'single_task'
            assert encoded['sha256'] == digest([4, 'sql_change_task', job, controls])
        elif encoded['version'] == 2:
            assert encoded['sha256'] == digest([job, controls])
        else:
            assert encoded['version'] == 3 and encoded['sha256'] == digest([3, job, controls])


def main():
    binary = sha(ROOT / 'target/debug/lume')
    parent = read('worker-changes-summary.json')
    assert parent['binary_sha256'] == sha(OUT / 'lume-pre-durable-changes')
    names = ['durable-changes-acceptance.json', 'durable-changes-browser-acceptance.json',
             'durable-changes-cli-acceptance.json', 'durable-changes-regressions.json']
    reports = {name: read(name) for name in names}
    assert all(r['status'] == 'passed' and r['binary_sha256'] == binary for r in reports.values())
    acceptance, browser, cli, regressions = [reports[name] for name in names]
    checks = {c['case']: c for c in acceptance['checks']}
    assert len(checks) == len(acceptance['checks']) == 17
    assert set(checks) == {'operations', 'coordinator-checkpoint', 'coordinator-savepoint', 'coordinator-stop',
                           'coordinator-cancel', 'pre-input-stop', 'pre-input-cancel', 'transaction-cut', 'first-job-cut',
                           'missing-restore-point', 'worker-decided', 'worker-committed', 'worker-checkpoint',
                           'oracle', 'guards', 'old-worker', 'changed-source'}
    for case in checks.values(): idle(case['idle_workers'])
    operation = checks['operations']
    result(operation['stopped']); result(operation['done'])
    assert operation['historical_native_reader']['binary_sha256'] == parent['binary_sha256']
    assert '/source-genesis/../' in operation['restore_alias']
    for file, h in operation['output_sha256'].items(): assert sha(file) == h
    for name in ['coordinator-checkpoint', 'coordinator-savepoint', 'coordinator-stop', 'coordinator-cancel']:
        case = checks[name]
        assert case['killed']['exe_sha256'] == binary
        audit(case['held_point']['location'], 'sql_change_task')
        result(case['done'], case['held_point']['location'] if name.endswith(('stop', 'cancel')) else None)
        if case['operation']: assert case['operation']['state'] == 'succeeded'
    for action in ['stop', 'cancel']:
        case = checks['pre-input-' + action]
        assert case['done']['metrics']['input_rows'] == case['done']['metrics']['output_rows'] == '0'
        assert case['operation']['state'] == 'succeeded' and case['killed']['exe_sha256'] == binary
        assert case['held_attempt']['event']['payload']['phase'] == 'Preparing'
        assert len(case['pinned_sources_sha256']) == 2
        for file, h in case['pinned_sources_sha256'].items(): assert sha(file) == h
        if action == 'stop': assert result(case['done'])['id'] == 2
    for phase in ['transaction-cut', 'first-job-cut']:
        case = checks[phase]
        assert case['killed']['exe_sha256'] == binary and case['ambiguous_submit_errors']
        assert 'version' in case['old_rejection'] and len(case['replay']['job_ids']) == 1
        result(case['done'])
    missing = checks['missing-restore-point']
    assert missing['failed']['state'] == missing['operation']['state'] == 'failed'
    assert 'reselection' in missing['failed']['error']['message']
    for file, h in missing['removed_decisions_sha256'].items():
        assert sha(file) == h
        audit(file, 'sql_change_task')
    for boundary in ['decided', 'committed', 'checkpoint']:
        case = checks['worker-' + boundary]
        assert case['killed']['exe_sha256'] == binary and case['done']['restart_count'] == 1
        audit(case['point']['location'], 'sql_change_task'); result(case['done'])
    oracle = checks['oracle']
    assert len(oracle['checks']) == 14
    proof = oracle['reference_provenance']
    assert proof['cases_sha256'] == sha(ROOT / 'compatibility/change-sql-cases.json')
    assert proof['reference_sha256'] == sha(OUT / 'change-sql-oracle/reference.json')
    runner = ROOT / 'compatibility/flink-2.0-runner'
    assert proof['runner_source_sha256'] == sha(runner / 'src/main/java/dev/lume/Reference.java')
    assert proof['runner_class_sha256'] == sha(runner / 'target/classes/dev/lume/Reference.class')
    for path, h in proof['jars_sha256'].items(): assert sha(path) == h
    assert len(checks['guards']['checks']) == 10 and checks['old-worker']['rejection']['code'] == 'UnsupportedFeature'
    readiness = checks['changed-source']
    assert readiness['failed']['state'] == readiness['operation']['state'] == 'failed'
    assert readiness['driver_sha256'] == sha(ROOT / 'target/debug/examples/change_sql_process')
    assert not any(e['kind'] == 'restored' for e in readiness['events'])
    cut = audit(readiness['gate']['location'], 'sql_change_task')
    assert sha(cut['prepared']['published']) == readiness['published_sha256']
    assert len(browser['jobs']) == 2
    for job in browser['jobs']:
        assert job['state'] == 'stopped' and len(job['placements']) == 1
        result(job)
    restart = browser['restart']
    assert restart['killed']['exe_sha256'] == binary and restart['new_instance_id'] != restart['request']['origin']
    idle(browser['worker_evidence']['idle_workers'])
    for name, h in browser['screenshots_sha256'].items(): assert sha(OUT / name) == h
    assert len(cli['checks']) == 4 and cli['endpoint'] == 'http://127.0.0.1:8151'
    assert [r['name'] for r in regressions['reports']] == ['whole', 'local', 'legacy', 'native', 'graph', 'sql', 'inner', 'controls', 'sql-journal']
    for item in regressions['reports']:
        assert item['runner_binary_sha256'] == binary and sha(item['report']) == item['report_sha256']
        assert sha(item['log']) == item['log_sha256'] and sha(OUT / item['original']) == item['historical_sha256']
    assert len(read('durable-changes-whole-regression.json')['checks']) == 12
    assert len(read('durable-changes-local-regression.json')['checks']) == 4
    assert len(read('durable-changes-native-regression.json')['checks']) == 6
    graph = read('durable-changes-graph-regression.json')
    assert graph['flink_prefixes'] == 162 and graph['cross_backend_restored_prefixes'] == 324
    assert graph['driver_sha256'] == sha(ROOT / 'target/debug/examples/change_graph_oracle')
    assert len(read('durable-changes-inner-regression.json')['checks']) == 15
    assert regressions['ui']['passed'] == 12 and regressions['ui']['specialized_skipped'] == 42
    assert sha(regressions['ui']['log']) == regressions['ui']['log_sha256']
    rust = (OUT / 'durable-changes-rust.log').read_text()
    assert sum(map(int, re.findall(r'test result: ok\. (\d+) passed', rust))) == 367 and 'test result: FAILED' not in rust
    for label in ['change_sql_journal_is_v4_and_rejects_checksum_valid_legacy_versions',
                  'plan9_sql_transaction_requires_v4_even_before_job_publication',
                  'durable_change_attempt_ack_is_fallible_and_legacy_attempts_remain_notifications']:
        assert label + ' ... ok' in rust
    assert (OUT / 'durable-changes-fmt.log').read_text() == ''
    assert (OUT / 'durable-changes-architecture.log').read_text().count('passed') == 4
    for name in ['clippy', 'build']: assert 'Finished' in (OUT / f'durable-changes-{name}.log').read_text()
    assert 'built in' in (OUT / 'durable-changes-web-build.log').read_text()
    fleet = read('durable-changes-preview-fleet.json')
    assert fleet['binary_sha256'] == binary
    for process in fleet['processes']:
        proc = Path('/proc') / str(process['pid'])
        assert proc.joinpath('cmdline').read_bytes().split(b'\0')[:-1] == [a.encode() for a in process['argv']]
        assert proc.joinpath('cwd').resolve() == ROOT and sha(proc / 'exe') == binary == process['exe_sha256']
        assert proc.joinpath('stat').read_text().split(') ', 1)[1].split()[19] == process['start_ticks']
    for worker in fleet['workers']:
        with urllib.request.urlopen(worker['endpoint'] + '/rpc/v1/info') as response: info = json.load(response)
        assert info['instance_id'] == worker['info']['instance_id']; idle([info])
    roots = [Path(acceptance['evidence_root']), Path(browser['evidence_root']), ROOT / '.lume/durable-changes-preview/checkpoints']
    decisions, journals = [], []
    for root in roots:
        for path in root.rglob('change-task-*.json'):
            audit(str(path), 'sql_change_task'); decisions.append(path)
        for pattern in ['durable-job.json', 'sql-registry.json']:
            for path in root.rglob(pattern): journal(path); journals.append(path)
    source_paths = [ROOT / 'Cargo.toml', ROOT / 'Cargo.lock', ROOT / 'compatibility/features.json']
    for directory, pattern in [('crates', '*.rs'), ('crates', 'Cargo.toml'), ('docs', '*.md'), ('scripts', '*.py'),
                               ('web/lume-console/src', '*.ts*'), ('web/lume-console/tests', '*.ts')]:
        source_paths.extend((ROOT / directory).rglob(pattern))
    summary = {
        'status': 'passed', 'scope': 'Worker26 whole-plan Plan9 durable Coordinator/SQL/control lifecycle',
        'full_p0_p7_complete': False, 'binary_sha256': binary,
        'accepted_at': datetime.datetime.now(datetime.timezone.utc).isoformat(),
        'parent_summary_sha256': sha(OUT / 'worker-changes-summary.json'),
        'reports_sha256': {name: sha(OUT / name) for name in names},
        'retained_decisions_sha256': {str(p): sha(p) for p in decisions},
        'retained_journals_sha256': {str(p): sha(p) for p in journals},
        'preview_fleet_sha256': sha(OUT / 'durable-changes-preview-fleet.json'),
        'gates_sha256': {p.name: sha(p) for p in OUT.glob('durable-changes-*.log')},
        'source_sha256': {str(p.relative_to(ROOT)): sha(p) for p in sorted(set(source_paths))},
        'remaining': ['Plan9 RowOp pipeline and multi-partition state', 'Kafka and external change Sinks',
                      'windows, shared producers and Upsert', 'retention, reclamation and full history',
                      'HA and the remaining P0-P7 requirements'],
    }
    (OUT / 'durable-changes-summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    print('Worker26 exact-build acceptance audited:', len(decisions), 'decisions,', len(journals), 'journals; full P0-P7 incomplete', flush=True)


if __name__ == '__main__':
    main()
