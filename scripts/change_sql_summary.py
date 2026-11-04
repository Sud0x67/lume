#!/usr/bin/env python3
"""Audit exact-build SQL, retained recovery artifacts, UI and legacy contracts."""
import collections
import datetime
import hashlib
import json
import os
import re
import urllib.request
from pathlib import Path
from change_task_acceptance import sha, physical, PHASES
ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'


def read(name):
    return json.loads((OUT / name).read_text())


def digest(value):
    return hashlib.sha256(json.dumps(value, separators=(',', ':'), ensure_ascii=False).encode()).hexdigest()


def audit(point, profile):
    envelope = json.loads(Path(point).read_text())
    assert envelope['version'] == 1
    assert hashlib.sha256(envelope['payload'].encode()).hexdigest() == envelope['sha256']
    d = json.loads(envelope['payload'])
    assert d['profile'] == profile
    base = digest([1, 'local_change_task', d['graph'], d['sink_root'], d['config']['timezone']])
    if profile == 'sql_change_task':
        assert d['version'] == 2 and d['submission']['plan']['wire_version'] == 9
        assert d['fingerprint'] == digest([2, 'sql_change_task', base, d['submission']])
    else:
        assert d['version'] == 1 and 'submission' not in d and d['fingerprint'] == base
    assert d['sources']['input_rows'] == sum(s['state']['offset'] for s in d['sources']['inputs'])
    for raw, rel, port in zip(d['sources']['inputs'], d['relation']['ports'], d['graph']['ports'], strict=True):
        assert raw['state']['offset'] == raw['delivered'] == rel['sequence'] == rel['tally']['added']
        assert raw['ended'] == rel['ended'] and rel['tally']['removed'] == 0 and raw['path'] == port['path']
    root = d['relation']['outputs'][d['graph']['root']]
    assert d['relation']['emitted'] == root['added'] + root['removed']
    if d['kind'] == 'final': assert all(s['ended'] for s in d['sources']['inputs'])
    refs = [d['relation']['ledger']] + [next(iter(op.values()))['state'] for op in d['relation']['operators'].values()]
    lineage = Path(point).parent.resolve()
    for ref in refs:
        path = Path(ref['path']).resolve()
        assert path.is_relative_to(lineage) and path.stat().st_size == ref['bytes'] and sha(path) == ref['sha256']
    epochs = [f['epoch'] for f in d['files']]
    assert epochs == sorted(set(epochs))
    for file in d['files']:
        assert Path(file['path']).parent == Path(d['sink_root']) and sha(file['path']) == file['sha256']
    return d


def idle(workers):
    assert all(w['active_tasks'] == w['reserved_bytes'] == w['queued_event_bytes'] == 0 for w in workers)


def main():
    binary = sha(ROOT / 'target/debug/lume')
    parent = read('change-task-summary.json')
    assert sha(OUT / 'lume-pre-change-sql') == parent['binary_sha256']
    names = ['change-sql-flink-acceptance.json', 'change-sql-acceptance.json', 'change-sql-process-acceptance.json',
             'change-sql-legacy-acceptance.json', 'change-sql-browser-acceptance.json', 'change-sql-cli-acceptance.json',
             'change-sql-regressions.json', 'change-sql-ui-regression.json']
    reports = {name: read(name) for name in names}
    assert all(r['status'] == 'passed' and r['binary_sha256'] == binary for r in reports.values())
    flink = reports[names[0]]
    assert len(flink['checks']) == 28 and {c['mode'] for c in flink['checks']} == {'streaming', 'batch'}
    proof = flink['reference_provenance']
    runner = ROOT / 'compatibility/flink-2.0-runner'
    assert proof['cases_sha256'] == sha(ROOT / 'compatibility/change-sql-cases.json')
    assert proof['runner_source_sha256'] == sha(runner / 'src/main/java/dev/lume/Reference.java')
    assert proof['runner_class_sha256'] == sha(runner / 'target/classes/dev/lume/Reference.class')
    assert proof['reference_sha256'] == sha(OUT / 'change-sql-oracle/reference.json')
    for p, h in proof['jars_sha256'].items(): assert sha(p) == h
    reference = read('change-sql-oracle/reference.json')
    assert reference['flink_version'] == '2.0.0' and len(reference['results']) == 28
    assert all(r['accepted'] for r in reference['results'])
    idle(flink['worker_evidence']['idle_workers'])
    process = reports['change-sql-process-acceptance.json']
    assert process['driver_sha256'] == sha(ROOT / 'target/debug/examples/change_sql_process')
    assert process['historical_binary_sha256'] == parent['binary_sha256']
    assert [c['phase'] for c in process['checks']] == list(PHASES)
    for check in process['checks']:
        assert sha(check['gate_decision']) == check['gate_sha256']
        cut = audit(check['gate_decision'], 'sql_change_task')
        assert cut == check['cut']
        final = audit(check['result']['latest'], 'sql_change_task')
        assert final['kind'] == 'final'
        files = check['result']['output_files']
        assert [f['path'] for f in final['files']] == files
        actual, count = physical(files)
        expected = collections.Counter({tuple(r['row']): r['count'] for r in check['expected_rows']})
        assert actual == expected and count == check['physical_changes'] == check['result']['changes']
        assert {p: sha(p) for p in files} == check['physical_files_sha256']
        assert {str(p) for p in Path(final['sink_root']).glob('part-*.json')} == set(files)
        assert not list(Path(final['sink_root']).glob('.lume-staging-*/.pending-*'))
        if check['phase'] in ('initial', 'inflight'):
            assert cut['id'] == 1 and cut['sources']['input_rows'] == 0
        else:
            assert check['prepared_paths_before_recovery'] == {'pending': check['phase'] != 'committed', 'published': check['phase'] == 'committed'}
        directory = Path(process['evidence_root']) / check['phase']
        for index in range(2): assert 'task completed:' in (directory / f'final-replay-{index}.log').read_text()
        if check['phase'] == 'final_decided':
            assert (directory / 'old-cli-rejection.log').read_text().strip()
            assert all(not Path(f['path']).exists() for s in final['sources']['inputs'] for f in s['state']['files'])
            assert (directory / 'current-cli-final.log').exists()
    api = reports['change-sql-acceptance.json']
    assert len(api['checks']) == 6
    local = api['checks'][0]
    assert len(local['old_worker_rejections']) == 9 and len(local['malformed']) == 4
    assert local['old_worker_deploy_rejection']['code'] == 'Validation'
    assert local['done']['state'] == 'succeeded' and local['stopped']['state'] == 'stopped'
    assert int(local['done']['metrics']['input_rows']) == 240
    assert local['recovery_progress'][-1]['state'] == 'succeeded'
    assert local['readiness_failure']['job']['state'] == 'failed' and local['readiness_failure']['operation']['state'] == 'failed'
    for check in api['checks']:
        idle(check['idle_workers'])
        if 'receipt' in check: assert check['receipt']['code'] == 'UnsupportedFeature' and not check['receipt']['job_ids']
    for job in [local['stopped'], local['done']]: audit(job['checkpoints'][-1]['location'], 'sql_change_task')
    legacy = reports['change-sql-legacy-acceptance.json']
    assert legacy['writer_sha256'] == parent['driver_sha256'] == sha(OUT / 'change-task-v1-driver')
    assert legacy['reader_sha256'] == sha(ROOT / 'target/debug/examples/change_task_process')
    assert sha(legacy['old_point']) == legacy['old_point_sha256']
    assert sha(legacy['current_final']) == legacy['current_final_sha256']
    audit(legacy['old_point'], 'local_change_task'); audit(legacy['current_final'], 'local_change_task')
    assert {p: sha(p) for p in legacy['result']['output_files']} == legacy['physical_files_sha256']
    browser = reports['change-sql-browser-acceptance.json']
    assert len(browser['jobs']) == 2 and all(j['state'] == 'stopped' and j['checkpoint_scope'] == 'sql_change_task' for j in browser['jobs'])
    for name, value in browser['screenshots_sha256'].items(): assert sha(OUT / name) == value
    idle(browser['worker_evidence']['idle_workers'])
    cli = reports['change-sql-cli-acceptance.json']
    assert len(cli['checks']) == 4 and {c['layout'] for c in cli['checks']} == {'offline', 'native-preview'}
    for check in cli['checks']:
        if 'job' in check:
            assert collections.Counter(map(tuple, check['job']['rows'])) == collections.Counter({(str(k), '25'): 1 for k in range(4)})
    ui = reports['change-sql-ui-regression.json']
    assert ui['passed'] == 12 and ui['specialized_skipped'] == 42
    assert ui['log_sha256'] == sha(OUT / 'change-sql-browser-regression.log')
    reg = reports['change-sql-regressions.json']
    assert [r['name'] for r in reg['reports']] == ['native', 'graph', 'sql', 'inner']
    for item in reg['reports']:
        p = OUT / f"change-sql-{item['name']}-regression.json"
        assert sha(p) == item['report_sha256'] and sha(OUT / item['original']) == item['historical_sha256']
    native = read('change-sql-native-regression.json'); assert len(native['checks']) == 6
    graph = read('change-sql-graph-regression.json')
    assert graph['flink_prefixes'] == 162 and graph['cross_backend_restored_prefixes'] == len(graph['checks']) == 324
    assert graph['driver_sha256'] == sha(ROOT / 'target/debug/examples/change_graph_oracle')
    inner = read('change-sql-inner-regression.json'); assert len(inner['checks']) == 15
    for check in inner['checks']: idle(check['idle_workers'])
    sql = read('change-sql-sql-regression.json'); assert sql['sql_cases'] == 12 and sql['join_aggregate_restore_cases'] == 3
    rust = (OUT / 'change-sql-rust.log').read_text()
    assert sum(map(int, re.findall(r'test result: ok\. (\d+) passed', rust))) == 361 and 'test result: FAILED' not in rust
    assert 'manual_savepoint_reports_one_attempt_id_through_decision_and_completion ... ok' in rust
    assert 'changed_active_input_rejects_restore_before_reporting_recovery_ready ... ok' in rust
    assert 'change_preview_retracts_the_exact_float_payload_before_equal_zero_fallbacks ... ok' in rust
    assert (OUT / 'change-sql-fmt.log').read_text() == ''
    assert (OUT / 'change-sql-architecture.log').read_text().count('passed') == 4
    for name in ['clippy','build','driver-build']: assert 'Finished' in (OUT / f'change-sql-{name}.log').read_text()
    assert 'built in' in (OUT / 'change-sql-frontend-build.log').read_text()
    for name, value in parent['source_sha256'].items():
        if name.endswith('Cargo.toml') or name == 'Cargo.lock': assert sha(ROOT / name) == value
    argv = ['./target/debug/lume','start','--local','--data-dir','.lume/change-sql-preview','--web-address','127.0.0.1:8131']
    matches = []
    for proc in Path('/proc').iterdir():
        if not proc.name.isdigit(): continue
        try:
            if (proc / 'cmdline').read_bytes().split(b'\0')[:-1] == [a.encode() for a in argv] and os.readlink(proc / 'cwd') == str(ROOT):
                assert sha(proc / 'exe') == binary
                matches.append({'pid': int(proc.name), 'argv': argv, 'cwd': str(ROOT),
                                'start_ticks': (proc / 'stat').read_text().rsplit(')',1)[1].split()[19], 'binary_sha256': binary})
        except (FileNotFoundError, ProcessLookupError, PermissionError): pass
    assert len(matches) == 1
    with urllib.request.urlopen('http://127.0.0.1:8131/api/v1/jobs', timeout=5) as response: preview_jobs = json.load(response)
    assert all(j['state'] in ['succeeded','stopped','failed','cancelled'] for j in preview_jobs['items'])
    preview = {'at': datetime.datetime.now(datetime.timezone.utc).isoformat(), 'binary_sha256': binary,
               'endpoint': 'http://127.0.0.1:8131', 'coordinator': matches[0], 'jobs': preview_jobs}
    (OUT / 'change-sql-preview-fleet.json').write_text(json.dumps(preview, indent=2) + '\n')
    artifact_roots = [Path(reports[name]['evidence_root']) for name in names if 'evidence_root' in reports[name]]
    artifacts = {str(p.relative_to(ROOT)): sha(p) for directory in artifact_roots for p in sorted(directory.rglob('*')) if p.is_file()}
    paths = sorted((ROOT / 'crates').rglob('*.rs')) + sorted((ROOT / 'crates').rglob('Cargo.toml')) + sorted((ROOT / 'docs').glob('*.md'))
    paths += sorted((ROOT / 'scripts').glob('*change_sql*.py'))
    paths += [ROOT / p for p in ['README.md','Cargo.toml','Cargo.lock','compatibility/features.json','compatibility/change-sql-cases.json','scripts/change_task_acceptance.py','scripts/check_architecture.py','examples/stream-outer-join.sql','examples/stream-outer-join-batch.sql']]
    frontend = sorted((ROOT / 'web/lume-console/src').rglob('*')) + sorted((ROOT / 'web/lume-console/dist').rglob('*')) + [ROOT / 'web/lume-console/tests/change-sql.spec.ts']
    result = {
        'at': datetime.datetime.now(datetime.timezone.utc).isoformat(), 'status': 'passed_scoped_local_change_sql_acceptance',
        'full_p0_p7_complete': False, 'local_outer_sql_available': True, 'remote_plan9_available': False,
        'binary_sha256': binary, 'sql_driver_sha256': process['driver_sha256'], 'parent_binary_sha256': parent['binary_sha256'],
        'rust_tests': 361, 'sql_tests': 6, 'flink_sql_checks': 28, 'real_sql_sigkill_scenarios': 6, 'final_replays': 12,
        'actual_native_v1_old_new_old': 'passed', 'old_worker_descriptor_guards': 9, 'old_worker_deploy_guard': 'passed',
        'unsupported_layout_guards': 5, 'browser': 'passed_desktop_mobile', 'browser_regression': {'passed':12,'specialized_skipped':42},
        'cli_checks': 4, 'fmt': 'passed', 'clippy': 'passed', 'architecture': 'passed',
        'regressions': {'native_sigkills':6,'flink_relation_prefixes':162,'restored_graphs':324,'sql_cases':12,'historical_worker_restores':3,'inner_process_scenarios':15},
        'recovery_seconds_observed': local['recovery_progress'][-1]['seconds'],
        'reports': {name: sha(OUT / name) for name in names + ['change-task-summary.json','change-sql-preview-fleet.json']},
        'source_sha256': {str(p.relative_to(ROOT)): sha(p) for p in paths},
        'frontend_sha256': {str(p.relative_to(ROOT)): sha(p) for p in frontend if p.is_file()},
        'retained_evidence_sha256': artifacts,
        'logs_sha256': {p.name: sha(p) for p in sorted(OUT.glob('change-sql-*.log')) if p.name != 'change-sql-summary.log'},
        'preview': preview,
        'remaining': ['new Worker/remote/pipeline admission and data/control integration',
                      'Kafka Source and transactional external changelog Sinks',
                      'long-running checkpoint retention, state/scratch reclamation and quotas',
                      'windows, shared producers, Upsert and state partitioning', 'full SQL/type/function surface and complete P0-P7'],
    }
    assert sha(ROOT / 'target/debug/lume') == binary
    (OUT / 'change-sql-summary.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    print('Local change SQL accepted: 361 Rust, 28 Flink checks, six SQL SIGKILLs, old native v1 replay, public operations, Console/CLI and legacy regressions; full P0-P7 pending')


if __name__ == '__main__': main()
