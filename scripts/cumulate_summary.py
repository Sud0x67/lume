#!/usr/bin/env python3
"""Bind completed CUMULATE evidence to the current binary and idle preview fleet.

Run the acceptance scripts first. This verifies and inventories their evidence;
it does not replace execution, generate passing tests or complete the full goal.
"""
import collections
import datetime
import hashlib
import json
import pathlib
import re
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'


def sha(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def read(name):
    return json.loads((OUT / name).read_text())


def idle(workers):
    assert all(w['active_tasks'] == w['reserved_bytes'] == w['queued_event_bytes'] == 0 for w in workers)


def get(port, path):
    with urllib.request.urlopen(f'http://127.0.0.1:{port}{path}', timeout=5) as response:
        return json.load(response)


def main():
    binary = sha(ROOT / 'target/debug/lume')
    native = read('cumulate-acceptance.json')
    assert native['status'] == 'passed' and native['binary_sha256'] == binary
    assert len(native['checks']) == 14
    for check in native['checks']:
        idle(check['idle_workers'])
        if 'physical' in check:
            assert check['physical']['physical_rows'] == (720 if check['case'] == 'batch-coordinator-shared' else 360)
    cases = collections.Counter(c['case'] for c in native['checks'])
    assert sum(n for c, n in cases.items() if c.startswith('worker-sigkill-')) == 2
    assert sum(n for c, n in cases.items() if c.startswith('coordinator-unreported-decision-')) == 2
    assert sum(n for c, n in cases.items() if c.startswith('batch-coordinator-')) == 3

    provenance = read('flink-cumulate-reference-provenance.json')
    assert provenance['reference_sha256'] == sha(OUT / 'flink-cumulate-reference.json')
    assert provenance['cases_sha256'] == sha(ROOT / 'compatibility/cumulate-cases.json')
    assert provenance['resolved_sha256'] == sha(OUT / 'flink-cumulate-resolved-cases.json')
    for group in ['fixture_sha256', 'jars_sha256']:
        for path, digest in provenance[group].items():
            assert sha(path) == digest, path
    runner = ROOT / 'compatibility/flink-2.0-runner'
    assert provenance['runner_source_sha256'] == sha(runner / 'src/main/java/dev/lume/Reference.java')
    assert provenance['runner_class_sha256'] == sha(runner / 'target/classes/dev/lume/Reference.class')
    oracle, results = {}, collections.Counter()
    for layout, count in [('local', 68), ('whole', 68), ('pipeline', 66), ('durable', 66), ('durable-pipeline', 66), ('blocking', 35), ('fanout', 35)]:
        name = f'flink-cumulate-{layout}-acceptance.json'
        report = read(name)
        assert report['status'] == 'passed' and report['binary_sha256'] == binary
        assert report['reference_provenance'] == provenance and len(report['checks']) == count
        idle(report['worker_evidence']['idle_workers'])
        results.update(c['result'] for c in report['checks'])
        oracle[layout] = {'checks': count, 'report': name, 'sha256': sha(OUT / name)}
    assert sum(results.values()) == 404
    assert results['equivalent positional oracle matches; named reference planner failure'] == 12

    kafka = read('kafka-cumulate-acceptance.json')
    assert kafka['status'] == 'passed' and kafka['binary_sha256'] == binary and len(kafka['checks']) == 20
    assert sum('real v19 CUMULATE Kafka (' in c for c in kafka['checks']) == 5
    assert any('exactly 33 expected window rows' in c for c in kafka['checks'])
    assert any('exactly 34 expected window rows' in c for c in kafka['checks'])

    rust = (OUT / 'cumulate-rust.log').read_text()
    rust_count = sum(int(n) for n in re.findall(r'test result: ok\. (\d+) passed', rust))
    assert rust_count == 268 and 'test result: FAILED' not in rust
    assert 'Finished' in (OUT / 'cumulate-clippy.log').read_text()
    assert (OUT / 'cumulate-fmt.log').exists() and (OUT / 'cumulate-fmt.log').read_text() == ''
    assert 'Cluster modules passed' in (OUT / 'cumulate-architecture.log').read_text()
    assert 'built in' in (OUT / 'cumulate-frontend.log').read_text()
    assert '1 passed' in (OUT / 'cumulate-browser.log').read_text()
    regular = (OUT / 'cumulate-regular-browser.log').read_text()
    assert '12 passed' in regular and '35 skipped' in regular

    regression = {}
    for name, count in [('local-acceptance.json', 9), ('pipeline-acceptance.json', 11), ('barrier-acceptance.json', 6), ('coordinator-acceptance.json', 18), ('sql-journal-acceptance.json', 12), ('batch-coordinator-acceptance.json', 9)]:
        report = read(name)
        assert report['status'] == 'passed' and len(report['checks']) == count
        regression[name] = {'cases': count, 'sha256': sha(OUT / name)}
    expression = (OUT / 'cumulate-expression-regression.log').read_text()
    assert '129 checks match; 1 registered differences verified; 0 unregistered mismatches' in expression
    regression['flink-expression-acceptance.json'] = {'direct_matches': 129, 'registered_differences': 1, 'sha256': sha(OUT / 'flink-expression-acceptance.json')}

    fleet = read('cumulate-preview-fleet.json')
    assert fleet['binary_sha256'] == binary and len(fleet['workers']) == 3 and len(fleet['coordinators']) == 5
    for kind in ['coordinators', 'workers']:
        for entry in fleet[kind]:
            process = pathlib.Path('/proc') / str(entry['pid'])
            assert sha(process / 'exe') == binary
            assert process.joinpath('stat').read_text().rsplit(')', 1)[1].split()[19] == entry['start_ticks']
            assert str(process.joinpath('cwd').resolve()) == entry['cwd']
            assert process.joinpath('cmdline').read_bytes().split(b'\0')[:-1] == [a.encode() for a in entry['argv']]
            if kind == 'coordinators':
                assert get(entry['port'], '/api/v1/jobs')['items'] == []
            else:
                idle([get(entry['port'], '/rpc/v1/info')])
                assert get(entry['port'], '/rpc/v19/info') == {'version': 19, 'cumulate_windows': True, 'plan_wire_versions': [1, 2, 3, 4, 5]}

    for mode in ['stream', 'batch']:
        example = (OUT / f'cumulate-example-{mode}.log').read_text()
        assert 'FINISHED: input=3 changes=6 result_rows=6' in example
    source = [ROOT / 'Cargo.toml', ROOT / 'Cargo.lock']
    source += sorted((ROOT / 'crates').rglob('*.rs')) + sorted((ROOT / 'crates').rglob('Cargo.toml'))
    source += [ROOT / n for n in ['README.md', 'compatibility/features.json', 'compatibility/cumulate-cases.json', 'scripts/cumulate_acceptance.py', 'scripts/cumulate_browser.py', 'scripts/cumulate_summary.py', 'scripts/flink_cumulate_acceptance.py', 'scripts/kafka_acceptance.py', 'scripts/kafka_cumulate_cases.py', 'scripts/concurrent_relational_acceptance.py', 'scripts/check_architecture.py', 'docs/cumulate.md', 'docs/architecture.md', 'docs/console-and-api.md', 'docs/implementation-plan.md', 'docs/sql-compatibility.md', 'docs/progress.md', 'examples/cumulate.sql', 'examples/cumulate-batch.sql', 'web/lume-console/tests/cumulate.spec.ts']]
    logs = sorted(OUT.glob('cumulate-*.log'))
    summary = {
        'at': datetime.datetime.now(datetime.timezone.utc).isoformat(),
        'status': 'passed_scoped_acceptance',
        'scope': 'CUMULATE SQL, existing execution/recovery layouts and exact integer AVG lowering; Lume native API, no Flink REST compatibility',
        'full_p0_p7_complete': False, 'full_flink_differential_validation': False,
        'binary_sha256': binary, 'rust_tests': rust_count, 'new_rust_tests': 10,
        'fmt': 'passed', 'clippy': 'passed', 'architecture': 'passed', 'frontend_build': 'passed',
        'contracts': {'cumulative_kernel_plan': 5, 'optional_worker_admission': 19, 'unchanged_pipeline_controls': 3, 'unchanged_checkpoint_payloads': [4, 5, 6, 7, 8], 'historical_binary_sha256': sha(OUT / 'lume-pre-cumulate')},
        'native': {'cases': 14, 'worker_sigkill_cases': 2, 'coordinator_unreported_decision_sigkill_cases': 2, 'batch_coordinator_sigkill_cases': 3, 'report_sha256': sha(OUT / 'cumulate-acceptance.json')},
        'oracle': {'checks': 404, 'direct_checks_including_rejections': 392, 'known_reference_failure_equivalent_checks': 12, 'results': dict(results), 'layouts': oracle},
        'kafka': {'cases': 20, 'new_cases': 5, 'partial_late_aggregate_rows': 33, 'raw_late_rows': 34, 'report_sha256': sha(OUT / 'kafka-cumulate-acceptance.json')},
        'browser': {'registered': 47, 'regular_passed': 12, 'dedicated_environment_skipped_in_regular_run': 35, 'cumulate_dedicated_passed': 1, 'kafka_dedicated_passed': 1, 'screenshot': 'console-cumulate.png'},
        'regressions': regression, 'preview_fleet': 'cumulate-preview-fleet.json', 'preview_idle_rechecked': True,
        'source_sha256': {str(p.relative_to(ROOT)): sha(p) for p in source},
        'log_sha256': {p.name: sha(p) for p in logs},
    }
    assert sha(ROOT / 'target/debug/lume') == binary
    (OUT / 'cumulate-summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2) + '\n')
    print(f'CUMULATE evidence verified: {rust_count} Rust, 14 native, 404 oracle, 20 Kafka; full goal remains incomplete')


if __name__ == '__main__':
    main()
