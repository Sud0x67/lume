#!/usr/bin/env python3
"""Verify completed interval evidence; never substitutes for acceptance runs."""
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
    native = read('interval-acceptance.json')
    assert native['status'] == 'passed' and native['binary_sha256'] == binary and len(native['checks']) == 11
    for c in native['checks']:
        idle(c['idle_workers'])
        if 'physical' in c:
            assert c['physical']['physical_rows'] == (120 if c['case'].endswith('-TUMBLE') else 480)
    historical = [c for c in native['checks'] if c['case'].startswith('actual-historical-')]
    assert len(historical) == 3
    assert all(c['historical_sha256'] == sha(OUT / 'lume-pre-interval') for c in historical)

    provenance = read('flink-interval-reference-provenance.json')
    assert provenance['reference_sha256'] == sha(OUT / 'flink-interval-reference.json')
    assert provenance['cases_sha256'] == sha(ROOT / 'compatibility/interval-cases.json')
    assert provenance['resolved_sha256'] == sha(OUT / 'flink-interval-resolved-cases.json')
    for group in ['fixture_sha256', 'jars_sha256']:
        for path, digest in provenance[group].items():
            assert sha(path) == digest, path
    runner = ROOT / 'compatibility/flink-2.0-runner'
    assert provenance['runner_source_sha256'] == sha(runner / 'src/main/java/dev/lume/Reference.java')
    assert provenance['runner_class_sha256'] == sha(runner / 'target/classes/dev/lume/Reference.class')
    layouts, results = {}, collections.Counter()
    for layout, count in [('local', 144), ('whole', 144), ('pipeline', 144), ('durable', 144), ('durable-pipeline', 144), ('blocking', 72), ('fanout', 72)]:
        name = f'flink-interval-{layout}-acceptance.json'
        report = read(name)
        assert report['status'] == 'passed' and report['binary_sha256'] == binary
        assert report['reference_provenance'] == provenance and len(report['checks']) == count
        idle(report['worker_evidence']['idle_workers'])
        results.update(c['result'] for c in report['checks'])
        layouts[layout] = {'checks': count, 'report': name, 'sha256': sha(OUT / name)}
    assert sum(results.values()) == 864 and set(results) == {'both rejected', 'types nullable and row multisets match'}

    kafka = read('kafka-interval-acceptance.json')
    assert kafka['status'] == 'passed' and kafka['binary_sha256'] == binary and len(kafka['checks']) == 23
    fractional = [c for c in kafka['checks'] if 'real v19 fractional interval Kafka (' in c]
    assert len(fractional) == 3 and all('exactly 160 expected window rows' in c for c in fractional)
    assert sum('real v19 CUMULATE Kafka (' in c for c in kafka['checks']) == 5

    rust = (OUT / 'interval-rust.log').read_text()
    rust_count = sum(int(n) for n in re.findall(r'test result: ok\. (\d+) passed', rust))
    assert rust_count >= 273 and 'test result: FAILED' not in rust
    assert 'Finished' in (OUT / 'interval-clippy.log').read_text()
    assert (OUT / 'interval-fmt.log').exists() and (OUT / 'interval-fmt.log').read_text() == ''
    assert 'Cluster modules passed' in (OUT / 'interval-architecture.log').read_text()
    assert 'built in' in (OUT / 'interval-frontend.log').read_text()
    assert '1 passed' in (OUT / 'interval-browser.log').read_text()
    regular = (OUT / 'interval-regular-browser.log').read_text()
    regular_passed = int(re.search(r'(\d+) passed', regular).group(1))
    regular_skipped = int(re.search(r'(\d+) skipped', regular).group(1))
    assert regular_passed == 12 and regular_skipped >= 36
    regressions = {}
    for name, count in [('local-acceptance.json', 9), ('sql-journal-acceptance.json', 12), ('coordinator-acceptance.json', 18), ('batch-coordinator-acceptance.json', 9)]:
        report = read(name)
        assert report['status'] == 'passed' and len(report['checks']) == count
        regressions[name] = {'cases': count, 'sha256': sha(OUT / name)}
    cumulative = read('flink-cumulate-local-acceptance.json')
    assert cumulative['status'] == 'passed' and cumulative['binary_sha256'] == binary and len(cumulative['checks']) == 68
    regressions['flink-cumulate-local-acceptance.json'] = {'checks': 68, 'known_reference_failure_equivalent_checks': 2, 'sha256': sha(OUT / 'flink-cumulate-local-acceptance.json')}
    assert '129 checks match; 1 registered differences verified; 0 unregistered mismatches' in (OUT / 'interval-expression-regression.log').read_text()
    regressions['flink-expression-acceptance.json'] = {'direct_matches': 129, 'registered_differences': 1, 'sha256': sha(OUT / 'flink-expression-acceptance.json')}

    fleet = read('interval-preview-fleet.json')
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

    for mode in ['stream', 'batch']:
        assert 'FINISHED: input=4 changes=7 result_rows=7' in (OUT / f'interval-example-{mode}.log').read_text()
    source = [ROOT / 'Cargo.toml', ROOT / 'Cargo.lock']
    source += sorted((ROOT / 'crates').rglob('*.rs')) + sorted((ROOT / 'crates').rglob('Cargo.toml'))
    source += [ROOT / n for n in ['README.md', 'compatibility/features.json', 'compatibility/interval-cases.json', 'scripts/interval_acceptance.py', 'scripts/interval_browser.py', 'scripts/interval_summary.py', 'scripts/flink_interval_acceptance.py', 'scripts/kafka_acceptance.py', 'scripts/kafka_cumulate_cases.py', 'scripts/concurrent_relational_acceptance.py', 'scripts/check_architecture.py', 'docs/intervals.md', 'docs/cumulate.md', 'docs/architecture.md', 'docs/console-and-api.md', 'docs/implementation-plan.md', 'docs/sql-compatibility.md', 'docs/progress.md', 'examples/intervals.sql', 'examples/intervals-batch.sql', 'examples/data/intervals.jsonl', 'web/lume-console/tests/interval.spec.ts']]
    summary = {
        'at': datetime.datetime.now(datetime.timezone.utc).isoformat(), 'status': 'passed_scoped_acceptance',
        'scope': 'day-time interval literals in window/Watermark consumers, existing streaming/batch recovery and historical normalized-plan execution; Lume native REST',
        'full_p0_p7_complete': False, 'full_flink_differential_validation': False,
        'binary_sha256': binary, 'rust_tests': rust_count, 'new_rust_tests': 5,
        'fmt': 'passed', 'clippy': 'passed', 'architecture': 'passed', 'frontend_build': 'passed',
        'contracts': {'execution_plan_worker_checkpoint_journal_versions_unchanged': True, 'historical_binary_sha256': sha(OUT / 'lume-pre-interval'), 'new_runtime_capability_required': False},
        'native': {'cases': 11, 'actual_historical_worker_cli_cases': 3, 'report_sha256': sha(OUT / 'interval-acceptance.json')},
        'oracle': {'checks': 864, 'results': dict(results), 'layouts': layouts, 'waived_or_equivalent_reference_cases': 0},
        'kafka': {'cases': 23, 'new_fractional_interval_cases': 3, 'physical_read_committed_rows_per_new_case': 160, 'report_sha256': sha(OUT / 'kafka-interval-acceptance.json')},
        'browser': {'registered': regular_passed + regular_skipped, 'regular_passed': regular_passed, 'dedicated_environment_skipped_in_regular_run': regular_skipped, 'interval_historical_worker_dedicated_passed': 1, 'kafka_dedicated_passed': 1, 'screenshot': 'console-interval.png'},
        'regressions': regressions, 'preview_fleet': 'interval-preview-fleet.json', 'preview_idle_rechecked': True,
        'source_sha256': {str(p.relative_to(ROOT)): sha(p) for p in source},
        'log_sha256': {p.name: sha(p) for p in sorted(OUT.glob('interval-*.log'))},
    }
    assert sha(ROOT / 'target/debug/lume') == binary
    (OUT / 'interval-summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2) + '\n')
    print(f'Interval evidence verified: {rust_count} Rust, 11 native, 864 oracle, 23 Kafka; full goal remains incomplete')


if __name__ == '__main__':
    main()
