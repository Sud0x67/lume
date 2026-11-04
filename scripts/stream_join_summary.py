#!/usr/bin/env python3
"""Bind scoped incremental Join acceptance to the executable, inputs and live fleet."""
import collections
import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'
BIN = ROOT / 'target/debug/lume'


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def main():
    binary = sha(BIN)
    reports = {}

    def checked(name, count=None, status=True, bound=True):
        path = OUT / name
        value = json.loads(path.read_text())
        if bound:
            assert value['binary_sha256'] == binary, ('executable identity', name)
        else:
            # Older differential harnesses have no executable field. Retain that
            # limitation and bind their fresh run logs, rather than inventing it.
            assert path.stat().st_mtime >= BIN.stat().st_mtime, ('stale unbound report', name)
        if status:
            assert value['status'] == 'passed', name
        if count is not None:
            assert len(value['checks']) == count, name
        reports[name] = {'sha256': sha(path), 'checks': len(value.get('checks', [])),
                         'executable_identity': 'sha256' if bound else 'fresh_run_log_only'}
        return value

    def idle(workers):
        assert all(w['active_tasks'] == w['reserved_bytes'] == w['queued_event_bytes'] == 0 for w in workers)

    def api(port, path):
        with urllib.request.urlopen(f'http://127.0.0.1:{port}{path}', timeout=5) as response:
            return json.load(response)

    native = checked('stream-join-acceptance.json', 15)
    previous = json.loads((OUT / 'batch-rel-time-summary.json').read_text())
    assert native['historical_binary_sha256'] == sha(OUT / 'lume-pre-stream-join') == previous['binary_sha256']
    cases = {c['case']: c for c in native['checks']}
    for c in native['checks']:
        idle(c['idle_workers'])
        if 'stopped' in c:
            cut = c['stopped']
            assert cut['version'] == 12 and cut['plan']['wire_version'] == 8
            assert cut['join_state']['version'] == 1
            assert c['physical']['rows'] == 1800
    assert len(cases['local-memory']['rejected']) == 11
    assert all(c['error']['code'] in ['Validation', 'UnsupportedFeature'] for c in cases['local-memory']['rejected'])
    assert cases['large-state-memory']['proof']['no_committed_output']
    large = cases['large-state-disk']['proof']
    assert large['logical_bytes'] > large['memory_budget'] == 4194304 and large['physical_rows'] == 40000
    for name in ['source-sigkill', 'compute-sigkill', 'coordinator-savepoint-decided']:
        assert cases[name]['physical']['rows'] == 1800
    for purpose in ['stop', 'cancel']:
        c = cases[f'coordinator-{purpose}-decided']
        assert c['physical']['rows'] == c['cut']['join_state']['produced']
    assert [j['rows'] for j in cases['historical-worker-portable-query-arithmetic']['jobs']] == [[['-2147483648']], [['1']]]
    for layout in ['whole', 'pipeline']:
        assert cases['actual-worker23-rejects-' + layout]['error']['code'] == 'UnsupportedFeature'

    provenance = json.loads((OUT / 'stream-join-oracle/provenance.json').read_text())
    assert provenance['cases_sha256'] == sha(ROOT / 'compatibility/stream-join-cases.json')
    assert provenance['reference_sha256'] == sha(OUT / 'stream-join-oracle/reference.json')
    runner = ROOT / 'compatibility/flink-2.0-runner'
    assert provenance['runner_source_sha256'] == sha(runner / 'src/main/java/dev/lume/Reference.java')
    assert provenance['runner_class_sha256'] == sha(runner / 'target/classes/dev/lume/Reference.class')
    for path, digest in provenance['jars_sha256'].items():
        assert sha(path) == digest
    reference = json.loads((OUT / 'stream-join-oracle/reference.json').read_text())
    assert reference['flink_version'] == '2.0.0' and len(reference['results']) == 42
    assert len(json.loads((ROOT / 'compatibility/stream-join-cases.json').read_text())) == 21
    for layout, count in [('local', 42), ('whole', 42), ('pipeline', 21), ('durable', 21), ('durable-pipeline', 21)]:
        result = checked(f'stream-join-flink-{layout}.json', count)
        assert result['reference_provenance'] == provenance
        idle(result['worker_evidence']['idle_workers'])

    kafka = checked('kafka-stream-join-acceptance.json', 18)
    assert sum('read_committed exactly144' in c for c in kafka['checks']) == 2
    assert sum('read_committed exactly196' in c and 'Coordinator SIGKILL' in c for c in kafka['checks']) == 1
    browser = checked('stream-join-browser.json')
    idle(browser['worker_evidence']['idle_workers'])
    for path in browser['screenshots']:
        assert (ROOT / path).is_file()
    cli = checked('stream-join-cli.json', 5)
    expected = collections.Counter((str(a), str(b)) for a in range(1, 21) for b in range(1, 21) if a % 4 == b % 4)
    for c in cli['checks']:
        if 'job' in c:
            assert collections.Counter(map(tuple, c['job']['rows'])) == expected
            assert c['job']['metrics']['input_rows'] == '40'
        else:
            rows = [line.split('\t') for line in c['stdout'].splitlines()]
            assert all(len(row) == 3 and row[0] == 'Insert' for row in rows)
            assert collections.Counter(tuple(row[1:]) for row in rows) == expected
            assert 'input=40 changes=100 result_rows=100' in c['stderr']

    regressions = [('rel-time-acceptance.json', 16, True), ('batch-rel-time-acceptance.json', 12, True),
                   ('network21-acceptance.json', 16, True), ('network21-cpf9-compatibility.json', 2, True),
                   ('network21-control-recovery.json', 2, True), ('stream-union-acceptance.json', 9, True),
                   ('input-gate-acceptance.json', 8, True), ('shared-cte-acceptance.json', 12, False),
                   ('parallel-distinct-acceptance.json', 12, False), ('flink-shared-cte-parallel-acceptance.json', 24, False)]
    for name, count, status in regressions:
        result = checked(name, count, status)
        for c in result['checks']:
            if isinstance(c, dict) and 'idle_workers' in c:
                idle(c['idle_workers'])
    for layout, count in [('local', 34), ('whole', 34), ('pipeline', 17), ('durable', 17), ('durable-pipeline', 17)]:
        checked(f'rel-time-flink-{layout}.json', count)
    for layout in ['single-slot', 'hash', 'broadcast']:
        checked(f'batch-rel-time-flink-{layout}.json', 23)
    for layout, count in [('local', 46), ('whole', 46), ('durable', 23), ('pipeline', 23), ('durable-pipeline', 23)]:
        checked(f'flink-stream-union-{layout}-acceptance.json', count)
    scalar = checked('flink-expression-acceptance.json', 129, bound=False)
    assert len(scalar['intentional_differences']) == 1 and not scalar['failures']
    checked('flink-join-acceptance.json', 16, status=False, bound=False)
    checked('local-acceptance.json', 9, bound=False)

    rust = (OUT / 'stream-join-rust.log').read_text()
    assert sum(map(int, re.findall(r'test result: ok\. (\d+) passed', rust))) == 311
    assert 'test result: FAILED' not in rust
    unit = (OUT / 'stream-join-unit.log').read_text()
    assert '6 passed; 0 failed' in unit
    assert (OUT / 'stream-join-fmt.log').read_text() == ''
    for name in ['clippy', 'build']:
        assert 'Finished' in (OUT / f'stream-join-{name}.log').read_text()
    assert (OUT / 'stream-join-architecture.log').read_text().count('passed') == 4
    regular = (OUT / 'stream-join-regular-browser.log').read_text()
    assert '12 passed' in regular and '41 skipped' in regular
    for name in ['acceptance', 'flink', 'kafka', 'browser', 'cli', 'preview', 'expression-regression', 'batch-join-regression',
                 'window-flink-regression', 'window-regression', 'batch-window-flink-regression', 'batch-window-regression',
                 'network-regression', 'cpf9-regression', 'control-regression', 'union-regression', 'gate-regression',
                 'shared-flink-regression', 'shared-regression', 'distinct-regression', 'union-flink-regression',
                 'union-pipeline-regression', 'regular-browser', 'http']:
        assert 'Traceback (most recent call last)' not in (OUT / f'stream-join-{name}.log').read_text(), name

    allowed = {f'crates/{crate}/src/{name}.rs' for crate, names in {
        'lume-application': ['computed', 'expression', 'join_scope', 'lib'],
        'lume-core': ['lib', 'relational', 'stream_plan'],
        'lume-engine': ['aggregate', 'checkpoint', 'disposal', 'lib', 'plan_wire', 'retention', 'stream_input', 'task_input'],
        'lume-cluster': ['client', 'durable', 'multi_input', 'multi_runtime', 'worker'],
    }.items() for name in names} | {'crates/lume-engine/tests/stream_union.rs'}
    for name, digest in previous['source_sha256'].items():
        if (name.endswith('.rs') or name.endswith('Cargo.toml') or name == 'Cargo.lock') and name not in allowed:
            assert sha(ROOT / name) == digest, ('unplanned source change', name)
    for name, digest in previous['frontend_sha256'].items():
        assert sha(ROOT / name) == digest, ('frontend changed', name)

    fleet = json.loads((OUT / 'stream-join-preview-fleet.json').read_text())
    assert fleet['binary_sha256'] == binary and fleet['incremental_streaming_joins']
    assert fleet['stream_join_explain']
    live = []
    for kind, count in [('workers', 3), ('coordinators', 5)]:
        assert len(fleet[kind]) == count
        for entry in fleet[kind]:
            proc = Path('/proc') / str(entry['pid'])
            assert sha(proc / 'exe') == binary and os.readlink(proc / 'cwd') == entry['cwd']
            assert (proc / 'cmdline').read_bytes().split(b'\0')[:-1] == [arg.encode() for arg in entry['argv']]
            assert (proc / 'stat').read_text().rsplit(')', 1)[1].split()[19] == entry['start_ticks']
            if kind == 'workers':
                idle([api(entry['port'], '/rpc/v1/info')])
                assert api(entry['port'], '/rpc/v24/info') == {
                    'version': 24, 'incremental_joins': True, 'plan_wire_versions': [8], 'checkpoint_payloads': [12], 'data_protocol': 21}
            else:
                assert all(job['state'] in ['succeeded', 'stopped', 'cancelled', 'failed'] for job in api(entry['port'], '/api/v1/jobs')['items'])
            live.append({'port': entry['port'], 'pid': entry['pid'], 'exe_sha256': binary})

    sources = sorted((ROOT / 'crates').rglob('*.rs')) + sorted((ROOT / 'crates').rglob('Cargo.toml')) + sorted((ROOT / 'docs').glob('*.md'))
    sources += [ROOT / path for path in ['README.md', 'Cargo.toml', 'Cargo.lock', 'compatibility/features.json',
        'compatibility/stream-join-cases.json', 'scripts/stream_join_summary.py', 'scripts/stream_join_acceptance.py',
        'scripts/flink_stream_join_acceptance.py', 'scripts/stream_join_browser.py', 'scripts/kafka_stream_join_cases.py',
        'scripts/kafka_acceptance.py', 'scripts/stream_join_cli_acceptance.py', 'scripts/check_architecture.py',
        'web/lume-console/tests/stream-join.spec.ts', 'examples/stream-join.sql', 'examples/stream-join-batch.sql']]
    result = {
        'at': datetime.datetime.now(datetime.timezone.utc).isoformat(),
        'status': 'passed_scoped_incremental_stream_join_acceptance', 'full_p0_p7_complete': False,
        'binary_sha256': binary, 'historical_binary_sha256': native['historical_binary_sha256'],
        'contracts': {'plan': 8, 'worker_admission': 24, 'checkpoint': 12, 'join_state': 1, 'data_transport': 21},
        'scope': 'append-only incremental INNER/CROSS Join, stateless private relations and nested joins; one Compute, memory/disk state, immutable aligned cuts and durable recovery',
        'rust_tests': 311, 'flink_join_checks': 147, 'native_scenarios': 15, 'malformed_checkpoint_rejections': 11,
        'kafka_checks': 18, 'cli_examples': 5,
        'regression': {'window_flink': 119, 'window_native': 16, 'batch_window_flink': 69, 'batch_window_native': 12,
                       'union_flink': 161, 'union_native': 9, 'network': 16, 'cpf9_compatibility': 2, 'terminal_controls': 2,
                       'input_gate': 8, 'shared_cte_flink': 24, 'shared_cte_native': 12, 'distinct_native': 12,
                       'scalar_matches': 129, 'registered_scalar_differences': 1, 'batch_join': 16, 'http': 9},
        'browser': {'dedicated_passed': 1, 'regular_passed': 12, 'regular_skipped': 41,
                    'screenshots_visually_reviewed': browser['screenshots']},
        'fmt': 'passed', 'clippy': 'passed', 'architecture': 'passed', 'reports': reports, 'live_previews': live,
        'source_sha256': {str(path.relative_to(ROOT)): sha(path) for path in sources},
        'frontend_sha256': previous['frontend_sha256'],
        'log_sha256': {path.name: sha(path) for path in sorted(OUT.glob('stream-join-*.log')) if path.name != 'stream-join-summary.log'},
        'remaining': ['streaming outer Join and retract/update inputs', 'Interval/Temporal Join and explicit TTL policy',
                      'state partitioning and multiple streaming Compute participants', 'streaming shared producers',
                      'Hash/Broadcast streaming exchange', 'HA and cross-machine storage', 'full P0-P7'],
    }
    assert sha(BIN) == binary
    (OUT / 'stream-join-summary.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    print('Scoped streaming Join accepted: 311 Rust, 147 Flink, 15 process scenarios, 18 Kafka, 5 CLI examples; full P0-P7 incomplete')


if __name__ == '__main__':
    main()
