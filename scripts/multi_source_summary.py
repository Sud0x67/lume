#!/usr/bin/env python3
"""Bind preparation/compatibility evidence without claiming network deployment."""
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
    historical = sha(OUT / 'lume-pre-multi-source')
    previous = read('stream-union-summary.json')
    assert previous['binary_sha256'] == historical
    for path in ['crates/lume-engine/src/plan_wire.rs', 'crates/lume-cluster/src/protocol.rs', 'crates/lume-cluster/src/worker.rs', 'crates/lume-sql/src/lib.rs']:
        assert sha(ROOT / path) == previous['source_sha256'][path], path
    for path, digest in previous['frontend_sha256'].items():
        assert sha(ROOT / path) == digest
    native = read('multi-source-acceptance.json')
    assert native['status'] == 'passed' and native['binary_sha256'] == binary and native['historical_sha256'] == historical
    assert len(native['checks']) == 2
    for c in native['checks']:
        idle(c['idle_workers'])
        assert c['physical']['physical_rows'] == 100 and c['terminal_replay_unchanged']
        assert {c['reader_sha256'], c['writer_sha256']} == {binary, historical}
    union = read('stream-union-acceptance.json')
    assert union['status'] == 'passed' and union['binary_sha256'] == binary and len(union['checks']) == 9
    for c in union['checks']:
        idle(c['idle_workers'])
    oracle = {}
    for layout, count in [('local', 46), ('whole', 46), ('durable', 23)]:
        name = f'flink-stream-union-{layout}-acceptance.json'
        r = read(name)
        assert r['status'] == 'passed' and r['binary_sha256'] == binary and len(r['checks']) == count
        p = r['reference_provenance']
        assert p['cases_sha256'] == sha(ROOT / 'compatibility/stream-union-cases.json')
        assert p['resolved_sha256'] == sha(OUT / 'flink-stream-union-resolved-cases.json')
        assert p['reference_sha256'] == sha(OUT / 'flink-stream-union-reference.json')
        runner = ROOT / 'compatibility/flink-2.0-runner'
        assert p['runner_source_sha256'] == sha(runner / 'src/main/java/dev/lume/Reference.java')
        assert p['runner_class_sha256'] == sha(runner / 'target/classes/dev/lume/Reference.class')
        for path, digest in {**p['jars_sha256'], **p['fixture_sha256']}.items():
            assert sha(path) == digest
        oracle[layout] = {'checks': count, 'sha256': sha(OUT / name)}
    gate = read('input-gate-acceptance.json')
    assert gate['status'] == 'passed' and gate['binary_sha256'] == binary and len(gate['checks']) == 8
    for c in gate['checks']:
        idle(c['idle_workers'])
    valve = read('flink-input-gate-acceptance.json')
    assert valve['status'] == 'passed' and valve['binary_sha256'] == binary
    assert valve['trace_count'] == 36 and valve['compared_progress_steps'] == 4128
    assert valve['probe_binary_sha256'] == sha(ROOT / 'target/debug/examples/input_gate_trace')
    kafka = read('kafka-stream-union-acceptance.json')
    assert kafka['status'] == 'passed' and kafka['binary_sha256'] == binary and len(kafka['checks']) == 18
    browser = read('stream-union-browser.json')
    assert browser['status'] == 'passed' and browser['binary_sha256'] == binary
    probe = read('multi-source-signal-probe.json')
    assert probe['binary_sha256'] == binary and len(probe['checks']) == 12
    assert all(c['first_signal_exit'] and c['returncode'] == 0 for c in probe['checks'])
    rust = (OUT / 'multi-source-rust.log').read_text()
    tests = sum(map(int, re.findall(r'test result: ok\. (\d+) passed', rust)))
    assert tests == 294 and 'test result: FAILED' not in rust
    for name in [
        'declared_global_round_resumes_the_decided_floor_and_rejects_first_source_mismatches',
        'global_round_can_be_declared_during_a_fragment_but_never_splits_that_batch',
        'network_sources_keep_raw_schema_and_computed_columns_while_compute_owns_branch_kernels',
        'an_external_epoch_must_equal_the_next_durable_decision_before_any_manifest_is_written',
    ]:
        assert name + ' ... ok' in rust
    assert (OUT / 'multi-source-fmt.log').read_text() == ''
    assert 'Finished' in (OUT / 'multi-source-clippy.log').read_text()
    assert 'Cluster modules passed' in (OUT / 'multi-source-architecture.log').read_text()
    regular = (OUT / 'multi-source-regular-browser.log').read_text()
    assert '12 passed' in regular and '38 skipped' in regular
    http = read('local-acceptance.json')
    assert http['status'] == 'passed' and len(http['checks']) == 9
    fleet = read('multi-source-preview-fleet.json')
    assert fleet['binary_sha256'] == binary and fleet['network_multi_source_deployment'] is False
    for kind, count in [('workers', 3), ('coordinators', 5)]:
        assert len(fleet[kind]) == count
        for e in fleet[kind]:
            process = pathlib.Path('/proc') / str(e['pid'])
            assert sha(process / 'exe') == binary
            assert process.joinpath('stat').read_text().rsplit(')', 1)[1].split()[19] == e['start_ticks']
            assert str(process.joinpath('cwd').resolve()) == e['cwd']
            assert process.joinpath('cmdline').read_bytes().split(b'\0')[:-1] == [a.encode() for a in e['argv']]
            if kind == 'workers':
                idle([get(e['port'], '/rpc/v1/info')])
            else:
                assert get(e['port'], '/api/v1/jobs')['items'] == []
    sources = [ROOT / 'Cargo.toml', ROOT / 'Cargo.lock'] + sorted((ROOT / 'crates').rglob('*.rs')) + sorted((ROOT / 'crates').rglob('Cargo.toml'))
    sources += [ROOT / p for p in ['scripts/multi_source_acceptance.py', 'scripts/multi_source_summary.py', 'scripts/check_architecture.py', 'scripts/concurrent_relational_acceptance.py', 'README.md', 'compatibility/features.json', 'docs/progress.md', 'docs/implementation-plan.md', 'docs/architecture.md', 'docs/multi-source-network.md']]
    summary = {
        'at': datetime.datetime.now(datetime.timezone.utc).isoformat(), 'status': 'passed_preparation_acceptance',
        'scope': 'shared streaming input decomposition/mapper in production colocated execution; pure multi-Source task graph; declared/restored epoch and durable-ID constraints; unchanged old/new CPF9 reader contracts',
        'full_p0_p7_complete': False, 'network_multi_source_deployment': False, 'global_epoch_on_wire': False,
        'binary_sha256': binary, 'historical_binary_sha256': historical, 'rust_tests': tests, 'new_rust_tests': 4,
        'fmt': 'passed', 'clippy': 'passed', 'architecture': 'passed', 'frontend': 'unchanged verified assets; current browser checks passed',
        'contracts': {'plan': 6, 'checkpoint_payload': 9, 'worker': 20, 'v3_wire_unchanged': True, 'new_network_protocol_advertised': False},
        'native_compatibility': {'cases': 2, 'physical_rows_each': 100, 'report_sha256': sha(OUT / 'multi-source-acceptance.json')},
        'regressions': {
            'stream_union': {'cases': 9, 'sha256': sha(OUT / 'stream-union-acceptance.json')},
            'flink_sql': oracle,
            'input_gate': {'cases': 8, 'sha256': sha(OUT / 'input-gate-acceptance.json')},
            'flink_valve': {'traces': 36, 'steps': 4128, 'sha256': sha(OUT / 'flink-input-gate-acceptance.json')},
            'kafka': {'cases': 18, 'sha256': sha(OUT / 'kafka-stream-union-acceptance.json')},
            'http': {'cases': 9, 'sha256': sha(OUT / 'local-acceptance.json')},
            'browser': {'regular_passed': 12, 'dedicated_stream_union_passed': 1, 'dedicated_input_gate_passed': 1, 'dedicated_kafka_passed': 1, 'regular_skipped': 38},
        },
        'startup_observation': {'empty_coordinator_setup_stop_timed_out_once': True, 'fixture_now_checks_http_readiness': True, 'production_signal_race_not_proven': True, 'probe_report_sha256': sha(OUT / 'multi-source-signal-probe.json')},
        'preview_fleet': 'multi-source-preview-fleet.json', 'preview_idle_rechecked': True,
        'remaining': ['versioned Source initialization and global Barrier protocol', 'multi-Source receiver and graph deployment', 'all-Source readiness, source selection and recovery handshake on network', 'distributed state participants, process faults and full-graph recovery', 'full P0-P7'],
        'source_sha256': {str(p.relative_to(ROOT)): sha(p) for p in sources},
        'log_sha256': {p.name: sha(p) for p in sorted(OUT.glob('multi-source-*.log'))},
    }
    assert sha(ROOT / 'target/debug/lume') == binary
    (OUT / 'multi-source-summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2) + '\n')
    print('Preparation accepted: 294 Rust, bidirectional CPF9 replay, 115 Flink SQL checks, 4128 valve states and 18 Kafka cases; network multi-Source execution remains incomplete')


if __name__ == '__main__':
    main()
