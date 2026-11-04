#!/usr/bin/env python3
"""Bind actual gate/receiver evidence without claiming multi-input deployment."""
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


def get(port, path):
    with urllib.request.urlopen(f'http://127.0.0.1:{port}{path}', timeout=5) as response:
        return json.load(response)


def idle(workers):
    assert all(w['active_tasks'] == w['reserved_bytes'] == w['queued_event_bytes'] == 0 for w in workers)


def main():
    binary = sha(ROOT / 'target/debug/lume')
    native = read('input-gate-acceptance.json')
    assert native['status'] == 'passed' and native['binary_sha256'] == binary and len(native['checks']) == 8
    faults = [c for c in native['checks'] if 'injection' in c]
    mixed = [c for c in native['checks'] if 'historical_sha256' in c]
    assert len(faults) == 6 and len(mixed) == 2
    for c in native['checks']:
        idle(c['idle_workers'])
    for c in faults:
        assert c['injection']['injected'] and c['published_files'] == c['checkpoint_files'] == []
        assert c['job']['state'] == 'failed' and c['job']['checkpoints'] == [] and c['job']['output_files'] == []
        assert all(e['pending_bytes'] == '0' for e in c['job']['exchanges'])
    for c in mixed:
        assert c['physical']['physical_rows'] == 480 and c['historical_sha256'] == sha(OUT / 'lume-pre-input-gate')

    reference = read('flink-input-gate-acceptance.json')
    assert reference['status'] == 'passed' and reference['binary_sha256'] == binary
    assert reference['trace_count'] == 36 and reference['compared_progress_steps'] == 4128
    assert reference['probe_binary_sha256'] == sha(ROOT / 'target/debug/examples/input_gate_trace')
    assert reference['cases_sha256'] == sha(OUT / 'input-gate-watermark-cases.json')
    assert reference['reference_sha256'] == sha(OUT / 'input-gate-watermark-reference.json')
    runner = ROOT / 'compatibility/flink-2.0-runner'
    assert reference['runner_source_sha256'] == sha(runner / 'src/main/java/dev/lume/GateReference.java')
    assert reference['runner_class_sha256'] == sha(runner / 'target/classes/dev/lume/GateReference.class')
    for path, digest in reference['jars_sha256'].items():
        assert sha(path) == digest

    core = (OUT / 'input-gate-core.log').read_text()
    assert 'verified 540 FIFO interleavings of three inputs' in core and '10 passed' in core
    rust = (OUT / 'input-gate-rust.log').read_text()
    tests = sum(int(n) for n in re.findall(r'test result: ok\. (\d+) passed', rust))
    assert tests >= 285 and 'test result: FAILED' not in rust
    assert 'wrong_snapshot_completion_cannot_ack_or_release_the_held_source ... ok' in rust
    assert 'nonterminal_source_snapshot_must_match_both_kind_and_aligned_row_position ... ok' in rust
    assert (OUT / 'input-gate-fmt.log').read_text() == ''
    assert 'Finished' in (OUT / 'input-gate-clippy.log').read_text()
    assert 'Cluster modules passed' in (OUT / 'input-gate-architecture.log').read_text()
    assert 'built in' in (OUT / 'input-gate-frontend.log').read_text()
    assert '1 passed' in (OUT / 'input-gate-native.log').read_text()
    regular = (OUT / 'input-gate-regular-browser.log').read_text()
    assert '12 passed' in regular and '37 skipped' in regular

    regressions = {}
    for name, count in [('barrier-acceptance.json', 6), ('pipeline-acceptance.json', 11), ('coordinator-acceptance.json', 18), ('sql-journal-acceptance.json', 12), ('automatic-batch-acceptance.json', 22), ('local-acceptance.json', 9), ('kafka-interval-acceptance.json', 23)]:
        report = read(name)
        assert report['status'] == 'passed' and len(report['checks']) == count
        if 'binary_sha256' in report:
            assert report['binary_sha256'] == binary
        regressions[name] = {'cases': count, 'sha256': sha(OUT / name)}
    fleet = read('input-gate-preview-fleet.json')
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

    sources = [ROOT / 'Cargo.toml', ROOT / 'Cargo.lock'] + sorted((ROOT / 'crates').rglob('*.rs')) + sorted((ROOT / 'crates').rglob('Cargo.toml'))
    sources += [ROOT / n for n in ['README.md', 'compatibility/features.json', 'scripts/input_gate_acceptance.py', 'scripts/input_gate_summary.py', 'scripts/flink_input_gate_acceptance.py', 'scripts/concurrent_relational_acceptance.py', 'scripts/check_architecture.py', 'compatibility/flink-2.0-runner/src/main/java/dev/lume/GateReference.java', 'docs/input-gate.md', 'docs/progress.md', 'docs/architecture.md', 'docs/pipeline-runtime.md', 'docs/aligned-checkpoints.md', 'docs/implementation-plan.md', 'docs/console-and-api.md', 'web/lume-console/tests/input-gate.spec.ts']]
    summary = {
        'at': datetime.datetime.now(datetime.timezone.utc).isoformat(), 'status': 'passed_scoped_acceptance',
        'scope': 'multi-channel core gate plus existing single-channel v3 receiver integration, exact raw Source row/cursor accounting, command completion fencing and runtime WatermarkValve equivalence',
        'full_p0_p7_complete': False, 'full_flink_differential_validation': False, 'production_multi_input_sql': False,
        'binary_sha256': binary, 'rust_tests': tests, 'new_rust_tests': 12,
        'fmt': 'passed', 'clippy': 'passed', 'architecture': 'passed', 'frontend_build': 'passed',
        'contracts': {'wire_plan_checkpoint_journal_versions_unchanged': True, 'v3_epochs_are_attempt_local_single_channel_rounds': True, 'historical_binary_sha256': sha(OUT / 'lume-pre-input-gate')},
        'core': {'fifo_interleavings': 540, 'max_channels': 4096},
        'flink_runtime_oracle': {'traces': 36, 'compared_progress_steps': 4128, 'report_sha256': sha(OUT / 'flink-input-gate-acceptance.json')},
        'native': {'cases': 8, 'actual_protocol_faults': 6, 'mixed_historical_worker_pairs': 2, 'exact_windows_per_mixed_pair': 480, 'report_sha256': sha(OUT / 'input-gate-acceptance.json')},
        'browser': {'registered': 49, 'regular_passed': 12, 'dedicated_environment_skipped_in_regular_run': 37, 'input_gate_failure_dedicated_passed': 1, 'v2_dedicated_passed': 1, 'v3_dedicated_passed': 1, 'kafka_dedicated_passed': 1, 'screenshot': 'console-input-gate.png'},
        'regressions': regressions, 'preview_fleet': 'input-gate-preview-fleet.json', 'preview_idle_rechecked': True,
        'remaining': ['versioned global epoch on network', 'all-Source initial and recovery vectors', 'multi-input SQL deployment and operator state', 'checkpoint abort/subsumption', 'full P0-P7'],
        'source_sha256': {str(p.relative_to(ROOT)): sha(p) for p in sources},
        'log_sha256': {p.name: sha(p) for p in sorted(OUT.glob('input-gate-*.log'))},
    }
    assert sha(ROOT / 'target/debug/lume') == binary
    (OUT / 'input-gate-summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2) + '\n')
    print(f'Input gate evidence verified: {tests} Rust, 540 FIFO traces, 4128 Flink progress states, 8 process scenarios; multi-input SQL and full goal remain incomplete')


if __name__ == '__main__':
    main()
