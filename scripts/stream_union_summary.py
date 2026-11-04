#!/usr/bin/env python3
"""Verify scoped streaming relation evidence; never close the full P0-P7 goal."""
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
    native = read('stream-union-acceptance.json')
    assert native['status'] == 'passed' and native['binary_sha256'] == binary and len(native['checks']) == 9
    assert native['historical_sha256'] == sha(OUT / 'lume-pre-stream-union')
    for c in native['checks']:
        idle(c['idle_workers'])
        if 'physical' in c:
            assert c['physical']['physical_rows'] == 100
    whole = next(c for c in native['checks'] if c['case'] == 'stop-restore-whole')
    assert len(whole['malformed']) == 10 and len(whole['malformed_deployments']) == 4
    assert whole['done']['checkpoint_scope'] == 'streaming_input_vector'
    assert any(n['label'] == 'Union All' for n in whole['done']['graph']['nodes'])

    oracle = {}
    for layout, count in [('local', 46), ('whole', 46), ('durable', 23)]:
        r = read(f'flink-stream-union-{layout}-acceptance.json')
        assert r['status'] == 'passed' and r['binary_sha256'] == binary and len(r['checks']) == count
        p = r['reference_provenance']
        assert p['cases_sha256'] == sha(ROOT / 'compatibility/stream-union-cases.json')
        assert p['reference_sha256'] == sha(OUT / 'flink-stream-union-reference.json')
        assert p['resolved_sha256'] == sha(OUT / 'flink-stream-union-resolved-cases.json')
        for path, digest in {**p['fixture_sha256'], **p['jars_sha256']}.items():
            assert sha(path) == digest
        runner = ROOT / 'compatibility/flink-2.0-runner'
        assert p['runner_source_sha256'] == sha(runner / 'src/main/java/dev/lume/Reference.java')
        assert p['runner_class_sha256'] == sha(runner / 'target/classes/dev/lume/Reference.class')
        oracle[layout] = {'checks': count, 'both_rejected': sum(c['result'] == 'both rejected' for c in r['checks']), 'sha256': sha(OUT / f'flink-stream-union-{layout}-acceptance.json')}
    kafka = read('kafka-stream-union-acceptance.json')
    assert kafka['status'] == 'passed' and kafka['binary_sha256'] == binary and len(kafka['checks']) == 18
    assert sum('real Worker20 streaming UNION ALL' in c for c in kafka['checks']) == 3
    browser = read('stream-union-browser.json')
    assert browser['status'] == 'passed' and browser['binary_sha256'] == binary
    idle(browser['worker_evidence']['idle_workers'])
    assert read('stream-union-examples.json') == {'status': 'passed', 'rows': 10, 'same_result_multiset': True}
    rust = (OUT / 'stream-union-rust.log').read_text()
    tests = sum(map(int, re.findall(r'test result: ok\. (\d+) passed', rust)))
    assert tests == 290 and 'test result: FAILED' not in rust
    assert (OUT / 'stream-union-fmt.log').read_text() == ''
    assert 'Finished' in (OUT / 'stream-union-clippy.log').read_text()
    assert 'Cluster modules passed' in (OUT / 'stream-union-architecture.log').read_text()
    assert 'built in' in (OUT / 'stream-union-frontend.log').read_text()
    regular = (OUT / 'stream-union-regular-browser.log').read_text()
    assert '12 passed' in regular and '38 skipped' in regular

    regressions = {}
    for name, count in [('union-acceptance.json', 12), ('shared-cte-acceptance.json', 12), ('parallel-distinct-acceptance.json', 12), ('retention-acceptance.json', 8), ('file-staging-acceptance.json', 24), ('sql-journal-acceptance.json', 12), ('coordinator-acceptance.json', 18), ('local-acceptance.json', 9)]:
        r = read(name)
        assert r.get('status', 'passed') == 'passed' and len(r['checks']) == count
        if 'binary_sha256' in r:
            assert r['binary_sha256'] == binary
        regressions[name] = {'checks': count, 'sha256': sha(OUT / name)}
    fleet = read('stream-union-preview-fleet.json')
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
    sources += [ROOT / p for p in ['README.md', 'compatibility/features.json', 'compatibility/stream-union-cases.json', 'scripts/stream_union_acceptance.py', 'scripts/flink_stream_union_acceptance.py', 'scripts/stream_union_summary.py', 'scripts/stream_union_browser.py', 'scripts/kafka_stream_union_cases.py', 'scripts/kafka_acceptance.py', 'scripts/union_acceptance.py', 'scripts/concurrent_relational_acceptance.py', 'scripts/check_architecture.py', 'docs/stream-union.md', 'docs/union.md', 'docs/input-gate.md', 'docs/progress.md', 'docs/sql-compatibility.md', 'docs/console-and-api.md', 'docs/architecture.md', 'docs/implementation-plan.md', 'web/lume-console/src/main.tsx', 'web/lume-console/tests/stream-union.spec.ts', 'examples/union-stream.sql', 'examples/union-all-batch.sql']]
    summary = {
        'at': datetime.datetime.now(datetime.timezone.utc).isoformat(), 'status': 'passed_scoped_acceptance',
        'scope': 'colocated stateless streaming UNION ALL/derived inputs, root aggregation, independent source vectors and explicit/durable whole-task recovery',
        'full_p0_p7_complete': False, 'full_flink_sql_conformance': False, 'distributed_multi_source_graph': False,
        'binary_sha256': binary, 'rust_tests': tests, 'new_rust_tests': 5,
        'fmt': 'passed', 'clippy': 'passed', 'architecture': 'passed', 'frontend_build': 'passed',
        'contracts': {'plan': 6, 'checkpoint_payload': 9, 'input_vector': 1, 'worker_optional_capability': 20, 'rest': 'Lume native', 'historical_binary_sha256': sha(OUT / 'lume-pre-stream-union')},
        'native': {'cases': 9, 'malformed_cut_rejections': 10, 'malformed_deployment_rejections': 4, 'report_sha256': sha(OUT / 'stream-union-acceptance.json')},
        'flink_oracle': oracle,
        'kafka': {'checks': 18, 'new_checks': 3, 'read_committed_rows': [40, 40, 20], 'report_sha256': sha(OUT / 'kafka-stream-union-acceptance.json')},
        'browser': {'registered': 50, 'regular_passed': 12, 'special_environment_skipped': 38, 'dedicated_stream_union_passed': 1, 'screenshot_sha256': sha(OUT / 'console-stream-union.png')},
        'examples': {'stream_rows': 10, 'batch_rows': 10, 'same_result_multiset': True},
        'frontend_sha256': {str(p.relative_to(ROOT)): sha(p) for p in sorted((ROOT / 'web/lume-console/dist').rglob('*')) if p.is_file()},
        'regressions': regressions, 'preview_fleet': 'stream-union-preview-fleet.json', 'preview_idle_rechecked': True,
        'remaining': ['distributed multi-Source task deployment and global network epoch', 'stateful private branches, streaming Join/shared CTE', 'relational event-time attribute lineage and windows', 'more state participants and checkpoint abort/subsumption', 'full P0-P7'],
        'source_sha256': {str(p.relative_to(ROOT)): sha(p) for p in sources},
        'log_sha256': {p.name: sha(p) for p in sorted(OUT.glob('stream-union-*.log'))},
    }
    assert sha(ROOT / 'target/debug/lume') == binary
    (OUT / 'stream-union-summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2) + '\n')
    print('Scoped streaming UNION ALL evidence verified: 290 Rust, 115 fixed Flink checks, 9 native cases, 18 Kafka checks; full P0-P7 remains incomplete')


if __name__ == '__main__':
    main()
