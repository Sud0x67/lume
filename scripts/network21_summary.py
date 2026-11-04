#!/usr/bin/env python3
"""Check actual v21 evidence and live previews; never claim full P0-P7."""
import datetime
import hashlib
import json
import pathlib
import re
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
OUT = ROOT/'test-results'
BIN = ROOT/'target/debug/lume'


def sha(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def read(name):
    return json.loads((OUT/name).read_text())


def idle(workers):
    assert all(w['active_tasks'] == w['reserved_bytes'] == w['queued_event_bytes'] == 0 for w in workers)


def api(port, path):
    with urllib.request.urlopen(f'http://127.0.0.1:{port}{path}', timeout=5) as r:
        return json.load(r)


def main():
    binary = sha(BIN)
    reports = {}
    def accepted(name, count=None, bound=True):
        path = OUT/name
        r = read(name)
        assert r['status'] == 'passed', name
        assert path.stat().st_mtime_ns >= BIN.stat().st_mtime_ns, ('stale evidence', name)
        if bound:
            assert r['binary_sha256'] == binary, name
        if count is not None:
            assert len(r['checks']) == count, name
        reports[name] = {'sha256': sha(path), 'checks': len(r.get('checks', [])), 'binary_bound_in_report': bound}
        return r

    native = accepted('network21-acceptance.json', 16)
    for c in native['checks']:
        idle(c['idle_workers'])
    assert len(native['checks'][0]['malformed_deployments']) == 13
    for c in native['checks'][:2]:
        assert c['physical']['physical_rows'] == 100
        assert {p['task_id'] for p in c['done']['placements']} == {0, 1, 2}
        assert len({p['process_id'] for p in c['done']['placements']}) == 3
    for c in native['checks']:
        if c['case'].startswith('reject-'):
            assert c['done']['state'] == 'failed' and c['done']['checkpoints'] == []
    pressure = next(c for c in native['checks'] if c['case'] == 'fragmented-byte-backpressure')
    assert all(int(e['pending_bytes']) <= int(e['capacity_bytes']) == 2_097_152 for e in pressure['blocked_exchanges'])
    assert any(int(e['backpressure_ms']) > 0 for e in pressure['done']['exchanges'])
    compat = accepted('network21-cpf9-compatibility.json', 2)
    assert compat['historical_sha256'] == sha(OUT/'lume-pre-multi-source')
    for c in compat['checks']:
        idle(c['idle_workers'])
        assert c['physical']['physical_rows'] == 100 and c['terminal_replay_unchanged']
    examples = accepted('network21-cli-examples.json', 2)
    assert all(len(c['job']['rows']) == 10 for c in examples['checks'])
    controls = accepted('network21-control-recovery.json', 2)
    for c in controls['checks']:
        idle(c['idle_workers'])
        assert c['no_source_redeployment'] and c['operation']['state'] == 'succeeded'
        assert len(c['done']['placements']) == 1
        assert c['done']['placements'][0]['task_id'] is None
        assert c['done']['placements'][0]['role'] == 'compute'

    for layout, count in [('local', 46), ('whole', 46), ('durable', 23), ('pipeline', 23), ('durable-pipeline', 23)]:
        r = accepted(f'flink-stream-union-{layout}-acceptance.json', count)
        p = r['reference_provenance']
        assert p['cases_sha256'] == sha(ROOT/'compatibility/stream-union-cases.json')
        assert p['resolved_sha256'] == sha(OUT/'flink-stream-union-resolved-cases.json')
        assert p['reference_sha256'] == sha(OUT/'flink-stream-union-reference.json')
        assert p['runner_source_sha256'] == sha(ROOT/'compatibility/flink-2.0-runner/src/main/java/dev/lume/Reference.java')
        assert p['runner_class_sha256'] == sha(ROOT/'compatibility/flink-2.0-runner/target/classes/dev/lume/Reference.class')
        for path, digest in {**p['fixture_sha256'], **p['jars_sha256']}.items():
            assert sha(path) == digest
        idle(r['worker_evidence']['idle_workers'])
    accepted('kafka-stream-union-acceptance.json', 21)
    accepted('stream-union-acceptance.json', 9)
    accepted('input-gate-acceptance.json', 8)
    valve = accepted('flink-input-gate-acceptance.json')
    assert valve['trace_count'] == 36 and valve['compared_progress_steps'] == 4128
    assert valve['probe_binary_sha256'] == sha(ROOT/'target/debug/examples/input_gate_trace')
    browser = accepted('network21-browser.json')
    idle(browser['worker_evidence']['idle_workers'])
    assert (ROOT/browser['screenshot']).is_file()
    for name, count in [('barrier',6),('pipeline',11),('coordinator',18),('durable-controls',18),('sql-journal',12),('automatic-batch',22),('local',9)]:
        accepted(name+'-acceptance.json', count, bound=False)

    rust = (OUT/'network21-rust.log').read_text()
    tests = sum(int(n) for n in re.findall(r'test result: ok\. (\d+) passed', rust))
    assert tests == 299 and 'test result: FAILED' not in rust
    for name in ['source_global_rounds_are_fenced_and_queue_the_ack_race_idempotently',
                 'source_initialization_selection_and_global_marker_have_exact_identity',
                 'v3_multi_task_journal_preserves_graph_and_restart_placements',
                 'multi_task_terminal_reconciliation_keeps_the_legacy_compute_placement',
                 'multi_task_journal_rejects_rehashed_downgrade_and_invalid_graph_facts']:
        assert name+' ... ok' in rust
    assert (OUT/'network21-fmt.log').read_text() == ''
    assert 'Finished' in (OUT/'network21-clippy.log').read_text()
    assert 'Cluster modules passed' in (OUT/'network21-architecture.log').read_text()
    assert 'built in' in (OUT/'network21-web-build.log').read_text()
    regular = (OUT/'network21-regular-browser-isolated.log').read_text()
    assert '12 passed' in regular and '38 skipped' in regular
    for name in ['network21-browser.log','network21-control-recovery.log','network21-acceptance.log',
                 'network21-whole-regression.log','network21-input-gate-regression.log',
                 'network21-coordinator-regression.log','network21-controls-regression.log',
                 'network21-sql-journal-regression.log','network21-batch-regression.log']:
        text = (OUT/name).read_text()
        assert 'Traceback (most recent call last)' not in text, name

    previous = read('multi-source-summary.json')
    frozen = ['crates/lume-engine/src/plan_wire.rs','crates/lume-engine/src/checkpoint.rs',
              'crates/lume-cluster/src/protocol.rs','crates/lume-sql/src/lib.rs']
    for path in frozen:
        assert sha(ROOT/path) == previous['source_sha256'][path], path
    fleet = read('network21-preview-fleet.json')
    assert fleet['binary_sha256'] == binary and fleet['network_multi_source_deployment']
    live = []
    for kind in ['workers','coordinators']:
        assert len(fleet[kind]) == (3 if kind == 'workers' else 5)
        for e in fleet[kind]:
            proc = pathlib.Path('/proc')/str(e['pid'])
            assert sha(proc/'exe') == binary
            assert proc.joinpath('stat').read_text().rsplit(')',1)[1].split()[19] == e['start_ticks']
            assert str(proc.joinpath('cwd').resolve()) == e['cwd']
            assert proc.joinpath('cmdline').read_bytes().split(b'\0')[:-1] == [a.encode() for a in e['argv']]
            if kind == 'workers':
                info = api(e['port'],'/rpc/v1/info')
                idle([info])
                assert api(e['port'],'/rpc/v21/info')['multi_source_streaming'] is True
            else:
                jobs = api(e['port'],'/api/v1/jobs')['items']
                assert all(j['state'] in ['succeeded','stopped','cancelled','failed'] for j in jobs)
            live.append({'port':e['port'],'pid':e['pid'],'exe_sha256':binary})

    paths = [ROOT/'Cargo.toml',ROOT/'Cargo.lock',ROOT/'README.md',ROOT/'compatibility/features.json',ROOT/'examples/union-stream.sql',ROOT/'examples/union-all-batch.sql']
    paths += sorted((ROOT/'crates').rglob('*.rs')) + sorted((ROOT/'crates').rglob('Cargo.toml'))
    paths += sorted((ROOT/'docs').glob('*.md'))
    paths += [ROOT/'scripts'/n for n in ['multi_source_network_acceptance.py','network_checkpoint_compatibility.py',
        'network_control_recovery.py','network21_summary.py','concurrent_relational_acceptance.py',
        'flink_stream_union_acceptance.py','kafka_stream_union_cases.py','parallel_batch_acceptance.py',
        'stream_union_browser.py','stream_union_acceptance.py','check_architecture.py']]
    paths += [ROOT/'web/lume-console/src/main.tsx',ROOT/'web/lume-console/tests/stream-union.spec.ts']
    summary = {
        'at':datetime.datetime.now(datetime.timezone.utc).isoformat(), 'status':'passed_scoped_network_acceptance',
        'full_p0_p7_complete':False, 'network_multi_source_deployment':True, 'global_epoch_on_wire':True,
        'scope':'up to 64 raw Source tasks, one stateful Compute, v21 all-Ready/zero-cut/global Barrier, CPF9, durable job journal v3 and full-graph recovery on shared local storage',
        'binary_sha256':binary, 'historical_binary_sha256':compat['historical_sha256'], 'rust_tests':tests,
        'fmt':'passed','clippy':'passed','architecture':'passed','frontend':'build and actual browser passed',
        'native_scenarios':16,'terminal_control_recovery_scenarios':2,'malformed_deployments':13,
        'bidirectional_historical_network_recovery':2,'flink_sql_checks':161,'kafka_checks':21,
        'browser':{'regular_passed':12,'regular_skipped':38,'dedicated_multi_source_passed':1},
        'contracts':{'network':21,'durable_job_journal':3,'plan':6,'checkpoint_payload':9,'old_frozen_sources_unchanged':frozen},
        'reports':reports,'live_previews':live,'preview_fleet':'network21-preview-fleet.json',
        'verification_observations':[
            'An additional regular-suite run was mistakenly pointed at the durable preview: four failures involved local-only assumptions (single checkpoint, first checkpoint has disk state, bounded relational durable admission). Its log is retained as network21-regular-browser.log; the supported isolated local baseline and dedicated durable multi-Source browser pass separately.',
            'A terminal reconciliation Compute has no graph task_id. The journal initially rejected it; the production validation was corrected and a Rust regression plus real Stop/Cancel decision SIGKILL cases now pass.',
            'The automatic-batch test still expected a pre-integer-AVG float. It now asserts BIGINT and 10 for AVG(BIGINT 1..20), consistent with the previously verified Flink 2.0 integer AVG contract.'
        ],
        'remaining':['streaming joins and stateful private branches','relational event-time window lineage',
            'shared streaming CTE','multiple stateful Compute participants and Hash/Broadcast streaming exchange',
            'checkpoint abort/subsumption','cross-machine storage and HA fencing','full P0-P7'],
        'frontend_sha256':{str(p.relative_to(ROOT)):sha(p) for p in sorted((ROOT/'web/lume-console/dist').rglob('*')) if p.is_file()},
        'source_sha256':{str(p.relative_to(ROOT)):sha(p) for p in paths},
        'log_sha256':{p.name:sha(p) for p in sorted(OUT.glob('network21-*.log')) if p.name != 'network21-summary.log'},
    }
    assert sha(BIN) == binary
    (OUT/'network21-summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
    print('Scoped v21 accepted: 299 Rust, 18 network/control scenarios, 161 Flink SQL, 21 Kafka; full P0-P7 remains incomplete')


if __name__ == '__main__':
    main()
