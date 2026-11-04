#!/usr/bin/env python3
"""Independently bind network SQL evidence to native cuts, journals and this build."""
import datetime
import collections
import json
import re
from pathlib import Path
from change_task_acceptance import sha, physical
from flink_expression_acceptance import normalized_type, normalized_row
from change_sql_summary import audit, digest, idle
from durable_changes_summary import result

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'


def main():
    binary = sha(ROOT/'target/debug/lume')
    names = ['network-changes-acceptance.json', 'network-changes-browser-acceptance.json', 'network-changes-regressions.json', 'network-changes-cli-acceptance.json', 'network-changes-historical-acceptance.json']
    reports = {name: json.loads((OUT/name).read_text()) for name in names}
    for report in reports.values():
        assert report['status'] == 'passed' and report['binary_sha256'] == binary
    acceptance, browser, regressions, cli, historical = [reports[n] for n in names]
    cases = {c['case']: c for c in acceptance['cases']}
    assert len(cases) == len(acceptance['cases']) == 13
    assert set(cases) == {'pipeline','durable-pipeline','kill-source','kill-compute','interop','guards',
        'coordinator-checkpoint','coordinator-savepoint','coordinator-stop','coordinator-cancel',
        'pre-input-stop','pre-input-cancel','oracle'}
    # This evidence auditor can be completed after the API run; it is not a runtime build input.
    for path, expected in acceptance['source_sha256'].items():
        if path not in ['scripts/network_changes_summary.py','scripts/network_changes_regressions.py']: assert sha(ROOT/path) == expected, path
    for case in cases.values():
        if 'idle_workers' in case: idle(case['idle_workers'])
    for mode in ['pipeline','durable-pipeline']:
        case = cases[mode]
        result(case['stopped']); result(case['done']); result(case['replay'])
        assert case['done']['metrics']['input_rows'] == '240'
        assert sorted(p['task_id'] for p in case['done']['placements']) == [0,1,2]
        assert len({p['process_id'] for p in case['done']['placements']}) == 3
        assert case['replay']['graph']['nodes'][0]['label'] == 'Reconcile'
    historic = cases['durable-pipeline']['historical_journal_rejection']
    assert historic['sha256'] == sha(OUT/'lume-pre-network-changes') and 'journal version' in historic['stderr']
    for case in [cases['kill-source'],cases['kill-compute']]:
        assert case['killed']['exe_sha256'] == binary and case['done']['restart_count'] == 1
        result(case['done'])
    for name in ['coordinator-checkpoint','coordinator-savepoint','coordinator-stop','coordinator-cancel']:
        c = cases[name]
        assert c['killed']['exe_sha256'] == binary
        result(c['done'])
    for name in ['pre-input-stop','pre-input-cancel']:
        c = cases[name]
        assert c['killed']['exe_sha256'] == binary
        assert c['done']['metrics']['input_rows'] == c['done']['metrics']['output_rows'] == '0'
        assert len(c['pinned_sources_sha256']) == 2
        for path, expected in c['pinned_sources_sha256'].items(): assert sha(path) == expected
    interop = cases['interop']
    assert [s['layout'] for s in interop['stages']] == ['local','pipeline','whole','pipeline']
    assert interop['historical_reader_sha256'] == sha(OUT/'lume-pre-network-changes')
    for stage in interop['stages']: result(stage['done'])
    assert historical['historical_binary_sha256'] == sha(OUT/'lume-pre-network-changes')
    assert historical['script_sha256'] == sha(ROOT/'scripts/network_changes_historical_acceptance.py')
    assert all(w['exe_sha256'] == historical['historical_binary_sha256'] for w in historical['writers'])
    for path, expected in historical['historical_decisions_sha256'].items(): assert sha(path) == expected
    result(historical['stopped']); result(historical['done']); idle(historical['idle_workers'])
    guards = cases['guards']
    assert len(guards['checks']) == 16 and guards['old_rejection']['code'] == 'UnsupportedFeature'
    idle(guards['evidence']['idle_workers']); idle(guards['old_workers']['idle_workers'])
    oracle = cases['oracle']
    assert len(oracle['checks']) == 14
    proof = oracle['reference_provenance']
    assert proof['cases_sha256'] == sha(ROOT/'compatibility/change-sql-cases.json')
    assert proof['reference_sha256'] == sha(OUT/'change-sql-oracle/reference.json')
    for path, expected in proof['jars_sha256'].items(): assert sha(path) == expected
    reference = json.loads((OUT/'change-sql-oracle/reference.json').read_text())
    assert reference['flink_version'] == '2.0.0' and len(reference['results']) == 28
    index = {(r['id'],r['mode']):r for r in reference['results']}
    for check in oracle['checks']:
        job, want = check['done'], index[(check['id'],'streaming')]
        assert want['accepted']
        types = [normalized_type(f['type']) for f in job['schema']]
        assert types == [normalized_type(f['type']) for f in want['schema']]
        assert [(f['name'],f['nullable']) for f in job['schema']] == [(f['name'],f['nullable']) for f in want['schema']]
        expected = collections.Counter()
        for row in want['rows']:
            expected[normalized_row(row['values'],types)] += 1 if row['kind'].startswith('+') else -1
        actual = collections.Counter(normalized_row(row,types) for row in job['rows'])
        assert actual == +expected
        logged, changes = physical(job['output_files'])
        assert collections.Counter({normalized_row(row,types): n for row,n in logged.items()}) == actual
        assert changes == int(job['metrics']['output_rows'])

    # Audit all retained decisions, not only the latest point reported by the API.
    roots = [Path(acceptance['evidence_root']), Path(browser['evidence_root']), Path(historical['evidence_root'])]
    decisions, journals = {}, {}
    for root in roots:
        for path in sorted(root.rglob('change-task-*.json')):
            d = audit(path, 'sql_change_task')
            assert d['sources']['rows'] == d['sources']['input_rows']
            assert all(s['max_event'] is None and s['watermark'] is None for s in d['sources']['inputs'])
            decisions[str(path)] = sha(path)
        for path in root.rglob('durable-job.json'):
            e = json.loads(path.read_text()); j = e['job']
            assert e['version'] == 5 and j['layout'] == 'source_compute' and j['plan']['wire_version'] == 9
            assert e['sha256'] == digest([5,'raw_sources_one_change_compute',j,e['controls']])
            n = sum(not node['inputs'] for node in j['plan']['kernel']['nodes'])
            assert n > 0
            for placements in [j['placements']] + [r['previous_placements'] for r in j['restarts']]:
                assert len(placements) <= n+1
                if len(placements) == 1 and placements[0].get('task_id') is None:
                    assert j['last_point'] and placements[0]['role'] == 'compute'
                else:
                    ids = [p['task_id'] for p in placements]
                    assert len(ids) == len(set(ids))
                    assert all(0 <= p['task_id'] <= n and p['role'] == ('compute' if p['task_id'] == n else 'source') for p in placements)
            journals[str(path)] = sha(path)
        for path in root.rglob('sql-registry.json'):
            e = json.loads(path.read_text())
            assert e['version'] == 4 and e['sha256'] == digest([4,'sql_change_task',e['registry']])
            journals[str(path)] = sha(path)
    for parent in {Path(p).parent for p in decisions}:
        points = [json.loads(json.loads(p.read_text())['payload']) for p in sorted(parent.glob('change-task-*.json'))]
        assert [p['id'] for p in points] == list(range(1,len(points)+1))
        assert points[0]['kind'] == 'checkpoint' and points[0]['sources']['input_rows'] == 0
    assert len(browser['jobs']) == 2 and browser['restart']['killed']['exe_sha256'] == binary
    idle(browser['worker_evidence']['idle_workers'])
    for job in browser['jobs']: result(job)
    for path, expected in browser['screenshots_sha256'].items(): assert sha(OUT/path) == expected
    assert [r['name'] for r in regressions['reports']] == ['whole','local','durable','legacy','multi-source','cpf9','windows','inner']
    for r in regressions['reports']:
        assert r['runner_binary_sha256'] == binary
        assert sha(r['report']) == r['report_sha256'] and sha(r['log']) == r['log_sha256']
        assert sha(OUT/r['original']) == r['historical_sha256']
    assert regressions['ui']['passed'] == 12 and regressions['ui']['specialized_skipped'] == 42
    assert cli['endpoint'] == 'http://127.0.0.1:8161' and len(cli['checks']) == 4
    fleet_path = OUT/'network-changes-preview-fleet.json'
    fleet = json.loads(fleet_path.read_text())
    assert fleet['binary_sha256'] == binary and len(fleet['processes']) == 4
    for process in fleet['processes']:
        proc = Path('/proc')/str(process['pid'])
        assert sha(proc/'exe') == process['exe_sha256'] == binary
        assert proc.joinpath('stat').read_text().split(') ',1)[1].split()[19] == process['start_ticks']
        assert [a.decode() for a in proc.joinpath('cmdline').read_bytes().split(b'\0')[:-1]] == process['argv']
        assert proc.joinpath('cwd').resolve() == ROOT
    for check in cli['checks']:
        job = check.get('job')
        if job and job['checkpoint_scope'] == 'multi_source_change_aligned':
            d = audit(job['checkpoints'][-1]['location'], 'sql_change_task')
            assert d['sources']['input_rows'] == 40 and len(job['placements']) == 3
    assert 'Finished' in (OUT/'network-changes-console-build.log').read_text() or 'built in' in (OUT/'network-changes-console-build.log').read_text()
    rust = (OUT/'network-changes-rust.log').read_text()
    count = sum(map(int,re.findall(r'test result: ok\. (\d+) passed',rust)))
    assert count == 368 and 'test result: FAILED' not in rust
    assert 'change_topology_keeps_private_state_on_compute_and_raw_schemas_on_sources ... ok' in rust
    for gate in ['build','clippy']: assert 'Finished' in (OUT/f'network-changes-{gate}.log').read_text()
    assert 'Cluster modules passed' in (OUT/'network-changes-architecture.log').read_text()
    summary = {'status':'passed','full_goal_complete':False,'binary_sha256':binary,
        'accepted_at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'rust_tests':count,
        'case_groups':len(cases),'flink_cases':14,'regressions':8,
        'decisions':decisions,'journals':journals,
        'reports':{n:sha(OUT/n) for n in names},
        'validator_sha256':sha(Path(__file__)),
        'validator_at_api_snapshot_sha256':acceptance['source_sha256'].get('scripts/network_changes_summary.py'),
        'remaining':['RowOp transport between Compute tasks','partitioned streaming state',
            'Kafka/CDC and external changing Sinks','window retractions, shared streaming producers and Upsert',
            'retention/reclamation, HA and remaining P0–P7 capabilities']}
    fleet['status'] = 'accepted'
    fleet_path.write_text(json.dumps(fleet,indent=2)+'\n')
    summary['preview_fleet_sha256'] = sha(fleet_path)
    (OUT/'network-changes-summary.json').write_text(json.dumps(summary,indent=2)+'\n')
    print(f'{count} Rust; {len(cases)} groups; {len(decisions)} decisions; {len(journals)} journals audited')


if __name__ == '__main__': main()
