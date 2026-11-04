#!/usr/bin/env python3
"""Bind global decision component gates and retained evidence to this build."""
import datetime
import json
from pathlib import Path
import re
from global_change_stages_acceptance import ROOT, OUT, sha, digest, flow


def main():
    binary = sha(ROOT/'target/debug/lume')
    accept_path = OUT/'global-change-stages-acceptance.json'
    accepted = json.loads(accept_path.read_text())
    assert accepted['status'] == 'passed' and accepted['scenario_count'] == 10
    assert accepted['full_goal_complete'] is False and accepted['distributed_change_stages_enabled'] is False
    assert accepted['test_binary_sha256'] == sha(accepted['test_binary'])
    for p, h in accepted['source_sha256'].items(): assert sha(ROOT/p) == h
    assert accepted['script_sha256'] == sha(ROOT/'scripts/global_change_stages_acceptance.py')
    assert accepted['log_sha256'] == sha(accepted['log'])
    assert '9 passed; 0 failed' in Path(accepted['log']).read_text()
    assert len(accepted['decisions_sha256']) == 26 and len(accepted['state_sha256']) == 156
    root = Path(accepted['evidence_root'])
    for p, h in accepted['decisions_sha256'].items():
        p = Path(p)
        assert p.is_relative_to(root) and sha(p) == h
        e = json.loads(p.read_text())
        assert e['version'] == 1 and e['profile'] == 'sql_change_stages_manifest'
        import hashlib
        assert hashlib.sha256(e['payload'].encode()).hexdigest() == e['sha256']
        d = json.loads(e['payload'])
        spec = digest([1, 'sql_change_stages', d['spec']])
        identity = digest([1, 'change_stages_round', spec, d['round']])
        for source in d['sources']: assert source['round_sha256'] == identity
        for stage in d['stages']: assert stage['round_sha256'] == identity
        output = d['stages'][-1]['output']
        records = []
        for f in output['files']:
            target = Path(f['path'])
            if not target.exists(): target = Path(output['prepared']['pending'])
            assert sha(target) == f['sha256']
            for line in target.read_text().splitlines():
                r = json.loads(line)
                records.append(({'+I': 0, '-U': 1, '+U': 2, '-D': 3}[r['op']], r['values']))
        assert flow(records) == output['flow'] == d['stages'][-1]['state']['flows']['output']
    for p, h in accepted['state_sha256'].items(): assert Path(p).is_relative_to(root) and sha(p) == h
    for scenario in accepted['checks']:
        assert sha(scenario['scenario']) == scenario['scenario_sha256']
    flink_path = OUT/'global-change-stages-flink-acceptance.json'
    flink = json.loads(flink_path.read_text())
    assert flink['status'] == 'passed' and flink['reference_cases'] == 6 and flink['decision_mode_checks'] == 52
    assert {(c['decision'], c['mode']) for c in flink['checks']} == {(p, mode) for p in accepted['decisions_sha256'] for mode in ['streaming', 'batch']}
    assert all(c['matched'] for c in flink['checks'])
    for p, h in flink['jars_sha256'].items(): assert sha(p) == h
    for p, h in flink['fixture_sha256'].items(): assert sha(p) == h
    for key in ['reference', 'cases', 'log']: assert sha(flink[key]) == flink[key+'_sha256']
    assert sha(ROOT/'compatibility/flink-2.0-runner/src/main/java/dev/lume/Reference.java') == flink['runner_source_sha256']
    assert sha(ROOT/'compatibility/flink-2.0-runner/target/classes/dev/lume/Reference.class') == flink['runner_class_sha256']
    assert flink['script_sha256'] == sha(ROOT/'scripts/global_change_stages_flink.py')
    regressions_path = OUT/'global-change-stages-regressions.json'
    reg = json.loads(regressions_path.read_text())
    assert reg['status'] == 'passed' and reg['binary_sha256'] == binary
    assert [r['name'] for r in reg['reports']] == ['network', 'historical', 'native', 'legacy', 'graph']
    for r in reg['reports']:
        assert sha(r['report']) == r['report_sha256'] and sha(r['log']) == r['log_sha256']
        assert r['runner_binary_sha256'] == binary
        assert sha(OUT/r['original']) == r['historical_sha256']
        data = json.loads(Path(r['report']).read_text())
        assert data['status'] == 'passed'
        declared = data.get('binary_sha256', data.get('main_binary_sha256'))
        assert declared is None or declared == binary
    rust = (OUT/'global-change-stages-rust.log').read_text()
    assert 'FAILED' not in rust and 'error:' not in rust
    total = sum(int(n) for n in re.findall(r'test result: ok\. (\d+) passed', rust))
    assert total == 388
    clippy = (OUT/'global-change-stages-clippy.log').read_text()
    assert 'Finished' in clippy and 'error:' not in clippy
    assert (OUT/'global-change-stages-format.log').read_text() == ''
    assert (OUT/'global-change-stages-architecture.log').read_text().count('passed:') == 4
    for kind in ['main', 'examples']:
        assert 'Finished' in (OUT/f'global-change-stages-{kind}-build.log').read_text()
    files = [accept_path, flink_path, regressions_path] + [OUT/f'global-change-stages-{name}.log' for name in ['rust', 'clippy', 'format', 'architecture', 'main-build', 'examples-build']]
    report = {'status': 'passed', 'scope': 'global SQL cut collection, durable single decision and root log components; no public multi-Compute admission',
              'full_goal_complete': False, 'distributed_change_stages_enabled': False,
              'accepted_at': datetime.datetime.now(datetime.UTC).isoformat(), 'binary_sha256': binary,
              'previous_binary_sha256': sha(OUT/'lume-pre-global-stages'),
              'rust_tests': total, 'sigkill_scenarios': 10, 'global_decisions': 26, 'state_artifacts': 156,
              'flink_reference_cases': 6, 'flink_decision_mode_checks': 52, 'legacy_regression_groups': 5,
              'reports_sha256': {str(p): sha(p) for p in files},
              'source_sha256': {str(p.relative_to(ROOT)): sha(p) for folder in ['crates', 'scripts'] for p in sorted((ROOT/folder).rglob('*')) if p.suffix in ['.rs', '.py']},
              'remaining': ['Worker admission and recovery descriptor', 'mixed Source21/RowOp28 task input drivers',
                            'global Ready/Barrier release and pre-input controls', 'durable deployment/control lifecycle and native SQL/Restore/Console',
                            'state partitioning, changing external Sinks, window retractions, HA and remaining P0-P7']}
    (OUT/'global-change-stages-summary.json').write_text(json.dumps(report, indent=2)+'\n')
    print(json.dumps({k: report[k] for k in ['status', 'rust_tests', 'sigkill_scenarios', 'global_decisions', 'state_artifacts', 'flink_decision_mode_checks', 'legacy_regression_groups', 'binary_sha256']}))


if __name__ == '__main__':
    main()
