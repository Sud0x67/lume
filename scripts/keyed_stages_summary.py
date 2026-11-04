#!/usr/bin/env python3
"""Audit key-group component evidence without claiming public parallel SQL."""
import datetime
import hashlib
import json
from pathlib import Path
import re
from keyed_stages_acceptance import states, cut
from change_task_acceptance import ROOT, OUT, sha, physical


def main():
    accepted_path = OUT / 'keyed-stages-acceptance.json'
    flink_path = OUT / 'keyed-stages-flink-acceptance.json'
    accepted = json.loads(accepted_path.read_text())
    flink = json.loads(flink_path.read_text())
    assert accepted['status'] == flink['status'] == 'passed'
    assert not accepted['full_goal_complete']
    driver = accepted['driver_sha256']
    assert sha(accepted['driver_path']) == driver
    assert sha(ROOT / 'target/debug/examples/keyed_stages_process') == driver
    assert flink['driver_sha256'] == driver and flink['acceptance_sha256'] == sha(accepted_path)
    assert [c['case'] for c in accepted['checks']] == [f'{b}-{p}' for b in ['memory', 'disk']
            for p in ['inflight', 'prepared', 'committed', 'final']]
    state_files, artifacts = {}, {str(accepted_path): sha(accepted_path), str(flink_path): sha(flink_path)}
    expected_inputs = {name: ''.join(json.dumps(row) + '\n' for row in rows).encode()
                       for name, rows in accepted['inputs'].items()}
    rows_total = sum(map(len, accepted['inputs'].values()))
    for case in accepted['checks']:
        name = case['case']
        folder = Path(accepted['evidence_root']) / name
        captured = folder / 'observed-cut.json'
        assert cut(captured) == case['observed']
        artifacts[str(captured)] = sha(captured)
        assert case['killed']['executable_sha256'] == driver
        assert case['gate']['pid'] == case['killed']['pid']
        selected = case['selected']
        for key in ['selected', 'observed', 'final']:
            point = case[key]
            assert point['version'] == 1 and point['profile'] == 'keyed_stages_process_fixture'
            assert sum(s['delivered'] for s in point['sources']) == point['processed']
            assert all(s['state']['offset'] == s['delivered'] + len(s['pending']) for s in point['sources'])
            assert all(not s['pending'] for s in point['sources'] if s['ended'])
            for source in point['sources']:
                for file in source['state']['files']:
                    data = expected_inputs[Path(file['path']).stem]
                    assert file['size'] == len(data) and file['sha256'] == hashlib.sha256(data).hexdigest()
            for stage in point['state']['stages']:
                assert stage['profile'] == 'keyed_change_stage' and stage['routing_version'] == 1
                assert stage['max_parallelism'] == 8
                assert sum(f['count'] for f in stage['received']) == sum(f['count'] for f in stage['filtered']) + sum(f['count'] for g in stage['groups'] for f in g['routed'])
                for group in stage['groups']:
                    assert group['owner'] == group['key_group'] * stage['parallelism'] // 8
                    assert group['state']['version'] == 3
                    assert group['routed'] == group['state']['flows']['inputs']
            state_files.update(states(point['state']))
        if name.endswith(('inflight', 'prepared')):
            assert selected['processed'] == 0 and case['gate']['processed'] > 0
        elif name.endswith('committed'):
            assert selected['processed'] == case['gate']['processed'] > 0
            assert any(s['pending'] for s in selected['sources'])
        else:
            assert selected['final_cut'] and all(s['ended'] for s in selected['sources'])
            assert not (folder / 'a.json').exists() and not (folder / 'b.json').exists()
        for p, h in case['immutable_states_sha256'].items():
            assert sha(p) == h
        assert bool(case['working_caches_discarded']) == name.startswith('disk')
        for p in case['working_caches_discarded']:
            assert Path(p).read_bytes() == b'discarded uncommitted working cache'
        result, replay = case['result'], case['replay']
        assert result['processed'] == replay['processed'] == rows_total
        assert result['rows'] == replay['rows'] and result['latest'] == replay['latest']
        assert cut(result['latest']) == case['final']
        assert case['final']['final_cut']
        assert sha(result['output']) == result['output_sha256'] == replay['output_sha256']
        _, count = physical([result['output']])
        assert count == result['changes'] == replay['changes']
        assert any(len({owner for _, owner in groups}) > 1 for groups in result['group_owners'])
        for stage, groups in zip(case['final']['state']['stages'], result['group_owners']):
            for group, owner in groups:
                assert owner == (group * 5 // 8 if stage['parallelism'] > 1 else 0)
        for p in folder.glob('*.log'):
            artifacts[str(p)] = sha(p)
        for p in folder.glob('*-request.json'):
            artifacts[str(p)] = sha(p)
        artifacts[result['latest']] = sha(result['latest'])
        artifacts[result['output']] = sha(result['output'])
    assert state_files
    assert len(flink['checks']) == 16 and all(c['matched'] for c in flink['checks'])
    assert {c['mode'] for c in flink['checks']} == {'batch', 'streaming'}
    for field in ['reference', 'cases', 'log']:
        assert sha(flink[field]) == flink[field + '_sha256']
        artifacts[flink[field]] = sha(flink[field])
    for field in ['fixtures_sha256', 'jars_sha256']:
        for p, h in flink[field].items():
            assert sha(p) == h
    assert sha(ROOT / 'scripts/keyed_stages_flink.py') == flink['script_sha256']
    runner = ROOT / 'compatibility/flink-2.0-runner'
    assert sha(runner / 'src/main/java/dev/lume/Reference.java') == flink['runner_source_sha256']
    assert sha(runner / 'target/classes/dev/lume/Reference.class') == flink['runner_class_sha256']
    rust = (OUT / 'keyed-stages-rust.log').read_text()
    count = sum(map(int, re.findall(r'test result: ok\. (\d+) passed', rust)))
    assert count == 414 and 'test result: FAILED' not in rust
    tests = ['ownership_covers_nondivisible_ranges_and_does_not_change_key_groups_on_rescale',
             'keyed_prefixes_match_whole_program_with_updates_outer_joins_union_and_rescaling',
             'group_binding_routing_conservation_and_frozen_grammar_reject_corrupt_cuts',
             'filtered_input_cannot_hide_invalid_retractions_or_lose_deleted_group_history',
             'new_groups_after_one_source_eof_preserve_union_and_join_input_completion',
             'changed_interstage_payload_cannot_be_published_as_an_aligned_keyed_cut']
    assert all(name + ' ... ok' in rust for name in tests)
    for name in ['build', 'clippy']:
        content = (OUT / f'keyed-stages-{name}.log').read_text()
        assert 'Finished' in content and not re.search(r'^(warning|error):', content, re.M)
    assert not (OUT / 'keyed-stages-fmt.log').read_text().strip()
    assert 'Engine modules passed' in (OUT / 'keyed-stages-architecture.log').read_text()
    for name in ['rust', 'build', 'clippy', 'fmt', 'architecture', 'acceptance', 'flink-driver']:
        p = OUT / f'keyed-stages-{name}.log'
        artifacts[str(p)] = sha(p)
    sources = {str(p.relative_to(ROOT)): sha(p)
               for folder in ['crates', 'scripts', 'docs'] for p in (ROOT / folder).rglob('*')
               if p.is_file() and p.suffix in ['.rs', '.py', '.toml', '.md']}
    for name in ['Cargo.toml', 'Cargo.lock', 'compatibility/features.json']:
        sources[name] = sha(ROOT / name)
    previous = OUT / 'admission-fencing-summary.json'
    old = json.loads(previous.read_text())
    assert old['status'] == 'passed' and sha(OUT / 'lume-pre-keyed-stages') == old['binary_sha256']
    report = {'status': 'passed', 'scope': 'key-group routing, state fragments and rescale/recovery execution component; serial in one process; not public SQL or Worker parallel execution',
              'full_goal_complete': False, 'accepted_at': datetime.datetime.now(datetime.timezone.utc).isoformat(),
              'driver_sha256': driver, 'driver_path': accepted['driver_path'], 'rust_tests': count,
              'keyed_component_tests': 6, 'owned_process_cases': 8, 'flink_mode_case_checks': 16,
              'state_artifacts': len(state_files), 'state_artifacts_sha256': state_files,
              'artifacts_sha256': artifacts, 'source_sha256': sources,
              'previous_public_binary_sha256': old['binary_sha256'], 'previous_public_summary_sha256': sha(previous),
              'public_parallel_sql_delivered': False,
              'remaining': ['per-owner task execution and Hash/fanout Exchange with bounded credits',
                            'multi-instance aligned Barrier/EOF, actual Source cuts and global SQL commit',
                            'Worker admission/deployment, durable Job/SQL configuration, EXPLAIN and Console integration',
                            'real distributed failure/rescale acceptance and full SQL/P0-P7 requirements']}
    (OUT / 'keyed-stages-summary.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps({k: report[k] for k in ['status', 'driver_sha256', 'rust_tests', 'owned_process_cases',
                     'state_artifacts', 'flink_mode_case_checks', 'public_parallel_sql_delivered', 'full_goal_complete']}), flush=True)


if __name__ == '__main__':
    main()
