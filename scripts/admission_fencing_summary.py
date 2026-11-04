#!/usr/bin/env python3
"""Audit native30 evidence, immutable cuts and the actual current preview/build."""
import datetime
import hashlib
import json
from pathlib import Path
import re

from admission_fencing_acceptance import READ_GATE, VALIDATION_BYTES
from worker_stages_acceptance import ROOT, OUT, request
from change_task_acceptance import sha


def digest(value):
    return hashlib.sha256(json.dumps(value, separators=(',', ':'), ensure_ascii=False).encode()).hexdigest()


def main():
    binary = sha(ROOT / 'target/debug/lume')
    names = ['acceptance', 'interop', 'browser-acceptance', 'cli-acceptance',
             'flink-acceptance', 'regressions', 'legacy-api', 'workers']
    paths = {n: OUT / f'admission-fencing-{n}.json' for n in names}
    reports = {n: json.loads(p.read_text()) for n, p in paths.items()}
    for name, report in reports.items():
        assert report['status'] == 'passed' and report['binary_sha256'] == binary, name
    artifacts = {str(p): sha(p) for p in paths.values()}
    core = reports['acceptance']
    assert [c['case'] for c in core['checks']] == [
        'retired-ticket-fences-delayed-deploy', 'validation-reservation-and-honest-retirement',
        'durable-owner-retires-in-transit-attempt', 'whole-graph-preflight-before-ticket-or-source',
        'lost-prepare-response-retries-same-ticket']
    delayed, validation, durable, preflight, lost = core['checks']
    assert delayed['killed']['executable_sha256'] == binary
    assert delayed['replacement']['attempt_id'] != delayed['deployment']['task']['placement']['participants'][0]['attempt_id']
    assert delayed['retirement']['done'] and delayed['retirement']['fenced']
    assert delayed['late_responses'] and all(r['status'] == 409 for r in delayed['late_responses'])
    assert delayed['expired_heartbeat']['renewed'] == 0
    assert validation['capabilities']['validation_reserved_bytes'] == VALIDATION_BYTES
    assert validation['accepted']['active_tasks'] == 1 and validation['accepted']['reserved_bytes'] >= VALIDATION_BYTES
    assert validation['validation_status']['validating']
    assert not validation['validation_status']['task']['report']['events']
    for name in ['retiring', 'expired_retirement']:
        v = validation[name]
        assert v['fenced'] and v['validating'] and not v['done']
    assert validation['retired']['done'] and validation['expired_heartbeat']['renewed'] == 0
    events = validation['malformed_restore_status']['task']['report']['events']
    assert any(e['event']['type'] == 'failed' for e in events)
    assert all(e['event']['type'] != 'started' for e in events)
    for p, h in validation['source_files'].items():
        assert sha(p) == h
        artifacts[p] = h
    assert durable['admitted']['version'] == 7 and durable['sql_registry']['version'] == 6
    assert durable['killed']['executable_sha256'] == binary
    assert durable['recovered']['id'] == durable['job'] and durable['recovered']['state'] == 'succeeded'
    assert durable['late_responses'] and all(r['status'] == 409 for r in durable['late_responses'])
    assert preflight['failed']['error']['code'] == 'ResourceExhausted'
    assert not preflight['failed']['placements'] and not preflight['failed']['checkpoints']
    assert lost['requests'][0] == lost['requests'][1] and lost['replies'][0] == lost['replies'][1]
    root = Path(core['evidence_root'])
    assert (root / 'read-gate.c').read_text() == READ_GATE
    assert sha(root / 'read-gate.so') == core['read_gate_sha256']
    for p in [root / 'read-gate.c', root / 'read-gate.so', Path(validation['gate'])]:
        artifacts[str(p)] = sha(p)

    interop = reports['interop']['checks']
    assert len(interop) == 4
    assert interop[0]['old_sha256'] == sha(OUT / 'lume-pre-admission-fencing')
    assert all(not p['attempt_id'].startswith('a30-') for p in interop[0]['resumed']['placements'])
    for c in interop[1:]:
        assert c['rejection']['returncode'] != 0
    assert all(not p['attempt_id'].startswith('a30-') for p in interop[3]['done']['placements'])
    assert len(reports['legacy-api']['checks']) == 3
    browser = reports['browser-acceptance']
    broot = Path(browser['evidence_root'])
    b = json.loads((broot / 'browser-result.json').read_text())
    assert b['status'] == 'passed' and not b['page_errors']
    assert browser['coordinator_kill']['executable_sha256'] == binary
    assert browser['coordinator_kill']['pid'] != browser['new_coordinator_pid']
    assert all(p['attempt_id'].startswith('a30-') for p in b['done']['placements'])
    assert sorted(p['process_id'] for p in b['done']['placements']) == sorted(browser['worker_pids'])
    assert all(w['active_tasks'] == 0 and w['reserved_bytes'] == 0 for w in browser['idle'])
    assert sha(browser['log']) == browser['log_sha256'] and '1 passed' in Path(browser['log']).read_text()
    for name in ['desktop.png', 'mobile.png', 'browser-result.json', 'recon.txt', 'recon.png']:
        p = broot / name
        artifacts[str(p)] = sha(p)
    cli = reports['cli-acceptance']
    assert cli['done']['metrics']['input_rows'] == '96' and not cli['replay']['placements']
    assert all(p['attempt_id'].startswith('a30-') for p in cli['done']['placements'])
    assert json.loads(cli['restore_stdout'])['id'] == json.loads(cli['second_restore_stdout'])['id']
    automatic = reports['workers']['checks']
    assert [c['case'] for c in automatic] == ['automatic-source', 'automatic-compute']
    for c in automatic:
        assert c['killed']['executable_sha256'] == binary and c['replacement_pid'] != c['killed']['pid']
        assert c['done']['metrics']['input_rows'] == '48' and c['done']['restart_count'] >= 1
        assert c['done']['id'] == c['before']['id']
        assert all(p['attempt_id'].startswith('a30-') for p in c['done']['placements'])
        assert all(p['active_tasks'] == 0 and p['reserved_bytes'] == 0 for p in c['idle'])

    flink = reports['flink-acceptance']
    assert flink['flink_version'] == '2.0.0' and not flink['full_sql_compatibility']
    assert flink['decision_checks'] and flink['reference_checks']
    assert {c['mode'] for c in flink['reference_checks']} == {'streaming', 'batch'}
    assert all(c['matched'] for c in flink['reference_checks'])
    for name in ['decisions_sha256', 'states_sha256', 'fixtures_sha256', 'jars_sha256', 'reports_sha256']:
        for p, h in flink[name].items():
            assert sha(p) == h, p
    for name in ['reference', 'cases', 'log']:
        assert sha(flink[name]) == flink[name + '_sha256']
    assert sha(ROOT / 'scripts/admission_fencing_flink.py') == flink['script_sha256']
    native_cuts = legacy_cuts = 0
    for p in flink['decisions_sha256']:
        d = json.loads(json.loads(Path(p).read_text())['payload'])
        if all(p['attempt_id'].startswith('a30-') for p in d['round']['participants']):
            native_cuts += 1
        else:
            legacy_cuts += 1
    assert native_cuts > 0 and legacy_cuts > 0

    journals, registries = {}, {}
    for name in ['acceptance', 'interop', 'browser-acceptance', 'workers']:
        root = Path(reports[name]['evidence_root'])
        for p in root.rglob('durable-job.json'):
            e = json.loads(p.read_text())
            assert e['version'] in [6, 7]
            ticketed = e['version'] == 7
            assert (e['job'].get('admission_profile') == 30) == ticketed
            domain = 'ticketed_change_stages' if ticketed else 'raw_sources_multiple_change_computes'
            assert digest([e['version'], domain, e['job'], e['controls']]) == e['sha256']
            journals[str(p)] = sha(p)
        for p in root.rglob('sql-registry.json'):
            e = json.loads(p.read_text())
            assert e['version'] in [5, 6]
            ticketed = e['version'] == 6
            assert (e['registry'].get('admission_profile') == 30) == ticketed
            domain = 'ticketed_sql_change_stages' if ticketed else 'sql_change_stages'
            assert digest([e['version'], domain, e['registry']]) == e['sha256']
            registries[str(p)] = sha(p)
    assert journals and registries
    reg = reports['regressions']
    assert len(reg['reports']) == 14 and reg['ui']['passed'] == 12
    for c in reg['reports']:
        assert c['runner_binary_sha256'] == binary
        assert sha(c['report']) == c['report_sha256'] and sha(c['log']) == c['log_sha256']
        assert sha(OUT / c['original']) == c['historical_sha256']
        assert json.loads(Path(c['report']).read_text())['status'] == 'passed'
    assert sha(reg['ui']['log']) == reg['ui']['log_sha256']
    rust = (OUT / 'admission-fencing-rust-tests.log').read_text()
    count = sum(map(int, re.findall(r'test result: ok\. (\d+) passed', rust)))
    assert count == 408 and 'test result: FAILED' not in rust
    for name in ['revoked_attempt_cannot_admit_delayed_deployment_even_after_request_is_reissued',
                 'retirement_waits_for_actual_task_insertion_then_fences_all_retries',
                 'lease_expiry_cannot_be_resurrected_and_reaping_releases_capacity',
                 'durable_root_pins_admission_profile_without_upgrading_old_job_or_sql_bytes',
                 'checksum_valid_profile_downgrade_and_job_registry_disagreement_fail_closed']:
        assert name + ' ... ok' in rust
    for name in ['build', 'clippy']:
        s = (OUT / f'admission-fencing-{name}.log').read_text()
        assert 'Finished' in s and not re.search(r'^(error|warning):', s, re.M)
    assert not (OUT / 'admission-fencing-fmt.log').read_text().strip()
    assert 'Cluster modules passed' in (OUT / 'admission-fencing-architecture.log').read_text()
    assert 'built in' in (OUT / 'admission-fencing-web-build.log').read_text()
    for name in ['rust-tests', 'build', 'clippy', 'fmt', 'architecture', 'web-build']:
        p = OUT / f'admission-fencing-{name}.log'
        artifacts[str(p)] = sha(p)
    preview_path = OUT / 'admission-fencing-preview-fleet.json'
    preview = json.loads(preview_path.read_text())
    assert preview['status'] == 'ready' and preview['binary_sha256'] == binary
    assert len(preview['processes']) == 6
    for p in preview['processes']:
        proc = Path('/proc') / str(p['pid'])
        assert sha(proc / 'exe') == binary and (proc / 'stat').read_text().split()[21] == p['start_ticks']
        assert (proc / 'cmdline').read_bytes().split(b'\0')[:-1] == [a.encode() for a in p['argv']]
    cluster = request(preview['url'] + '/api/v1/cluster')
    assert cluster['capabilities']['admission_fencing'] and cluster['capabilities']['durable_sql']
    workers = request(preview['url'] + '/api/v1/workers')['items']
    assert len(workers) == 5 and all(w['active_tasks'] == 0 and w['reserved_bytes'] == '0' for w in workers)
    for p in preview['processes'][:5]:
        assert request(p['url'] + '/rpc/v30/info')['tickets'] == 0
    artifacts[str(preview_path)] = sha(preview_path)
    race = OUT / 'admission-fencing-legacy-race.json'
    old = json.loads(race.read_text())
    assert old['status'] == 'reproduced' and old['binary_sha256'] == sha(OUT / 'lume-pre-admission-fencing')
    artifacts[str(race)] = sha(race)
    repro_log = OUT / 'admission-fencing-reproduce-current.log'
    reproduced = Path(repro_log.read_text().strip().split()[-1])
    repro = json.loads(reproduced.read_text())
    assert repro['status'] == 'reproduced' and repro['binary_sha256'] == old['binary_sha256']
    assert repro['late_status'] == 200 and repro['post_retirement_info']['active_tasks'] == 1
    artifacts[str(repro_log)] = sha(repro_log)
    artifacts[str(reproduced)] = sha(reproduced)
    sources = {str(p.relative_to(ROOT)): sha(p)
               for folder in ['crates', 'scripts', 'docs', 'examples', 'web/lume-console/src', 'web/lume-console/tests']
               for p in (ROOT / folder).rglob('*')
               if p.is_file() and p.suffix in ['.rs', '.py', '.toml', '.md', '.sql', '.tsx', '.ts', '.css']}
    for name in ['Cargo.toml', 'Cargo.lock', 'compatibility/features.json', 'docs/flink-baseline.json',
                 'web/lume-console/package.json', 'web/lume-console/package-lock.json', 'web/lume-console/playwright.config.ts']:
        sources[name] = sha(ROOT / name)
    report = {'status': 'passed', 'scope': 'supported native30 change_stages admission and retirement, validating-task resources, ticket leases and durable recovery; shared local filesystem',
              'full_goal_complete': False, 'accepted_at': datetime.datetime.now(datetime.timezone.utc).isoformat(),
              'binary_sha256': binary, 'previous_binary_sha256': sha(OUT / 'lume-pre-admission-fencing'),
              'rust_tests': count, 'process_case_groups': 5, 'historical_guards': 4, 'browser_reboot_cases': 1,
              'automatic_worker_recovery_cases': 2,
              'legacy_api_cases': 3, 'legacy_regression_groups': 14, 'legacy_console_tests': 12,
              'flink_mode_checks': len(flink['reference_checks']), 'global_decisions': len(flink['decision_checks']),
              'native30_decisions': native_cuts, 'legacy29_decisions': legacy_cuts, 'state_artifacts': len(flink['states_sha256']),
              'job_journals_sha256': journals, 'sql_registries_sha256': registries,
              'artifacts_sha256': artifacts, 'source_sha256': sources,
              'console_assets_sha256': {str(p.relative_to(ROOT)): sha(p) for p in (ROOT / 'web/lume-console/dist').rglob('*') if p.is_file()},
              'preview_url': preview['url'], 'remaining': ['full SQL/P0-P7 coverage', 'state partitioning/rescale and Hash/Broadcast exchanges',
                'shared stream producers, Upsert, Kafka/external change Sinks and window retractions',
                'cross-machine storage, HA consensus and bounded retention/reclamation', 'general automatic layout selection']}
    (OUT / 'admission-fencing-summary.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps({k: report[k] for k in ['status', 'binary_sha256', 'rust_tests', 'process_case_groups',
                     'historical_guards', 'global_decisions', 'flink_mode_checks', 'preview_url', 'full_goal_complete']}), flush=True)


if __name__ == '__main__':
    main()
