#!/usr/bin/env python3
"""Current-build regressions for raw Source/change Compute, preserving accepted history."""
import json
import os
from pathlib import Path
import re
import subprocess
from change_task_acceptance import sha

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'


def main():
    binary = sha(ROOT / 'target/debug/lume')
    steps = [
        ('whole', 'worker_changes_acceptance.py', 'worker-changes-acceptance.json', {'LUME_CHANGE_SQL_REUSE_REFERENCE': '1'}),
        ('local', 'change_sql_acceptance.py', 'change-sql-acceptance.json', {}),
        ('durable', 'durable_changes_acceptance.py', 'network-changes-acceptance.json', {'LUME_DURABLE_CHANGES_CASE': 'operations'}),
        ('legacy', 'change_sql_legacy_acceptance.py', 'change-sql-legacy-acceptance.json', {}),
        ('multi-source', 'multi_source_network_acceptance.py', 'network21-acceptance.json', {}),
        ('cpf9', 'network_checkpoint_compatibility.py', 'network21-cpf9-compatibility.json', {}),
        ('windows', 'relational_time_acceptance.py', 'rel-time-acceptance.json', {}),
        ('inner', 'stream_join_acceptance.py', 'stream-join-acceptance.json', {}),
    ]
    reports = []
    for name, script, original, extra in steps:
        path = OUT / original
        previous, old_hash = path.read_bytes(), sha(path)
        log = OUT / f'network-changes-{name}-regression.log'
        try:
            with log.open('w') as output:
                subprocess.run(['python3', str(ROOT / 'scripts' / script)], cwd=ROOT,
                               env={**os.environ, **extra}, stdout=output, stderr=output, check=True)
            report = json.loads(path.read_text())
            assert report['status'] == 'passed'
            declared = report.get('binary_sha256', report.get('main_binary_sha256'))
            assert declared is None or declared == binary
            destination = OUT / f'network-changes-{name}-regression.json'
            destination.write_bytes(path.read_bytes())
            reports.append({'name': name, 'report': str(destination), 'report_sha256': sha(destination),
                            'log': str(log), 'log_sha256': sha(log), 'runner_binary_sha256': binary,
                            'script_sha256': sha(ROOT / 'scripts' / script),
                            'original': original, 'historical_sha256': old_hash})
        finally:
            path.write_bytes(previous)
        assert sha(path) == old_hash and sha(ROOT / 'target/debug/lume') == binary
        print(name, 'regression passed', flush=True)
    log = OUT / 'network-changes-ui-regression.log'
    with log.open('w') as output:
        subprocess.run(['python3', str(ROOT / 'scripts/browser_acceptance.py')], cwd=ROOT,
                       stdout=output, stderr=output, check=True)
    content = log.read_text()
    assert re.search(r'12 passed', content) and re.search(r'42 skipped', content)
    assert sha(ROOT / 'target/debug/lume') == binary
    (OUT / 'network-changes-regressions.json').write_text(json.dumps({
        'status': 'passed', 'binary_sha256': binary, 'reports': reports,
        'ui': {'passed': 12, 'specialized_skipped': 42, 'log': str(log), 'log_sha256': sha(log)},
    }, indent=2) + '\n')


if __name__ == '__main__':
    main()
