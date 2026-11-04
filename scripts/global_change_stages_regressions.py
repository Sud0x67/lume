#!/usr/bin/env python3
"""Current-build legacy regressions for the new global decision components."""
import json
import os
from pathlib import Path
import subprocess
from change_task_acceptance import sha

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'


def main():
    binary = sha(ROOT / 'target/debug/lume')
    steps = [
        ('network', 'network_changes_acceptance.py', 'network-changes-acceptance.json', {'LUME_CHANGE_SQL_REUSE_REFERENCE': '1'}),
        ('historical', 'network_changes_historical_acceptance.py', 'network-changes-historical-acceptance.json', {}),
        ('native', 'change_task_acceptance.py', 'change-task-acceptance.json', {}),
        ('legacy', 'change_sql_legacy_acceptance.py', 'change-sql-legacy-acceptance.json', {}),
        ('graph', 'change_graph_acceptance.py', 'change-graph-acceptance.json', {'LUME_CHANGE_GRAPH_REUSE_REFERENCE': '1'}),
    ]
    reports = []
    for name, script, original, extra in steps:
        path = OUT / original
        previous, old_hash = path.read_bytes(), sha(path)
        log = OUT / f'global-change-stages-{name}-regression.log'
        try:
            with log.open('w') as output:
                subprocess.run(['python3', str(ROOT / 'scripts' / script)], cwd=ROOT,
                               env={**os.environ, **extra}, stdout=output, stderr=output, check=True)
            report = json.loads(path.read_text())
            assert report['status'] == 'passed'
            declared = report.get('binary_sha256', report.get('main_binary_sha256'))
            assert declared is None or declared == binary
            destination = OUT / f'global-change-stages-{name}-regression.json'
            destination.write_bytes(path.read_bytes())
            reports.append({'name': name, 'report': str(destination), 'report_sha256': sha(destination),
                            'log': str(log), 'log_sha256': sha(log), 'runner_binary_sha256': binary,
                            'script_sha256': sha(ROOT / 'scripts' / script),
                            'original': original, 'historical_sha256': old_hash})
        finally:
            path.write_bytes(previous)
        assert sha(path) == old_hash and sha(ROOT / 'target/debug/lume') == binary
        print(name, 'regression passed', flush=True)
    (OUT / 'global-change-stages-regressions.json').write_text(json.dumps({
        'status': 'passed', 'binary_sha256': binary, 'reports': reports,
    }, indent=2) + '\n')


if __name__ == '__main__':
    main()
