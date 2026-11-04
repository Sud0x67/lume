#!/usr/bin/env python3
"""Current-build shared-path regressions, retaining prior accepted reports."""
import json
import os
import subprocess
from pathlib import Path
from change_task_acceptance import sha
ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'


def main():
    binary = sha(ROOT / 'target/debug/lume')
    steps = [
        ('native', 'change_task_acceptance.py', 'change-task-acceptance.json', {}),
        ('graph', 'change_graph_acceptance.py', 'change-graph-acceptance.json', {'LUME_CHANGE_GRAPH_REUSE_REFERENCE': '1'}),
        ('sql', 'retract_aggregate_sql_acceptance.py', 'retract-aggregate-sql-acceptance.json', {}),
        ('inner', 'stream_join_acceptance.py', 'stream-join-acceptance.json', {}),
    ]
    reports = []
    for name, script, original, extra in steps:
        path = OUT / original
        previous, old_hash = path.read_bytes(), sha(path)
        try:
            with (OUT / f'change-sql-{name}-regression.log').open('w') as log:
                subprocess.run(['python3', str(ROOT / 'scripts' / script)], cwd=ROOT,
                               env={**os.environ, **extra}, stdout=log, stderr=log, check=True, timeout=300)
            report = json.loads(path.read_text())
            assert report['status'] == 'passed'
            assert report.get('binary_sha256', report.get('main_binary_sha256')) == binary
            destination = OUT / f'change-sql-{name}-regression.json'
            destination.write_bytes(path.read_bytes())
            reports.append({'name': name, 'report_sha256': sha(destination),
                            'original': original, 'historical_sha256': old_hash})
        finally:
            path.write_bytes(previous)
        assert sha(path) == old_hash
        print(name, 'regression passed', flush=True)
    assert sha(ROOT / 'target/debug/lume') == binary
    (OUT / 'change-sql-regressions.json').write_text(json.dumps({
        'status': 'passed', 'binary_sha256': binary, 'reports': reports,
    }, indent=2) + '\n')


if __name__ == '__main__':
    main()
