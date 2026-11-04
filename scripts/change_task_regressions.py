#!/usr/bin/env python3
"""Verify changed shared paths while preserving historical milestone artifacts."""
import hashlib
import json
import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def main():
    binary = sha(ROOT / 'target/debug/lume')
    checks = []
    steps = [
        ('graph', 'change_graph_acceptance.py', 'change-graph-acceptance.json',
         {'LUME_CHANGE_GRAPH_REUSE_REFERENCE': '1'}),
        ('sql', 'retract_aggregate_sql_acceptance.py', 'retract-aggregate-sql-acceptance.json', {}),
        ('inner', 'stream_join_acceptance.py', 'stream-join-acceptance.json', {}),
    ]
    for name, script, original, extra_env in steps:
        path = OUT / original
        previous = path.read_bytes()
        historical_sha = sha(path)
        try:
            log = OUT / f'change-task-{name}-regression.log'
            with log.open('w') as output:
                subprocess.run(['python3', str(ROOT / 'scripts' / script)], cwd=ROOT,
                               env={**os.environ, **extra_env}, stdout=output, stderr=output,
                               check=True, timeout=300)
            report = json.loads(path.read_text())
            assert report['status'] == 'passed'
            assert report.get('binary_sha256', report.get('main_binary_sha256')) == binary
            destination = OUT / f'change-task-{name}-regression.json'
            destination.write_bytes(path.read_bytes())
            checks.append({'name': name, 'report_sha256': sha(destination),
                           'original': original, 'historical_sha256': historical_sha})
        finally:
            path.write_bytes(previous)
        assert sha(path) == historical_sha
        print(name, 'regression passed; historical report retained', flush=True)
    assert sha(ROOT / 'target/debug/lume') == binary
    (OUT / 'change-task-regressions.json').write_text(json.dumps({
        'status': 'passed', 'binary_sha256': binary, 'reports': checks,
    }, indent=2) + '\n')


if __name__ == '__main__':
    main()
