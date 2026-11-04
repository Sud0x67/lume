#!/usr/bin/env python3
"""Bind the existing Console regression log to the exact native build."""
import json
import re
import subprocess
from pathlib import Path
from change_task_acceptance import sha
ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'


def main():
    binary = sha(ROOT / 'target/debug/lume')
    log = OUT / 'change-sql-browser-regression.log'
    with log.open('w') as output:
        subprocess.run(['python3', str(ROOT / 'scripts/browser_acceptance.py')], cwd=ROOT, stdout=output, stderr=output, check=True, timeout=150)
    text = log.read_text()
    assert re.search(r'12 passed', text) and re.search(r'42 skipped', text)
    assert sha(ROOT / 'target/debug/lume') == binary
    (OUT / 'change-sql-ui-regression.json').write_text(json.dumps({'status': 'passed', 'binary_sha256': binary,
        'passed': 12, 'specialized_skipped': 42, 'log_sha256': sha(log)}, indent=2) + '\n')
    print('12 existing Console cases passed; specialized fixtures skipped explicitly', flush=True)


if __name__ == '__main__': main()
