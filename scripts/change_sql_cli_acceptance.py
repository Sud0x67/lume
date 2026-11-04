#!/usr/bin/env python3
"""Documented stream/batch examples via offline CLI and native preview submission."""
import collections
import json
import os
import re
import subprocess
import time
import urllib.request
from pathlib import Path
from change_task_acceptance import sha
ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'
BIN = ROOT / 'target/debug/lume'


def main():
    binary = sha(BIN)
    endpoint = os.environ.get('LUME_CHANGE_SQL_ENDPOINT', 'http://127.0.0.1:8131')
    prefix = os.environ.get('LUME_CHANGE_SQL_REPORT_PREFIX', 'change-sql')
    assert prefix in ['change-sql', 'worker-changes']
    want = collections.Counter({(str(k), '25'): 1 for k in range(4)})
    checks = []
    for name in ['stream-outer-join.sql', 'stream-outer-join-batch.sql']:
        run = subprocess.run([str(BIN), 'sql', '--file', str(ROOT / 'examples' / name)], cwd=ROOT, capture_output=True, text=True, timeout=40)
        assert run.returncode == 0, (run.stdout, run.stderr)
        actual = collections.Counter()
        for line in run.stdout.splitlines():
            op, *row = line.split('\t')
            assert op in ['Insert', 'Delete', 'UpdateBefore', 'UpdateAfter'] and len(row) == 2, line
            actual[tuple(row)] += 1 if op in ['Insert', 'UpdateAfter'] else -1
            assert actual[tuple(row)] >= 0
        assert +actual == want and 'result_rows=4' in run.stderr, (name, run.stdout, run.stderr)
        checks.append({'file': name, 'layout': 'offline', 'stdout': run.stdout, 'stderr': run.stderr})
        result = subprocess.run([str(BIN), 'sql', '--endpoint', endpoint, '--file', str(ROOT / 'examples' / name)], cwd=ROOT, capture_output=True, text=True, timeout=30)
        assert result.returncode == 0, (result.stdout, result.stderr)
        job = json.loads(result.stdout)['job_ids'][0]
        deadline = time.monotonic() + 60
        while True:
            with urllib.request.urlopen(endpoint + '/api/v1/jobs/' + job, timeout=10) as response:
                done = json.load(response)
            assert done['state'] != 'failed', done
            if done['state'] == 'succeeded': break
            assert time.monotonic() < deadline, done
            time.sleep(.05)
        assert collections.Counter(map(tuple, done['rows'])) == want
        if prefix == 'worker-changes':
            assert len(done['placements']) == 1
            assert sha(Path('/proc') / str(done['placements'][0]['process_id']) / 'exe') == binary
        checks.append({'file': name, 'layout': 'native-preview', 'job': done})
        print(name, 'offline and native preview have four exact groups of 25', flush=True)
    assert sha(BIN) == binary
    (OUT / (prefix + '-cli-acceptance.json')).write_text(json.dumps({'status': 'passed', 'binary_sha256': binary, 'endpoint': endpoint, 'checks': checks}, indent=2) + '\n')


if __name__ == '__main__': main()
