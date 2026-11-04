#!/usr/bin/env python3
"""Offline stream/batch and actual Source/Compute preview CLI submissions."""
import collections
import json
from pathlib import Path
import subprocess
import tempfile
import urllib.request
from concurrent_relational_acceptance import ROOT, wait
from change_task_acceptance import sha

OUT = ROOT / 'test-results'
BIN = ROOT / 'target/debug/lume'
ENDPOINT = 'http://127.0.0.1:8161'


def submit(path, wanted, binary):
    result = subprocess.run([str(BIN), 'sql', '--endpoint', ENDPOINT, '--file', str(path)],
                            cwd=ROOT, capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, (result.stdout, result.stderr)
    job = json.loads(result.stdout)['job_ids'][0]
    def poll():
        with urllib.request.urlopen(ENDPOINT + '/api/v1/jobs/' + job, timeout=10) as response:
            value = json.load(response)
        assert value['state'] != 'failed', value
        return value if value['state'] == 'succeeded' else None
    done = wait(poll, 90)
    assert collections.Counter(map(tuple, done['rows'])) == wanted
    assert len(done['placements']) == (3 if done['checkpoint_scope'] == 'multi_source_change_aligned' else 2)
    assert all(sha(Path('/proc') / str(p['process_id']) / 'exe') == binary for p in done['placements'])
    return {'file': str(path), 'layout': 'pipeline-preview', 'job': done}


def main():
    binary = sha(BIN)
    evidence = Path(tempfile.mkdtemp(prefix='network-changes-cli-', dir=OUT))
    checks = []
    wanted = collections.Counter({(str(k), '25'): 1 for k in range(4)})
    for name in ['stream-outer-join.sql', 'stream-outer-join-batch.sql']:
        path = ROOT / 'examples' / name
        result = subprocess.run([str(BIN), 'sql', '--file', str(path)], cwd=ROOT,
                                capture_output=True, text=True, timeout=40)
        assert result.returncode == 0, (result.stdout, result.stderr)
        actual = collections.Counter()
        for line in result.stdout.splitlines():
            op, *row = line.split('\t')
            assert op in ['Insert', 'UpdateAfter', 'UpdateBefore', 'Delete'] and len(row) == 2
            actual[tuple(row)] += 1 if op in ['Insert', 'UpdateAfter'] else -1
            assert actual[tuple(row)] >= 0
        assert +actual == wanted and 'result_rows=4' in result.stderr
        checks.append({'file': str(path), 'layout': 'offline', 'stdout': result.stdout, 'stderr': result.stderr})
        if name == 'stream-outer-join.sql':
            checks.append(submit(path, wanted, binary))
    data = evidence / 'input.json'
    data.write_text('{"k":1,"v":10}\n{"k":1,"v":20}\n{"k":2,"v":7}\n')
    script = evidence / 'flat-batch.sql'
    script.write_text(f"SET 'execution.runtime-mode'='batch';CREATE TABLE t(k BIGINT,v BIGINT) WITH('connector'='filesystem','path'='{data}','format'='json');SELECT k,SUM(v) AS total FROM t GROUP BY k;")
    checks.append(submit(script, collections.Counter({('1', '30'): 1, ('2', '7'): 1}), binary))
    assert sha(BIN) == binary
    (OUT / 'network-changes-cli-acceptance.json').write_text(json.dumps({
        'status': 'passed', 'binary_sha256': binary, 'endpoint': ENDPOINT,
        'evidence_root': str(evidence), 'checks': checks,
    }, indent=2) + '\n')
    print('Offline stream/batch and durable preview stream/flat batch CLI passed', flush=True)


if __name__ == '__main__':
    main()
