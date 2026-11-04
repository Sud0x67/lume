#!/usr/bin/env python3
"""Actual pre-refactor/current CPF9 readers; not a network SQL deployment claim."""
import hashlib
import json
import pathlib
import subprocess
import tempfile

from concurrent_relational_acceptance import ROOT, fixture, wait
from explain_acceptance import start
from disposal_acceptance import saved
from stream_union_acceptance import sql, inputs, physical, hashes

BIN = ROOT / 'target/debug/lume'
OLD = ROOT / 'test-results/lume-pre-multi-source'


def sha(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def main():
    binary, historical, checks = sha(BIN), sha(OLD), []
    assert historical == json.loads((ROOT / 'test-results/multi-source-historical-binary.json').read_text())['sha256']
    with tempfile.TemporaryDirectory(prefix='lume-multi-source-contract-') as temp:
        for name, worker, reader in [('new-writer-old-reader', BIN, OLD), ('old-writer-new-reader', OLD, BIN)]:
            with fixture(pathlib.Path(temp), name, rpc_version=20, worker_binary=worker) as f:
                start(f, 'whole')
                out = f.root / 'out'
                text = sql(out)
                if name == 'old-writer-new-reader':
                    text = text.replace('FROM b WHERE id%3=0', 'FROM a WHERE id%3=0')
                else:
                    text = text.replace("'rows-per-second'='40'", "'rows-per-second'='80'", 1)
                job = f.submit(text)
                inputs(f, job)
                point = saved(f, job, 'stop')
                wait(lambda: f.job(job, 'stopped'))
                before = hashes(out)
                p = json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload'])
                assert p['version'] == 9 and p['plan']['wire_version'] == 6
                if name == 'new-writer-old-reader':
                    positions = [c['state']['offset'] for c in p['stream_cut']['inputs']]
                    assert positions[0] != positions[1], positions
                original = point['location']
                result = subprocess.run([str(reader), 'job', 'restore', '--from', original], cwd=ROOT, capture_output=True, text=True, timeout=35)
                assert result.returncode == 0, (result.stdout, result.stderr)
                done = json.loads(result.stdout[result.stdout.rfind('\n{') + 1:])
                assert done['state'] == 'succeeded' and done['input_rows'] == '100', done
                assert all(sha(out / n) == h for n, h in before.items())
                final = max(pathlib.Path(original).parent.glob('checkpoint-*.json'))
                frozen = hashes(out)
                replay = subprocess.run([str(reader), 'job', 'restore', '--from', str(final)], cwd=ROOT, capture_output=True, text=True, timeout=15)
                assert replay.returncode == 0 and hashes(out) == frozen, (replay.stdout, replay.stderr)
                checks.append({'case': name, 'writer_sha256': sha(worker), 'reader_sha256': sha(reader), 'payload': 9, 'plan': 6, 'cut': p['stream_cut'], 'physical': physical(out), 'terminal_replay_unchanged': True, **f.record()})
                print(name, 'preserved independent cuts, 100 physical rows and immutable terminal replay', flush=True)
    assert sha(BIN) == binary and sha(OLD) == historical
    (ROOT / 'test-results/multi-source-acceptance.json').write_text(json.dumps({'status': 'passed', 'scope': 'shared stream decomposition and unchanged Plan6/CPF9/Worker20 reader compatibility; multi-Source network deployment is not yet enabled', 'binary_sha256': binary, 'historical_sha256': historical, 'checks': checks}, indent=2) + '\n')


if __name__ == '__main__':
    main()
