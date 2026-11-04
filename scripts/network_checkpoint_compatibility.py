#!/usr/bin/env python3
"""Actual historical CPF9 runtime and new v21 network graph interchange."""
import json
import pathlib
import signal
import subprocess
import tempfile
import urllib.parse

from concurrent_relational_acceptance import ROOT, fixture, wait
from explain_acceptance import start
from disposal_acceptance import saved
from stream_union_acceptance import BIN, sql, inputs, physical, hashes, sha

OLD = ROOT/'test-results/lume-pre-multi-source'


def main():
    binary, checks = sha(BIN), []
    with tempfile.TemporaryDirectory(prefix='lume-network-cpf9-') as temp:
        for network_writer in [True, False]:
            name = 'network-writer-old-reader' if network_writer else 'old-writer-network-reader'
            with fixture(pathlib.Path(temp), name, workers=3, rpc_version=21, worker_binary=BIN if network_writer else OLD) as f:
                start(f, 'pipeline' if network_writer else 'whole')
                out = f.root/'out'
                job = f.submit(sql(out).replace("'rows-per-second'='40'", "'rows-per-second'='80'", 1))
                inputs(f, job)
                point = saved(f, job, 'stop')
                wait(lambda: f.job(job, 'stopped'))
                p = json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload'])
                assert p['version'] == 9 and p['plan']['wire_version'] == 6
                before = hashes(out)
                if network_writer:
                    run = subprocess.run([str(OLD), 'job', 'restore', '--from', point['location']], cwd=ROOT, capture_output=True, text=True, timeout=35)
                    assert run.returncode == 0, (run.stdout, run.stderr)
                    result = json.loads(run.stdout[run.stdout.rfind('\n{')+1:])
                    assert result['state'] == 'succeeded' and result['input_rows'] == '100', result
                else:
                    # Keep the old producer processes real. Replace only the
                    # fixture-owned Workers on their previously bound ports.
                    for server in f.servers:
                        server.worker.send_signal(signal.SIGINT)
                        server.worker.wait(timeout=15)
                        server.worker, _ = f.start('worker', '--rpc-address', urllib.parse.urlparse(server.upstream).netloc, '--slots', '1', '--memory-bytes', '536870912', worker=True)
                    start(f, 'pipeline')
                    restored = f.api('/jobs/restore', {'location': point['location']}, 202)['job_ids'][0]
                    result = wait(lambda: f.job(restored), 35)
                    assert result['metrics']['input_rows'] == '100' and len({p['process_id'] for p in result['placements']}) == 3, result
                assert all(sha(out/n) == h for n, h in before.items())
                frozen = hashes(out)
                final = max(pathlib.Path(point['location']).parent.glob('checkpoint-*.json'))
                replay = subprocess.run([str(OLD), 'job', 'restore', '--from', str(final)], cwd=ROOT, capture_output=True, text=True, timeout=20)
                assert replay.returncode == 0 and hashes(out) == frozen, (replay.stdout, replay.stderr)
                checks.append({'case': name, 'cut': p['stream_cut'], 'physical': physical(out), 'terminal_replay_unchanged': True, **f.record()})
                print(name, 'unchanged Plan6/CPF9, 100 exact physical rows and terminal replay passed', flush=True)
    assert sha(BIN) == binary
    (ROOT/'test-results/network21-cpf9-compatibility.json').write_text(json.dumps({'status': 'passed', 'binary_sha256': binary, 'historical_sha256': sha(OLD), 'checks': checks}, indent=2)+'\n')


if __name__ == '__main__':
    main()
