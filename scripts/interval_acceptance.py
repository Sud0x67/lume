#!/usr/bin/env python3
"""Normalized interval execution, Stop/restore and actual historical readers."""
import collections
import datetime
import hashlib
import json
import pathlib
import signal
import subprocess
import tempfile
from concurrent_relational_acceptance import ROOT, fixture, wait
from explain_acceptance import start, call
from disposal_acceptance import saved

BIN = ROOT / 'target/debug/lume'
OLD = ROOT / 'test-results/lume-pre-interval'


def sha(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def hashes(out):
    return {p.name: sha(p) for p in out.glob('part-*.json')}


def sql(out, batch=False, parallel=1, kind='CUMULATE'):
    prefix = f"SET 'execution.runtime-mode'='{'batch' if batch else 'streaming'}';SET 'parallelism.default'='{parallel}';SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='4194304';CREATE TABLE s(id BIGINT,ts TIMESTAMP(3),WATERMARK FOR ts AS ts-INTERVAL '0:00.125999' MINUTE TO SECOND) WITH ('connector'='datagen','number-of-rows'='120','rows-per-second'='40');CREATE TABLE o(id BIGINT,ws TIMESTAMP(3),we TIMESTAMP(3),n BIGINT) WITH ('connector'='filesystem','path'='{out}','format'='json');"
    args = "TABLE s,DESCRIPTOR(ts)," + ("INTERVAL + '0.250' SECOND," if kind != 'TUMBLE' else '') + "INTERVAL '0 0:0:1.000' DAY TO SECOND,INTERVAL - '0:00.125999' MINUTE TO SECOND"
    return prefix + f'INSERT INTO o SELECT id,window_start,window_end,COUNT(*) FROM TABLE({kind}({args})) GROUP BY id,window_start,window_end'


def physical(out, kind='CUMULATE'):
    def ms(value):
        return int(datetime.datetime.fromisoformat(value).replace(tzinfo=datetime.timezone.utc).timestamp() * 1000)
    actual = collections.Counter((int(r['id']), ms(r['ws']), ms(r['we']), int(r['n'])) for p in out.glob('part-*.json') for line in p.read_text().splitlines() if (r := json.loads(line)))
    expected = collections.Counter()
    for n in range(1, 121):
        t = 1735689600000 + (n - 1) * 1000
        if kind == 'CUMULATE':
            begin = (t + 125) // 1000 * 1000 - 125
            windows = [(begin, end) for end in range(begin + 250, begin + 1001, 250)]
        elif kind == 'TUMBLE':
            begin = (t + 125) // 1000 * 1000 - 125
            windows = [(begin, begin + 1000)]
        else:
            begin = (t + 125) // 250 * 250 - 125
            windows = [(begin - i * 250, begin - i * 250 + 1000) for i in range(4)]
        expected.update((n, begin, end, 1) for begin, end in windows)
    assert actual == expected, (actual - expected, expected - actual)
    return {'physical_rows': sum(actual.values()), 'sha256': hashes(out)}


def manifest(point, kind='CUMULATE'):
    payload = json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload'])
    plan = payload['plan']
    if kind == 'CUMULATE':
        assert plan['wire_version'] == 5 and plan['window'] == {'time_index': 1, 'step_ms': 250, 'size_ms': 1000, 'offset_ms': -125}
        kernel = plan['kernel']
    else:
        assert 'wire_version' not in plan and plan['window']['size_ms'] == 1000 and plan['window']['offset_ms'] == -125
        kernel = plan
    assert kernel['source']['Table']['watermark']['delay_ms'] == 125
    return {'payload_version': payload['version'], 'window': plan['window'], 'watermark_delay_ms': 125}


def main():
    binary, checks = sha(BIN), []
    with tempfile.TemporaryDirectory(prefix='lume-interval-') as temp:
        root = pathlib.Path(temp)
        for mode in ['local', 'whole', 'pipeline', 'durable', 'durable-pipeline']:
            with fixture(root, mode, rpc_version=19) as f:
                args = start(f, mode)
                out = f.root / 'out'
                job = f.submit(sql(out))
                wait(lambda: int(f.api('/jobs/' + job)['metrics']['input_rows']) >= 12)
                point = saved(f, job, 'stop')
                wait(lambda: f.job(job, 'stopped'))
                normalized, before = manifest(point), hashes(out)
                if 'durable' in mode:
                    f.coordinator.send_signal(signal.SIGINT)
                    f.coordinator.wait(timeout=15)
                    f.coordinator, f.endpoint = f.start(*args)
                    assert f.api('/jobs/' + job)['state'] == 'stopped'
                next_job = f.api('/jobs/restore', {'location': point['location']}, 202)['job_ids'][0]
                done = wait(lambda: f.job(next_job), 35)
                assert done['metrics']['input_rows'] == '120' and all(sha(out / n) == h for n, h in before.items())
                checks.append({'case': 'stop-restore-' + mode, 'normalized': normalized, 'physical': physical(out), **f.record()})
                print(mode, '480 exact fractional-window rows after Stop/restore passed', flush=True)

        for mode, parallel in [('blocking', 1), ('fanout', 4)]:
            with fixture(root, mode, rpc_version=19) as f:
                start(f, mode)
                out = f.root / 'out'
                job = f.submit(sql(out, batch=True, parallel=parallel))
                done = wait(lambda: f.job(job), 35)
                assert done['state'] == 'succeeded'
                point = max((f.root / 'state/checkpoints' / job).glob('checkpoint-*.json'))
                before = hashes(out)
                next_job = f.api('/jobs/restore', {'location': str(point)}, 202)['job_ids'][0]
                wait(lambda: f.job(next_job), 35)
                assert hashes(out) == before
                checks.append({'case': 'batch-' + mode, 'physical': physical(out), 'terminal_replay_unchanged': True, **f.record()})

        for kind in ['TUMBLE', 'HOP', 'CUMULATE']:
            with fixture(root, 'historical-' + kind, rpc_version=19, worker_binary=OLD) as f:
                start(f, 'whole')
                out = f.root / 'out'
                job = f.submit(sql(out, kind=kind))
                wait(lambda: int(f.api('/jobs/' + job)['metrics']['input_rows']) >= 12)
                point = saved(f, job, 'stop')
                wait(lambda: f.job(job, 'stopped'))
                normalized = manifest(point, kind)
                # Actual historical CLI executes the new normalized checkpoint;
                # it cannot parse the original fractional/compound SQL text.
                before = hashes(out)
                process = subprocess.run([str(OLD), 'job', 'restore', '--from', point['location']], cwd=ROOT, capture_output=True, text=True, timeout=30)
                assert process.returncode == 0, (process.stdout, process.stderr)
                result = json.loads(process.stdout[process.stdout.rfind('\n{') + 1:])
                assert result['input_rows'] == '120' and result['state'] == 'succeeded', result
                assert all(sha(out / n) == h for n, h in before.items())
                checks.append({'case': 'actual-historical-worker-and-cli-' + kind, 'historical_sha256': sha(OLD), 'normalized': normalized, 'physical': physical(out, kind), 'historical_stdout': process.stdout, **f.record()})
                print('Actual historical Worker/CLI', kind, 'normalized execution passed', flush=True)

        with fixture(root, 'validation', rpc_version=19) as f:
            start(f, 'whole')
            invalid = "CREATE TABLE s(ts TIMESTAMP(3),WATERMARK FOR ts AS ts-INTERVAL '0:60' MINUTE TO SECOND) WITH ('connector'='filesystem','path'='/not/opened/interval.json','format'='json');SELECT * FROM s"
            error = call(f.endpoint, '/sql/explain', {'sql': invalid}, 400)
            assert error['code'] == 'Validation' and error.get('span') and f.api('/jobs')['items'] == [], error
            checks.append({'case': 'invalid-watermark-before-input', 'error': error, **f.record()})
    assert sha(BIN) == binary
    (ROOT / 'test-results/interval-acceptance.json').write_text(json.dumps({'status': 'passed', 'scope': 'window/Watermark day-time interval normalization, existing streaming/batch Stop/restore and actual pre-interval Worker/CLI contracts', 'binary_sha256': binary, 'checks': checks}, indent=2) + '\n')
    print(len(checks), 'native interval scenarios passed', flush=True)


if __name__ == '__main__':
    main()
