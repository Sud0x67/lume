#!/usr/bin/env python3
"""Real-process disk state acceptance with oversized state, SIGKILL and replay."""
import json
import os
import pathlib
import select
import signal
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
MEMORY = 4 * 1024 * 1024
ROWS = 30000


def main():
    with tempfile.TemporaryDirectory(prefix='lume-disk-acceptance-') as directory:
        root = pathlib.Path(directory)
        process = None
        endpoint = None
        evidence = []

        def start(cwd=ROOT):
            nonlocal process, endpoint
            process = subprocess.Popen([str(ROOT / 'target/debug/lume'), 'start', '--local', '--web-address', '127.0.0.1:0', '--data-dir', str(root / 'state')], cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            assert select.select([process.stdout], [], [], 20)[0], 'engine startup timed out'
            line = process.stdout.readline().strip()
            assert line.startswith('Lume Console http://'), line
            endpoint = line.split('Lume Console ')[1]

        def stop(kill=False):
            nonlocal process
            if process is not None and process.poll() is None:
                process.send_signal(signal.SIGKILL if kill else signal.SIGINT)
                process.wait(timeout=10)
            process = None

        def api(path, body=None, expected=200):
            request = urllib.request.Request(endpoint + '/api/v1' + path, data=None if body is None else json.dumps(body).encode(), headers={'Content-Type': 'application/json'})
            try:
                with urllib.request.urlopen(request, timeout=20) as response:
                    code, data = response.status, json.load(response)
            except urllib.error.HTTPError as error:
                code, data = error.code, json.load(error)
            assert code == expected, (path, code, data)
            return data

        def submit(sql):
            session = api('/sql/sessions', {})['id']
            return api('/sql/sessions/' + session + '/statements', {'sql': sql}, 202)['job_ids'][0]

        def wait_for(predicate, description, timeout=90):
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                value = predicate()
                if value:
                    return value
                time.sleep(.02)
            raise AssertionError(description)

        def terminal(job_id, state='succeeded'):
            def poll():
                job = api('/jobs/' + job_id)
                if job['state'] in ['succeeded', 'failed', 'stopped', 'cancelled']:
                    assert job['state'] == state, job
                    return job
            return wait_for(poll, 'job did not finish: ' + job_id)

        def sql(backend):
            checkpoint = "SET 'execution.checkpointing.interval'='150 ms';" if backend == 'disk' else ''
            return f"""SET 'lume.memory.limit'='{MEMORY}';
SET 'lume.state.backend'='{backend}';
{checkpoint}
CREATE TABLE input(id BIGINT,v BIGINT,ts TIMESTAMP(3),WATERMARK FOR ts AS ts - INTERVAL '0' SECOND)
WITH ('connector'='datagen','number-of-rows'='{ROWS}','rows-per-second'='10000');
CREATE TABLE output(id BIGINT,ws TIMESTAMP(3),we TIMESTAMP(3),total BIGINT,n BIGINT)
WITH ('connector'='filesystem','path'='{root / (backend + '-output')}','format'='parquet');
INSERT INTO output SELECT id,window_start,window_end,SUM(v),COUNT(*)
FROM TABLE(TUMBLE(TABLE input,DESCRIPTOR(ts),INTERVAL '1' DAY))
GROUP BY id,window_start,window_end;"""

        try:
            start()
            failed = terminal(submit(sql('memory')), 'failed')
            assert failed['error']['code'] == 'ResourceExhausted', failed
            assert not list((root / 'memory-output').glob('*.parquet'))
            evidence.append('the same high-cardinality window query exceeds the 4 MiB in-memory state budget before publication')
            running = submit(sql('disk'))

            observed_preparing = False
            def large_cut():
                nonlocal observed_preparing
                job = api('/jobs/' + running)
                observed_preparing |= any(attempt['phase'] == 'preparing' for attempt in job['snapshot_attempts'])
                assert job['state'] not in ['failed', 'succeeded'], job
                for point in reversed(job['checkpoints']):
                    try:
                        saved = json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload'])
                    except FileNotFoundError:
                        continue  # Retention may expire a point after the HTTP view was read.
                    disk = saved.get('disk_state')
                    if disk and disk['logical_bytes'] > MEMORY and 0 < saved['state']['source']['offset'] < ROWS:
                        assert point['state_bytes'] == disk['bytes'] and point['bytes'] == point['metadata_bytes'] + point['state_bytes'] + point['sink_bytes']
                        assert saved['state']['groups'] == [] and saved['version'] == 4
                        assert job['state_backend'] == 'disk' and job['metrics']['state_bytes'] <= MEMORY
                        return saved
            cut = wait_for(large_cut, 'no checkpoint contained state larger than the task memory budget')
            assert observed_preparing, 'large state export was never observable as preparing'
            stop(kill=True)
            lineage = root / 'state/checkpoints' / running
            latest = max(lineage.glob('checkpoint-*.json'))
            cut = json.loads(json.loads(latest.read_text())['payload'])
            assert not cut['terminal'] and cut['state']['source']['offset'] < ROWS
            assert cut['disk_state']['logical_bytes'] > MEMORY
            evidence.append(f"real SIGKILL left a consistent external snapshot with {cut['disk_state']['logical_bytes']} logical state bytes, larger than the 4 MiB budget")
            working = list((lineage / 'working-state').glob('*.redb'))
            assert working, 'the killed process did not create an online disk state file'
            for path in working:
                path.write_bytes(b'uncheckpointed working cache; must never be used for recovery')
            start(cwd=root)
            assert api('/jobs')['items'] == []

            archive = pathlib.Path(cut['disk_state']['path'])
            position = archive.stat().st_size // 2
            with archive.open('r+b') as handle:
                handle.seek(position)
                original = handle.read(1)
                handle.seek(position)
                handle.write(bytes([original[0] ^ 1]))
                handle.flush()
                os.fsync(handle.fileno())
            broken = api('/jobs/restore', {'location': str(latest)}, 202)['job_ids'][0]
            rejected = terminal(broken, 'failed')
            assert 'checksum' in rejected['error']['message'] and rejected['metrics']['input_rows'] == '0', rejected
            with archive.open('r+b') as handle:
                handle.seek(position)
                handle.write(original)
                handle.flush()
                os.fsync(handle.fileno())
            evidence.append('damaged external state fails checksum verification before source execution')

            resumed = api('/jobs/restore', {'location': str(latest)}, 202)['job_ids'][0]
            result = terminal(resumed)
            assert result['state_backend'] == 'disk' and result['metrics']['input_rows'] == str(ROWS), result
            assert result['metrics']['output_rows'] == str(ROWS) and result['preview_truncated']
            evidence.append('a fresh process rebuilds online state from the portable snapshot, ignoring deliberately corrupted uncheckpointed working files')
            read = f"SET 'execution.runtime-mode'='batch'; CREATE TABLE saved(id BIGINT,ws TIMESTAMP(3),we TIMESTAMP(3),total BIGINT,n BIGINT) WITH ('connector'='filesystem','path'='{root / 'disk-output'}','format'='parquet'); SELECT COUNT(*),COUNT(DISTINCT id),SUM(total),SUM(n),MIN(ws),MAX(we) FROM saved"
            physical = terminal(submit(read))
            assert physical['rows'] == [[str(ROWS), str(ROWS), str(ROWS * (ROWS + 1) // 2), str(ROWS), '2025-01-01 00:00:00.000', '2025-01-02 00:00:00.000']], physical
            evidence.append('physical Parquet output contains 30000 unique window rows, correct sums and counts, with no replay gap or duplicate')
            files = {path.name for path in (root / 'disk-output').glob('*.parquet')}
            final = result['checkpoints'][-1]['location']
            replay = api('/jobs/restore', {'location': final}, 202)['job_ids'][0]
            terminal(replay)
            assert files == {path.name for path in (root / 'disk-output').glob('*.parquet')}
            evidence.append('terminal replay reuses the durable output decision without creating additional files')

            example_batch = terminal(submit((ROOT / 'examples/disk-state-batch.sql').read_text()))
            assert example_batch['state_backend'] == 'disk' and example_batch['metrics']['output_rows'] == '40000', example_batch
            read_example = "SET 'execution.runtime-mode'='batch'; CREATE TABLE saved(id BIGINT,total BIGINT,n BIGINT) WITH ('connector'='filesystem','path'='.lume/disk-state-output','format'='parquet'); SELECT COUNT(*),COUNT(DISTINCT id),SUM(total),SUM(n) FROM saved"
            assert terminal(submit(read_example))['rows'] == [['40000', '40000', '800020000', '40000']]
            evidence.append('the documented disk batch SQL executes unchanged and publishes 40000 correct physical Parquet rows')
            example_stream = terminal(submit((ROOT / 'examples/disk-state-stream.sql').read_text()))
            assert example_stream['state_backend'] == 'disk' and example_stream['rows'] == [['1000', '500500']], example_stream
            assert any(point['state_bytes'] > 0 for point in example_stream['checkpoints'])
            evidence.append('the documented disk stream SQL executes unchanged through periodic external snapshots and returns count 1000 with sum 500500')
            report = {'status': 'passed', 'scope': 'local online disk keyed state, portable full snapshots and single-task recovery; not a process RSS or distributed memory guarantee', 'memory_budget_bytes': MEMORY, 'logical_state_at_crash_bytes': cut['disk_state']['logical_bytes'], 'checks': evidence}
            (ROOT / 'test-results').mkdir(exist_ok=True)
            (ROOT / 'test-results/disk-state-acceptance.json').write_text(json.dumps(report, indent=2) + '\n')
            print(json.dumps(report, indent=2), flush=True)
        finally:
            stop()


if __name__ == '__main__':
    main()
