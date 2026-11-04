#!/usr/bin/env python3
"""Exercise a real local Lume process. Run after cargo build and Console build."""
import json
import pathlib
import select
import signal
import subprocess
import time
import tempfile
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]

def check():
    temporary=tempfile.TemporaryDirectory(prefix='lume-http-acceptance-')
    process = subprocess.Popen(
        [str(ROOT / 'target/debug/lume'), 'start', '--local', '--web-address', '127.0.0.1:0','--data-dir',temporary.name],
        cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    evidence = []
    try:
        assert select.select([process.stdout], [], [], 20)[0], 'server startup timed out'
        first = process.stdout.readline().strip()
        assert first.startswith('Lume Console http://'), first
        endpoint = first.split('Lume Console ')[1]

        def api(path, body=None, key=None, expected=200):
            headers = {'Content-Type': 'application/json'}
            if key:
                headers['Idempotency-Key'] = key
            req = urllib.request.Request(endpoint + '/api/v1' + path, headers=headers,
                data=None if body is None else json.dumps(body).encode())
            try:
                with urllib.request.urlopen(req, timeout=10) as response:
                    status, data = response.status, json.load(response)
            except urllib.error.HTTPError as error:
                status, data = error.code, json.load(error)
            assert status == expected, (path, status, data)
            return data

        def submit(sql, key=None, session=None, expected=202):
            session = session or api('/sql/sessions', {})['id']
            return api(f'/sql/sessions/{session}/statements', {'sql': sql}, key, expected)

        def wait(job_id, state='succeeded'):
            until = time.monotonic() + 15
            while time.monotonic() < until:
                job = api('/jobs/' + job_id)
                if job['state'] in ('succeeded', 'failed', 'cancelled'):
                    assert job['state'] == state, job
                    return job
                time.sleep(0.025)
            raise AssertionError(('job timed out', job_id))

        assert api('/cluster')['name'] == 'Lume'
        assert api('/cluster')['capabilities']['checkpoint_scope'] == 'local_single_task'
        evidence.append('native cluster API reports real capabilities')
        results = []
        for mode in ('stream', 'batch'):
            response = submit((ROOT / f'examples/orders-{mode}.sql').read_text())
            result = wait(response['job_ids'][0])
            assert result['rows'] == [
                ['1', '2026-01-01 12:00:00.000', '2026-01-01 12:01:00.000', '30.00'],
                ['2', '2026-01-01 12:00:00.000', '2026-01-01 12:01:00.000', '7.00'],
            ], result
            results.append(result['rows'])
            assert result['metrics']['input_rows'] == '3'
        assert results[0] == results[1]
        evidence.append('streaming and batch window results match exact expected Decimal values')

        for mode in ('streaming', 'batch'):
            response = submit(f"SET 'execution.runtime-mode'='{mode}'; SELECT v FROM (VALUES (0.1),(0.12),(-1.234),(NULL)) AS t(v) ORDER BY v NULLS LAST")
            result = wait(response['job_ids'][0])
            assert result['rows'] == [['-1.234'], ['0.100'], ['0.120'], [None]], result
            response = submit(f"SET 'execution.runtime-mode'='{mode}'; SELECT CASE WHEN COUNT(*) > 0 THEN SUM(v) ELSE 0 END AS total, SUM(v) BETWEEN 1 AND 4 AS in_range, SUM(v) IN (2,3) AS member FROM (VALUES (1),(2)) AS t(v)")
            assert wait(response['job_ids'][0])['rows'] == [['3', True, True]]
        submit("SELECT v FROM (VALUES (1),('2')) AS t(v)", expected=400)
        submit('SELECT SUM(v), v IN (1) FROM (VALUES (1),(2)) AS t(v)', expected=400)
        evidence.append('mixed Decimal VALUES preserve all scales in both modes; incompatible columns fail before launch')
        evidence.append('aggregates inside CASE, BETWEEN and IN materialize the same relation in both modes')

        session = api('/sql/sessions', {})['id']
        first = submit('SELECT 1 AS value', 'acceptance-key', session)
        repeat = submit('SELECT 1 AS value', 'acceptance-key', session)
        assert first == repeat
        wait(first['job_ids'][0])
        submit('SELECT 2 AS value', 'acceptance-key', session, 409)
        evidence.append('SQL submission idempotency reuses the original operation and rejects changed SQL')

        before = api('/cluster')['jobs']
        result = api('/sql/explain', {'sql': (ROOT / 'examples/orders-batch.sql').read_text()})
        assert result['plans'][0]['mode'] == 'batch'
        assert result['plans'][0]['execution']['layout']=='single_task'
        assert [n['label'] for n in result['plans'][0]['nodes']]==['Query Kernel']
        assert any(n['label'] == 'HashAggregate' for n in result['plans'][0]['logical_nodes'])
        assert api('/cluster')['jobs'] == before
        evidence.append('EXPLAIN creates a batch physical plan without running a job')

        api('/sql/explain', {'sql': "SET 'execution.runtime-mode'='batch'; CREATE TABLE t(id BIGINT) WITH ('connector'='datagen'); SELECT * FROM t"}, expected=400)
        submit('SELECT absent_column', expected=400)
        evidence.append('unbounded batch and invalid column fail before execution')

        continuous = submit((ROOT / 'examples/continuous.sql').read_text())
        job_id = continuous['job_ids'][0]
        until = time.monotonic() + 10
        while time.monotonic() < until:
            job = api('/jobs/' + job_id)
            if int(job['metrics']['input_rows']) > 0:
                break
            time.sleep(0.025)
        else:
            raise AssertionError('continuous source never started')
        api('/jobs/' + job_id + '/actions', {'action': 'cancel'}, expected=202)
        cancelled = wait(job_id, 'cancelled')
        assert int(cancelled['metrics']['input_rows']) > 0
        api('/jobs/' + job_id + '/actions', {'action': 'cancel'}, expected=202)
        assert api('/jobs/' + job_id)['state'] == 'cancelled'
        evidence.append('a genuinely running unbounded job cancels and remains terminal on repeat')

        api('/does-not-exist', expected=404)
        with urllib.request.urlopen(endpoint) as response:
            assert 'text/html' in response.headers['Content-Type']
            assert b'/assets/' in response.read()
        evidence.append('Console bundle is served by the same engine; unknown API resources return JSON 404')
        report = {'status': 'passed', 'scope': 'P1 local HTTP and CLI acceptance, not P2-P7 completion', 'checks': evidence}
        report_dir = ROOT / 'test-results'
        report_dir.mkdir(exist_ok=True)
        (report_dir / 'local-acceptance.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
        print(json.dumps(report, ensure_ascii=False, indent=2))
    finally:
        process.send_signal(signal.SIGINT)
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise AssertionError('server failed graceful shutdown')
        finally:
            temporary.cleanup()

if __name__ == '__main__':
    check()
