#!/usr/bin/env python3
"""Differential bounded CTE acceptance against actual fixed Flink 2.0.0."""
import collections
import hashlib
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
from flink_expression_acceptance import normalized_type, normalized_row

ROOT = pathlib.Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'
RUNNER = ROOT / 'compatibility/flink-2.0-runner'


def main():
    OUT.mkdir(exist_ok=True)
    broadcast = os.environ.get('LUME_PDIST_BROADCAST') == '1'
    cases_path = ROOT / 'compatibility/parallel-distinct-cases.json'
    cases = json.loads(cases_path.read_text())
    assert len({c['id'] for c in cases}) == len(cases)
    reuse = os.environ.get('LUME_PDIST_REUSE_REFERENCE') == '1'
    if not reuse:
        with (OUT / 'flink-parallel-distinct-reference-build.log').open('w') as log:
            subprocess.run(['mvn', '-B', '-ntp', '-f', str(RUNNER / 'pom.xml'), '-DskipTests', 'package', 'dependency:build-classpath'], stdout=log, stderr=log, check=True, timeout=600)
    cp = str(RUNNER / 'target/classes') + ':' + (RUNNER / 'target/classpath.txt').read_text().strip()
    def digest(p): return hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest()
    provenance = {'cases_sha256': digest(cases_path), 'runner_source_sha256':digest(RUNNER/'src/main/java/dev/lume/Reference.java'),
        'runner_class_sha256':digest(RUNNER/'target/classes/dev/lume/Reference.class'),
        'jars_sha256':{str(p):digest(p) for p in cp.split(':') if pathlib.Path(p).is_file()}}
    manifest=OUT/'flink-parallel-distinct-reference-provenance.json'
    reference_path=OUT/'flink-parallel-distinct-reference.json'
    if reuse:
        assert json.loads(manifest.read_text()) == {**provenance,'reference_sha256':digest(reference_path)}, 'reference provenance changed; rerun without reuse'
    else:
        java = ['java', '-Xmx768m', *[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ('java.lang', 'java.util', 'java.io', 'java.nio')], '-Dorg.slf4j.simpleLogger.defaultLogLevel=error', '-cp', cp, 'dev.lume.Reference', str(cases_path), str(reference_path)]
        with (OUT / 'flink-parallel-distinct-reference.log').open('w') as log:
            subprocess.run(java, stdout=log, stderr=log, check=True, timeout=300)
        manifest.write_text(json.dumps({**provenance,'reference_sha256':digest(reference_path)},indent=2)+'\n')
    reference = json.loads((OUT / 'flink-parallel-distinct-reference.json').read_text())
    assert reference['flink_version'] == '2.0.0'
    indexed = {(r['mode'], r['id']): r for r in reference['results']}
    assert len(indexed) == len(cases)
    checks = []
    parallel = int(os.environ.get('LUME_PDIST_PARALLEL', '1'))
    assert 1 <= parallel <= 32
    stages = os.environ.get('LUME_PDIST_STAGES') == '1' or parallel > 1 or broadcast
    remote = os.environ.get('LUME_PDIST_REMOTE') == '1' or stages
    with tempfile.TemporaryDirectory(prefix='lume-cte-oracle-') as directory:
        worker = None
        workers = []
        args = ['--local']
        if remote:
            args = ['--batch-stages', *(['--batch-broadcast'] if broadcast else [])] if stages else []
            for index in range(2 if stages else 1):
                work = pathlib.Path(directory) / f'worker-{index}'
                work.mkdir()
                worker = subprocess.Popen([str(ROOT / 'target/debug/lume'), 'worker', '--rpc-address', '127.0.0.1:0'], cwd=work, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                workers.append(worker)
                assert select.select([worker.stdout], [], [], 20)[0]
                line = worker.stdout.readline().strip()
                assert line.startswith('Lume Worker '), line
                args.extend(['--worker', line.removeprefix('Lume Worker ')])
        process = subprocess.Popen([str(ROOT / 'target/debug/lume'), 'start', *args, '--web-address', '127.0.0.1:0', '--data-dir', directory], cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            assert select.select([process.stdout], [], [], 20)[0]
            line = process.stdout.readline().strip()
            assert line.startswith('Lume Console '), line
            endpoint = line.removeprefix('Lume Console ')

            def api(path, body=None):
                request = urllib.request.Request(endpoint + '/api/v1' + path, data=None if body is None else json.dumps(body).encode(), headers={'Content-Type': 'application/json'})
                try:
                    with urllib.request.urlopen(request, timeout=15) as response:
                        return json.load(response)
                except urllib.error.HTTPError as error:
                    return json.load(error)

            for case in cases:
                expected = indexed[('batch', case['id'])]
                assert expected['accepted'] == case.get('reference_accepted',case['accepted']), (case, expected)
                session = api('/sql/sessions', {})['id']
                submission = api('/sql/sessions/' + session + '/statements', {'sql': "SET 'execution.runtime-mode'='batch';" + (f"SET 'parallelism.default'='{parallel}';" if parallel > 1 else '') + ';'.join([*case.get('setup',[]),case['sql']])})
                known_error=case.get('known_reference_execution_error')
                if known_error:
                    assert not expected['accepted'] and expected.get('validated') is True and known_error in expected['error'] and any('ArrayIndexOutOfBoundsException' in c for c in expected.get('causes',[])), (case,expected)
                    expected_rows_raw=case['expected_rows_when_reference_fails']
                else:
                    expected_rows_raw=[r['values'] for r in expected.get('rows',[])]
                if not expected['accepted'] and not known_error:
                    assert not submission.get('job_ids') and submission.get('code',submission.get('error')), (case,submission)
                    checks.append({'id':case['id'],'accepted':False,'rejection':submission})
                    print(case['id']+' rejected in both engines',flush=True)
                    continue
                assert len(submission.get('job_ids', [])) == 1, (case, submission)
                job_id = submission['job_ids'][0]
                until = time.monotonic() + 30
                while True:
                    job = api('/jobs/' + job_id)
                    if job['state'] in ('failed', 'succeeded'):
                        break
                    assert time.monotonic() < until, job
                    time.sleep(.01)
                assert job['state'] == 'succeeded', (case, job)
                actual = job
                expected_schema = [normalized_type(f['type']) for f in expected['schema']]
                actual_schema = [normalized_type(f['type']) for f in actual['schema']]
                assert actual_schema == expected_schema, (case, actual_schema, expected_schema)
                assert [f['nullable'] for f in actual['schema']] == [f['nullable'] for f in expected['schema']], (case, actual['schema'], expected['schema'])
                expected_rows = [normalized_row(r, expected_schema) for r in expected_rows_raw]
                actual_rows = [normalized_row(r, actual_schema) for r in actual['rows']]
                if 'ORDER BY' in case['sql'] and case['id'] != 'derived-limit':
                    assert actual_rows == expected_rows, (case, actual_rows, expected_rows)
                else:
                    assert collections.Counter(actual_rows) == collections.Counter(expected_rows), (case, actual_rows, expected_rows)
                if stages:
                    expected_pids={w.pid for w in workers}
                    if job['relational_stages'] is not None:
                        assert {n['worker_pid'] for n in job['graph']['nodes']} <= expected_pids, job
                        assert all(s['phase']=='completed' for s in job['relational_stages']), job
                    else:
                        # Unused CTEs can compile to a flat query and use the
                        # existing forward/automatic batch layout, whose graph
                        # retains logical nodes instead of relational PID nodes.
                        assert job['placements'] and {p['process_id'] for p in job['placements']}<=expected_pids,job
                elif remote:
                    assert job['placement']['process_id'] == worker.pid, job
                    assert all(n['worker_pid'] == worker.pid for n in job['graph']['nodes']), job
                assert all(j['phase'] == 'completed' for j in job['joins']), job
                assert [f['name'] for f in actual['schema']] == [f['name'] for f in expected['schema']], (case, actual['schema'], expected['schema'])
                assert job['checkpoints'][-1]['kind'] == 'final', job
                checks.append({'id': case['id'], 'accepted': True, 'job_id': job_id, 'types': actual_schema, 'rows': len(actual_rows), 'joins': job['joins'],'placements':job['placements'],'comparison':'validation-and-explicit-rows' if known_error else 'actual-flink-execution','known_reference_execution_error':expected.get('error') if known_error else None})
                print(case['id'] + (' matches reference validation and explicit rows; reference execution failed' if known_error else ' matches'), flush=True)
            report = {'binary_sha256':digest(ROOT/'target/debug/lume'),'reference_sha256':digest(reference_path),'reference_reused':reuse,'parallelism':parallel,'layout': 'broadcast' if broadcast else 'hash' if stages else 'worker' if remote else 'local','flink_version': '2.0.0', 'flink_commit': 'cc017da9ae12ea58d473d730a84d39440ef928a3', 'cases_sha256': hashlib.sha256(cases_path.read_bytes()).hexdigest(), 'flink_jars_sha256': {jar.name: hashlib.sha256(jar.read_bytes()).hexdigest() for entry in cp.split(':') if (jar := pathlib.Path(entry)).is_file() and jar.name.startswith('flink-')}, 'checks': checks}
            (OUT / ('flink-parallel-distinct-' + ('broadcast' if broadcast else 'parallel' if parallel>1 else 'dag' if stages else 'worker' if remote else 'local') + '-acceptance.json')).write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
            print(f'{len(checks)} parallel DISTINCT cases checked; '+str(sum(bool(c.get('known_reference_execution_error')) for c in checks))+' reference execution difference(s)',flush=True)
        finally:
            process.send_signal(signal.SIGINT)
            process.wait(timeout=10)
            for worker in workers:
                worker.send_signal(signal.SIGINT)
                worker.wait(timeout=10)


if __name__ == '__main__':
    main()
