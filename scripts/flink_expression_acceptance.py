#!/usr/bin/env python3
"""Compare the actual fixed Flink release with native Lume SQL in both modes."""
import collections
import datetime
import hashlib
import json
import pathlib
import re
import select
import signal
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
RUNNER = ROOT/'compatibility/flink-2.0-runner'
RESULTS = ROOT/'test-results'


def normalized_type(value):
    value = re.sub(r'\s+', '', value).upper()
    if value.startswith(('CHAR(', 'VARCHAR(')):
        return 'STRING'
    return value


def normalized_row(row, schema):
    values = []
    for value, kind in zip(row, schema, strict=True):
        if value is None:
            values.append(None)
        elif kind == 'BOOLEAN':
            values.append(str(value).lower())
        elif kind == 'DOUBLE':
            values.append(float(value).hex())
        elif kind.startswith('TIMESTAMP'):
            values.append(datetime.datetime.fromisoformat(value.replace(' ', 'T')).isoformat(timespec='milliseconds'))
        else:
            values.append(str(value))
    return tuple(values)


def main():
    RESULTS.mkdir(exist_ok=True)
    cases = json.loads((ROOT/'compatibility/expression-cases.json').read_text())
    assert len({c['id'] for c in cases}) == len(cases)
    with (RESULTS/'flink-reference-build.log').open('w') as log:
        built = subprocess.run(['mvn', '-B', '-ntp', '-f', str(RUNNER/'pom.xml'), '-DskipTests', 'package', 'dependency:build-classpath'], stdout=log, stderr=log, timeout=600)
    assert built.returncode == 0, 'reference build failed: test-results/flink-reference-build.log'
    classpath = str(RUNNER/'target/classes')+':'+(RUNNER/'target/classpath.txt').read_text().strip()
    java = ['java', '-Xmx768m', *[f'--add-opens=java.base/{package}=ALL-UNNAMED' for package in ['java.lang', 'java.util', 'java.io', 'java.nio']], '-Dorg.slf4j.simpleLogger.defaultLogLevel=error', '-cp', classpath, 'dev.lume.Reference', str(ROOT/'compatibility/expression-cases.json'), str(RESULTS/'flink-expression-reference.json')]
    with (RESULTS/'flink-reference-runtime.log').open('w') as log:
        executed = subprocess.run(java, stdout=log, stderr=log, timeout=300)
    assert executed.returncode == 0, 'reference execution failed: test-results/flink-reference-runtime.log'
    reference = json.loads((RESULTS/'flink-expression-reference.json').read_text())
    assert reference['flink_version'] == '2.0.0'
    indexed = {(r['mode'], r['id']): r for r in reference['results']}
    assert len(indexed) == 2*len(cases)
    print(f'Flink 2.0.0 reference finished: {len(indexed)} mode/case results', flush=True)

    with tempfile.TemporaryDirectory(prefix='lume-flink-expressions-') as directory:
        engine = subprocess.Popen([str(ROOT/'target/debug/lume'), 'start', '--local', '--web-address', '127.0.0.1:0', '--data-dir', directory], cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        evidence = []
        failures = []
        differences = []
        try:
            assert select.select([engine.stdout], [], [], 20)[0], 'Lume startup timed out'
            line = engine.stdout.readline().strip()
            assert line.startswith('Lume Console http://'), line
            endpoint = line.split('Lume Console ')[1]

            def api(route, body=None):
                request = urllib.request.Request(endpoint+'/api/v1'+route, data=json.dumps(body).encode() if body is not None else None, headers={'Content-Type': 'application/json'})
                try:
                    with urllib.request.urlopen(request, timeout=10) as response:
                        return response.status, json.load(response)
                except urllib.error.HTTPError as error:
                    return error.code, json.load(error)

            for mode in ['streaming', 'batch']:
                _, session = api('/sql/sessions', {})
                for case in cases:
                    expected = indexed[(mode, case['id'])]
                    status, submission = api('/sql/sessions/'+session['id']+'/statements', {'sql': f"SET 'execution.runtime-mode'='{mode}'; "+case['sql']})
                    accepted = status < 400 and not submission.get('code') and bool(submission.get('job_ids'))
                    item = {'id': case['id'], 'mode': mode, 'flink_accepted': expected['accepted'], 'lume_accepted': accepted}
                    if expected['accepted'] != case['accepted'] or accepted != expected['accepted']:
                        item.update(error='acceptance mismatch', reference=expected, lume=submission)
                        failures.append(item)
                        continue
                    if not accepted:
                        item['result'] = 'both rejected before execution'
                        evidence.append(item)
                        continue
                    job_id = submission['job_ids'][0]
                    until = time.monotonic()+15
                    while True:
                        _, job = api('/jobs/'+job_id)
                        if job['state'] in ['succeeded', 'failed', 'cancelled']:
                            break
                        assert time.monotonic() < until, job
                        time.sleep(.01)
                    schema = [normalized_type(s['type']) for s in job['schema']]
                    expected_schema = [normalized_type(s['type']) for s in expected['schema']]
                    materialized = collections.Counter()
                    for row in expected['rows']:
                        key = normalized_row(row['values'], expected_schema)
                        materialized[key] += 1 if row['kind'].startswith('+') else -1
                        assert materialized[key] >= 0, expected
                    actual = collections.Counter(normalized_row(row, schema) for row in job['rows'])
                    difference = case.get('intentional_differences', {}).get(mode)
                    if difference:
                        expected_native = collections.Counter(normalized_row(row, schema) for row in difference['lume_rows'])
                        expected_flink = collections.Counter(normalized_row(row, expected_schema) for row in difference['flink_rows'])
                        if job['state'] == 'succeeded' and schema == expected_schema and actual == expected_native and +materialized == expected_flink:
                            item.update(reason=difference['reason'], reference_rows=difference['flink_rows'], lume_rows=job['rows'], types=schema)
                            differences.append(item)
                            continue
                        item.update(error='registered difference changed', reference=expected, lume=job)
                        failures.append(item)
                        continue
                    if job['state'] != 'succeeded' or schema != expected_schema or +materialized != actual:
                        item.update(error='type/value/execution mismatch', reference=expected, lume=job)
                        failures.append(item)
                    else:
                        item.update(result='logical types and final row multiset match', types=schema, rows=job['rows'])
                        evidence.append(item)
            jars = {}
            for entry in classpath.split(':'):
                path = pathlib.Path(entry)
                if path.is_file() and path.name.startswith('flink-'):
                    jars[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
            report = {'status': 'failed' if failures else 'passed', 'scope': 'curated scalar/conditional/VALUES/aggregate expressions in streaming and batch; not full Flink SQL, connector, nullability or CHAR/VARCHAR length compatibility', 'baseline': 'cc017da9ae12ea58d473d730a84d39440ef928a3', 'flink_version': reference['flink_version'], 'cases_sha256': hashlib.sha256((ROOT/'compatibility/expression-cases.json').read_bytes()).hexdigest(), 'flink_jars_sha256': jars, 'checks': evidence, 'intentional_differences': differences, 'failures': failures}
            (RESULTS/'flink-expression-acceptance.json').write_text(json.dumps(report, ensure_ascii=False, indent=2)+'\n')
            print(f"{len(evidence)} checks match; {len(differences)} registered differences verified; {len(failures)} unregistered mismatches; report test-results/flink-expression-acceptance.json", flush=True)
            for mismatch in failures:
                print(mismatch['mode'], mismatch['id'], mismatch['error'], flush=True)
            assert not failures, 'Flink expression differential failed; inspect the report'
        finally:
            if engine.poll() is None:
                engine.send_signal(signal.SIGINT)
                engine.wait(timeout=10)


if __name__ == '__main__':
    main()
