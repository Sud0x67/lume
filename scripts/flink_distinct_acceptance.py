#!/usr/bin/env python3
"""Compare DISTINCT results/types with the pinned, actual Flink 2.0.0."""
import collections
import hashlib
import json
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
    cases_path = ROOT / 'compatibility/distinct-cases.json'
    cases = json.loads(cases_path.read_text())
    assert len({c['id'] for c in cases}) == len(cases)
    with (OUT / 'flink-distinct-reference-build.log').open('w') as log:
        subprocess.run(['mvn', '-B', '-ntp', '-f', str(RUNNER / 'pom.xml'), '-DskipTests', 'package', 'dependency:build-classpath'], stdout=log, stderr=log, check=True, timeout=600)
    cp = str(RUNNER / 'target/classes') + ':' + (RUNNER / 'target/classpath.txt').read_text().strip()
    java = ['java', '-Xmx768m', *[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ('java.lang', 'java.util', 'java.io', 'java.nio')], '-Dorg.slf4j.simpleLogger.defaultLogLevel=error', '-cp', cp, 'dev.lume.Reference', str(cases_path), str(OUT / 'flink-distinct-reference.json')]
    with (OUT / 'flink-distinct-reference.log').open('w') as log:
        subprocess.run(java, stdout=log, stderr=log, check=True, timeout=240)
    reference = json.loads((OUT / 'flink-distinct-reference.json').read_text())
    assert reference['flink_version'] == '2.0.0'
    indexed = {(r['mode'], r['id']): r for r in reference['results']}
    assert len(indexed) == sum(len(c['modes']) for c in cases)
    checks = []
    with tempfile.TemporaryDirectory(prefix='lume-distinct-oracle-') as directory:
        p = subprocess.Popen([str(ROOT / 'target/debug/lume'), 'start', '--local', '--web-address', '127.0.0.1:0', '--data-dir', directory], cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            assert select.select([p.stdout], [], [], 20)[0]
            line = p.stdout.readline().strip()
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
                for mode in case['modes']:
                    expected = indexed[(mode, case['id'])]
                    assert expected['accepted'] == case.get('accepted', True), expected
                    session = api('/sql/sessions', {})['id']
                    submitted = api('/sql/sessions/' + session + '/statements', {'sql': f"SET 'execution.runtime-mode'='{mode}';" + case['sql']})
                    assert bool(submitted.get('job_ids')) == expected['accepted'], (case, mode, submitted)
                    if not expected['accepted']:
                        checks.append({'id': case['id'], 'mode': mode, 'result': 'both rejected'})
                        continue
                    until = time.monotonic() + 15
                    while True:
                        job = api('/jobs/' + submitted['job_ids'][0])
                        assert job['state'] != 'failed', job
                        if job['state'] == 'succeeded':
                            break
                        assert time.monotonic() < until, job
                        time.sleep(.01)
                    schema = [normalized_type(f['type']) for f in job['schema']]
                    wanted = [normalized_type(f['type']) for f in expected['schema']]
                    assert schema == wanted, (case, schema, wanted)
                    rows = [normalized_row(row, schema) for row in job['rows']]
                    # Stream DISTINCT uses a changelog; materialize it first.
                    materialized = collections.Counter()
                    for row in expected['rows']:
                        key = normalized_row(row['values'], wanted)
                        materialized[key] += 1 if row['kind'].startswith('+') else -1
                        assert materialized[key] >= 0, expected
                    assert collections.Counter(rows) == +materialized, (case, mode, rows, expected)
                    if case['ordered']:
                        assert all(r['kind'] == '+I' for r in expected['rows']), expected
                        assert rows == [normalized_row(r['values'], wanted) for r in expected['rows']], (case, mode, rows, expected)
                    checks.append({'id': case['id'], 'mode': mode, 'types': schema, 'rows': job['rows'], 'result': 'ordered rows match' if case['ordered'] else 'row multisets match'})
            jars = {jar_path.name: hashlib.sha256(jar_path.read_bytes()).hexdigest() for entry in cp.split(':') if (jar_path := pathlib.Path(entry)).is_file() and jar_path.name.startswith('flink-')}
            report = {'status': 'passed', 'scope': 'curated DISTINCT in streaming/batch, projected and aggregate rows, NULL/decimal/Unicode/timestamp/boolean/float, ordering and LIMIT; not full SQL, parallel distinct, nullable inference or arbitrary NaN payload equivalence', 'baseline': 'cc017da9ae12ea58d473d730a84d39440ef928a3', 'flink_version': '2.0.0', 'cases_sha256': hashlib.sha256(cases_path.read_bytes()).hexdigest(), 'flink_jars_sha256': jars, 'checks': checks}
            (OUT / 'flink-distinct-acceptance.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
            print(f'{len(checks)} Flink DISTINCT mode/case checks match', flush=True)
        finally:
            p.send_signal(signal.SIGINT)
            p.wait(timeout=10)


if __name__ == '__main__':
    main()
