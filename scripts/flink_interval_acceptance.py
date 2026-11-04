#!/usr/bin/env python3
"""Hash-bound fixed Flink day-time intervals in window/Watermark consumers."""
import collections
import hashlib
import json
import os
import pathlib
import subprocess
import tempfile
import urllib.error
import urllib.request
from concurrent_relational_acceptance import ROOT, fixture, wait
from explain_acceptance import start
from flink_expression_acceptance import normalized_type, normalized_row

OUT = ROOT / 'test-results'
RUNNER = ROOT / 'compatibility/flink-2.0-runner'


def sha(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def main():
    source = ROOT / 'compatibility/interval-cases.json'
    cases = json.loads(source.read_text())
    assert len({c['id'] for c in cases}) == len(cases)
    layout = os.environ.get('LUME_INTERVAL_LAYOUT', 'local')
    reuse = os.environ.get('LUME_INTERVAL_REUSE_REFERENCE') == '1'
    if not reuse:
        with (OUT / 'flink-interval-reference-build.log').open('w') as log:
            subprocess.run(['mvn', '-B', '-ntp', '-f', str(RUNNER / 'pom.xml'), '-DskipTests', 'package', 'dependency:build-classpath'], stdout=log, stderr=log, check=True, timeout=600)
    cp = str(RUNNER / 'target/classes') + ':' + (RUNNER / 'target/classpath.txt').read_text().strip()
    data = OUT / 'interval-oracle-fixtures'
    data.mkdir(exist_ok=True)
    input_path = data / 'input.json'
    timestamps = ['1969-12-31 23:59:58.999', '1969-12-31 23:59:59.000', '1969-12-31 23:59:59.001', '1969-12-31 23:59:59.999', '1970-01-01 00:00:00.000', '1970-01-01 00:00:00.124', '1970-01-01 00:00:00.125', '1970-01-01 00:00:00.249', '1970-01-01 00:00:00.250', '1970-01-01 00:00:00.999', '1970-01-01 00:00:01.000', '1970-01-01 00:00:01.001', '1970-01-01 00:00:01.234', '1970-01-01 00:00:02.345']
    input_path.write_text(''.join(json.dumps({'n': i, 'ts': ts}) + '\n' for i, ts in enumerate(timestamps)))
    for c in cases:
        table = 'iv_' + c['id'].replace('-', '_')
        c['setup'] = [f"CREATE TABLE {table}(n BIGINT,ts TIMESTAMP(3),WATERMARK FOR ts AS ts-{c['watermark']}) WITH ('connector'='filesystem','path'='{input_path}','format'='json')"]
        c['sql'] = c['sql'].replace('__S__', table)
    resolved = OUT / 'flink-interval-resolved-cases.json'
    resolved.write_text(json.dumps(cases, ensure_ascii=False, indent=2) + '\n')
    reference_path = OUT / 'flink-interval-reference.json'
    manifest = OUT / 'flink-interval-reference-provenance.json'
    provenance = {'cases_sha256': sha(source), 'resolved_sha256': sha(resolved), 'fixture_sha256': {str(input_path): sha(input_path)}, 'runner_source_sha256': sha(RUNNER / 'src/main/java/dev/lume/Reference.java'), 'runner_class_sha256': sha(RUNNER / 'target/classes/dev/lume/Reference.class'), 'jars_sha256': {str(p): sha(p) for p in cp.split(':') if pathlib.Path(p).is_file()}}
    if reuse:
        assert json.loads(manifest.read_text()) == {**provenance, 'reference_sha256': sha(reference_path)}, 'reference provenance changed'
    else:
        args = ['java', '-Xmx768m', *[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ['java.lang', 'java.util', 'java.io', 'java.nio']], '-Dorg.slf4j.simpleLogger.defaultLogLevel=error', '-cp', cp, 'dev.lume.Reference', str(resolved), str(reference_path)]
        with (OUT / 'flink-interval-reference.log').open('w') as log:
            subprocess.run(args, stdout=log, stderr=log, check=True, timeout=600)
        manifest.write_text(json.dumps({**provenance, 'reference_sha256': sha(reference_path)}, indent=2) + '\n')
    reference = json.loads(reference_path.read_text())
    assert reference['flink_version'] == '2.0.0'
    indexed = {(r['id'], r['mode']): r for r in reference['results']}
    assert len(indexed) == sum(len(c['modes']) for c in cases)
    binary, checks = sha(ROOT / 'target/debug/lume'), []
    with tempfile.TemporaryDirectory(prefix='lume-interval-oracle-') as tmp:
        with fixture(pathlib.Path(tmp), layout, rpc_version=19) as f:
            start(f, layout)
            for c in cases:
                for mode in c['modes']:
                    if layout in ['blocking', 'fanout'] and mode != 'batch':
                        continue
                    expected = indexed[(c['id'], mode)]
                    assert expected['accepted'] == c['accepted'], (c['id'], mode, expected)
                    sid = f.api('/sql/sessions', {})['id']
                    sql = f"SET 'execution.runtime-mode'='{mode}';" + ("SET 'parallelism.default'='4';" if layout == 'fanout' else '') + ';'.join(c['setup']) + ';' + c['sql']
                    request = urllib.request.Request(f.endpoint + '/api/v1/sql/sessions/' + sid + '/statements', data=json.dumps({'sql': sql}).encode(), headers={'Content-Type': 'application/json'})
                    try:
                        with urllib.request.urlopen(request, timeout=15) as response:
                            status, submission = response.status, json.load(response)
                    except urllib.error.HTTPError as error:
                        status, submission = error.code, json.load(error)
                    if not c['accepted']:
                        if submission.get('job_ids'):
                            wait(lambda: f.job(submission['job_ids'][0], 'failed'), 30)
                        else:
                            assert status >= 400 and submission.get('code'), (c['id'], submission)
                        checks.append({'id': c['id'], 'mode': mode, 'result': 'both rejected', 'flink_error': expected.get('error')})
                        continue
                    assert status == 202 and submission.get('job_ids'), (c['id'], mode, status, submission)
                    job = wait(lambda: f.job(submission['job_ids'][0]), 30)
                    types = [normalized_type(v['type']) for v in job['schema']]
                    wanted = [normalized_type(v['type']) for v in expected['schema']]
                    assert types == wanted, (c['id'], types, wanted)
                    nullable = [v['nullable'] for v in job['schema']]
                    assert nullable == [v['nullable'] for v in expected['schema']], (c['id'], nullable, expected['schema'])
                    actual, materialized = collections.Counter(normalized_row(row, types) for row in job['rows']), collections.Counter()
                    for row in expected['rows']:
                        materialized[normalized_row(row['values'], wanted)] += 1 if row['kind'].startswith('+') else -1
                    assert actual == +materialized, (c['id'], mode, job['rows'], expected)
                    checks.append({'id': c['id'], 'mode': mode, 'result': 'types nullable and row multisets match', 'types': types, 'nullable': nullable, 'rows': job['rows']})
            workers = f.record()
    assert binary == sha(ROOT / 'target/debug/lume')
    report = {'status': 'passed', 'scope': 'day-time interval literals in TUMBLE/HOP/CUMULATE and WATERMARK; fixed millisecond normalization, signs, qualifiers and rejections; not scalar interval values, year/month arithmetic or full Flink SQL', 'layout': layout, 'baseline': 'cc017da9ae12ea58d473d730a84d39440ef928a3', 'binary_sha256': binary, 'reference_provenance': json.loads(manifest.read_text()), 'checks': checks, 'worker_evidence': workers}
    (OUT / f'flink-interval-{layout}-acceptance.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
    print(layout, len(checks), 'Flink interval checks passed', flush=True)


if __name__ == '__main__':
    main()
