#!/usr/bin/env python3
"""Hash-bound Flink 2.0 streaming/batch SQL differential, three native layouts."""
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
    source = ROOT / 'compatibility/stream-union-cases.json'
    cases = json.loads(source.read_text())
    assert len({c['id'] for c in cases}) == len(cases)
    reuse = os.environ.get('LUME_STREAM_UNION_REUSE_REFERENCE') == '1'
    if not reuse:
        with (OUT / 'flink-stream-union-reference-build.log').open('w') as log:
            subprocess.run(['mvn', '-B', '-ntp', '-f', str(RUNNER / 'pom.xml'), '-DskipTests', 'package', 'dependency:build-classpath'], stdout=log, stderr=log, check=True, timeout=600)
    cp = str(RUNNER / 'target/classes') + ':' + (RUNNER / 'target/classpath.txt').read_text().strip()
    data = OUT / 'stream-union-oracle-fixtures'
    data.mkdir(exist_ok=True)
    fixture_paths = []
    for name in ['a', 'b']:
        path = data / (name + '.json')
        path.write_text(''.join(json.dumps({'n': n}) + '\n' for n in ([1, 1, 2, 3, 4] if name == 'a' else [2, 3, 3, 5, 6])))
        fixture_paths.append(path)
    for c in cases:
        if c.get('file_setup'):
            names = [c['id'].replace('-', '_') + '_' + n for n in ['a', 'b']]
            c['setup'] = [f"CREATE TABLE {n}(n BIGINT) WITH ('connector'='filesystem','path'='{p}','format'='json')" for n, p in zip(names, fixture_paths)]
            c['sql'] = c['sql'].replace('__A__', names[0]).replace('__B__', names[1])
    resolved = OUT / 'flink-stream-union-resolved-cases.json'
    resolved.write_text(json.dumps(cases, ensure_ascii=False, indent=2) + '\n')
    reference_path = OUT / 'flink-stream-union-reference.json'
    manifest = OUT / 'flink-stream-union-reference-provenance.json'
    provenance = {'cases_sha256': sha(source), 'resolved_sha256': sha(resolved), 'fixture_sha256': {str(p): sha(p) for p in fixture_paths}, 'runner_source_sha256': sha(RUNNER / 'src/main/java/dev/lume/Reference.java'), 'runner_class_sha256': sha(RUNNER / 'target/classes/dev/lume/Reference.class'), 'jars_sha256': {str(p): sha(p) for p in cp.split(':') if pathlib.Path(p).is_file()}}
    if reuse:
        assert json.loads(manifest.read_text()) == {**provenance, 'reference_sha256': sha(reference_path)}, 'reference provenance changed'
    else:
        args = ['java', '-Xmx768m', *[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ['java.lang', 'java.util', 'java.io', 'java.nio']], '-Dorg.slf4j.simpleLogger.defaultLogLevel=error', '-cp', cp, 'dev.lume.Reference', str(resolved), str(reference_path)]
        with (OUT / 'flink-stream-union-reference.log').open('w') as log:
            subprocess.run(args, stdout=log, stderr=log, check=True, timeout=600)
        manifest.write_text(json.dumps({**provenance, 'reference_sha256': sha(reference_path)}, indent=2) + '\n')
    reference = json.loads(reference_path.read_text())
    assert reference['flink_version'] == '2.0.0'
    indexed = {(r['id'], r['mode']): r for r in reference['results']}
    assert len(indexed) == sum(len(c['modes']) for c in cases)
    binary = sha(ROOT / 'target/debug/lume')
    for layout in os.environ.get('LUME_STREAM_UNION_LAYOUTS', 'local,whole,durable').split(','):
        checks = []
        with tempfile.TemporaryDirectory(prefix='lume-stream-union-oracle-') as tmp, fixture(pathlib.Path(tmp), layout, workers=3 if 'pipeline' in layout else 2, slots=4 if 'pipeline' in layout else 1, rpc_version=21 if 'pipeline' in layout else 20) as f:
            start(f, layout)
            for c in cases:
                for mode in c['modes']:
                    # The existing durable batch relation journal is a separate,
                    # still unsupported layout; all streaming cases run here.
                    if layout in ['durable', 'pipeline', 'durable-pipeline'] and mode == 'batch':
                        continue
                    expected = indexed[(c['id'], mode)]
                    assert expected['accepted'] == c['accepted'], (c['id'], mode, expected)
                    sid = f.api('/sql/sessions', {})['id']
                    sql = f"SET 'execution.runtime-mode'='{mode}';" + ';'.join(c.get('setup', [])) + ';' + c['sql']
                    request = urllib.request.Request(f.endpoint + '/api/v1/sql/sessions/' + sid + '/statements', data=json.dumps({'sql': sql}).encode(), headers={'Content-Type': 'application/json'})
                    try:
                        with urllib.request.urlopen(request, timeout=15) as response:
                            status, submission = response.status, json.load(response)
                    except urllib.error.HTTPError as error:
                        status, submission = error.code, json.load(error)
                    if not c['accepted']:
                        assert status >= 400 and submission.get('code') and not submission.get('job_ids'), (c['id'], submission)
                        checks.append({'id': c['id'], 'mode': mode, 'result': 'both rejected', 'flink_error': expected.get('error'), 'lume_error': submission})
                        continue
                    assert status == 202 and submission.get('job_ids'), (c['id'], mode, status, submission)
                    job = wait(lambda: f.job(submission['job_ids'][0]), 30)
                    types = [normalized_type(v['type']) for v in job['schema']]
                    wanted = [normalized_type(v['type']) for v in expected['schema']]
                    assert types == wanted, (c['id'], mode, types, wanted)
                    nullable = [v['nullable'] for v in job['schema']]
                    assert nullable == [v['nullable'] for v in expected['schema']], (c['id'], mode, nullable, expected['schema'])
                    names = [v['name'] for v in job['schema']]
                    assert names == [v['name'] for v in expected['schema']], (c['id'], mode, names, expected['schema'])
                    actual, materialized = collections.Counter(normalized_row(row, types) for row in job['rows']), collections.Counter()
                    for row in expected['rows']:
                        materialized[normalized_row(row['values'], wanted)] += 1 if row['kind'].startswith('+') else -1
                    assert actual == +materialized, (c['id'], mode, job['rows'], expected)
                    checks.append({'id': c['id'], 'mode': mode, 'result': 'types nullable names and materialized row multisets match', 'types': types, 'nullable': nullable, 'names': names, 'rows': job['rows']})
            workers = f.record()
        assert binary == sha(ROOT / 'target/debug/lume')
        report = {'status': 'passed', 'scope': 'stateless streaming UNION ALL/derived inputs and root aggregate; batch counterpart for local/whole; no stateful private branches; v21 multi-Source graph for pipeline layouts', 'layout': layout, 'baseline': 'cc017da9ae12ea58d473d730a84d39440ef928a3', 'binary_sha256': binary, 'reference_provenance': json.loads(manifest.read_text()), 'checks': checks, 'worker_evidence': workers}
        (OUT / f'flink-stream-union-{layout}-acceptance.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
        print(layout, len(checks), 'Flink streaming UNION ALL checks passed', flush=True)


if __name__ == '__main__':
    main()
