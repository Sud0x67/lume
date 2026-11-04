#!/usr/bin/env python3
"""Pinned Flink results for the actual keyed component failure/rescale runs."""
import collections
import json
from pathlib import Path
import subprocess
from keyed_stages_acceptance import QUERIES
from change_task_acceptance import ROOT, OUT, sha, scalar
from flink_expression_acceptance import normalized_row, normalized_type


def main():
    accepted_path = OUT / 'keyed-stages-acceptance.json'
    accepted = json.loads(accepted_path.read_text())
    assert accepted['status'] == 'passed' and len(accepted['checks']) == 8
    assert sha(accepted['driver_path']) == accepted['driver_sha256']
    root = OUT / 'keyed-stages-flink'
    root.mkdir(exist_ok=True)
    setup = ['DROP TABLE IF EXISTS a', 'DROP TABLE IF EXISTS b']
    fixtures = {}
    for name, rows in accepted['inputs'].items():
        p = (root / f'{name}.json').resolve()
        p.write_text(''.join(json.dumps(row) + '\n' for row in rows))
        fixtures[str(p)] = sha(p)
        setup.append(f"CREATE TABLE {name}(k BIGINT,v BIGINT) WITH('connector'='filesystem','path'='{p}','format'='json')")
    cases = [{'id': f'keyed-{i}', 'setup': setup, 'sql': query} for i, query in enumerate(QUERIES)]
    cases_path = root / 'cases.json'
    cases_path.write_text(json.dumps(cases, indent=2) + '\n')
    runner = ROOT / 'compatibility/flink-2.0-runner'
    fixed = json.loads((OUT / 'change-stages-flink-acceptance.json').read_text())['reference_provenance']
    assert sha(runner / 'src/main/java/dev/lume/Reference.java') == fixed['runner_source_sha256']
    assert sha(runner / 'target/classes/dev/lume/Reference.class') == fixed['runner_class_sha256']
    jars = (runner / 'target/classpath.txt').read_text().strip().split(':')
    assert all(sha(p) == fixed['jars_sha256'][p] for p in jars)
    reference_path = root / 'reference.json'
    java = ['java', '-Xmx768m', *[f'--add-opens=java.base/{p}=ALL-UNNAMED'
            for p in ['java.lang', 'java.util', 'java.io', 'java.nio']],
            '-Dorg.slf4j.simpleLogger.defaultLogLevel=error', '-cp',
            str(runner / 'target/classes') + ':' + ':'.join(jars), 'dev.lume.Reference',
            str(cases_path), str(reference_path)]
    log = OUT / 'keyed-stages-flink.log'
    with log.open('w') as output:
        subprocess.run(java, cwd=ROOT, stdout=output, stderr=output, check=True)
    reference = json.loads(reference_path.read_text())
    assert reference['flink_version'] == '2.0.0' and len(reference['results']) == 4
    checks = []
    for result in reference['results']:
        assert result['accepted'], result
        types = [normalized_type(f['type']) for f in result['schema']]
        assert types == ['BIGINT'] * 3
        rows = collections.Counter()
        for row in result['rows']:
            rows[normalized_row(row['values'], types)] += 1 if row['kind'].startswith('+') else -1
        query = QUERIES[int(result['id'].split('-')[1])]
        for case in accepted['checks']:
            if case['query'] != query:
                continue
            native = case['result']
            actual = collections.Counter(normalized_row([scalar(v) for v in row], types) for row in native['rows'])
            assert actual == +rows, (case['case'], result, actual)
            assert [(f['name'], f['nullable']) for f in result['schema']] == [(f['name'], f['nullable']) for f in native['schema']]
            assert all(f['data_type'] == 'Int64' for f in native['schema']), native['schema']
            checks.append({'case': case['case'], 'mode': result['mode'], 'query': query,
                           'reference_id': result['id'], 'matched': True})
    report = {'status': 'passed', 'scope': 'two keyed component queries; 8 real failure/rescale cases; not full SQL compatibility',
              'driver_sha256': accepted['driver_sha256'], 'checks': checks, 'reference': str(reference_path),
              'reference_sha256': sha(reference_path), 'cases': str(cases_path), 'cases_sha256': sha(cases_path),
              'fixtures_sha256': fixtures, 'jars_sha256': {p: sha(p) for p in jars},
              'runner_source_sha256': fixed['runner_source_sha256'], 'runner_class_sha256': fixed['runner_class_sha256'],
              'acceptance_sha256': sha(accepted_path), 'log': str(log), 'log_sha256': sha(log), 'script_sha256': sha(Path(__file__))}
    (OUT / 'keyed-stages-flink-acceptance.json').write_text(json.dumps(report, indent=2) + '\n')
    print('keyed component fixed Flink checks passed:', len(checks), flush=True)


if __name__ == '__main__':
    main()
