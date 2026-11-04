#!/usr/bin/env python3
"""Flink 2.0 result/type oracle for every retained global staged decision."""
import collections
import json
import os
from pathlib import Path
import subprocess
from global_change_stages_acceptance import ROOT, OUT, sha
from flink_expression_acceptance import normalized_type, normalized_row


def main():
    accepted = json.loads((OUT/'mixed-stages-acceptance.json').read_text())
    assert accepted['status'] == 'passed'
    root = Path(accepted['evidence_root'])
    fixtures = root/'reference-inputs'
    fixtures.mkdir(exist_ok=True)
    (fixtures/'empty.json').write_text('')
    first = Path(next(c['scenario'] for c in accepted['checks'] if 'transport' in c)).parent
    for table in ['a', 'b']:
        (fixtures/f'{table}.json').write_bytes((first/f'{table}.json').read_bytes())
    any_decision = json.loads(json.loads(Path(next(iter(accepted['decisions_sha256']))).read_text())['payload'])
    query = "WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) SELECT COALESCE(q.k,b.k) AS k,COUNT(*) AS n,SUM(q.n) AS total FROM q FULL JOIN b ON q.k=b.k GROUP BY COALESCE(q.k,b.k)"
    assert any_decision['spec']['submission']['sql'].endswith(query)
    cases = []
    (fixtures/'b-head.json').write_text('\n'.join((fixtures/'b.json').read_text().splitlines()[:2])+'\n')
    for prefix, a, b in [(0, 'empty', 'empty'), (4, 'a', 'b-head'), (6, 'a', 'b')]:
        setup = [f"CREATE TABLE {name}{prefix}(k BIGINT,v BIGINT) WITH('connector'='filesystem','path'='{fixtures/file}.json','format'='json')" for name, file in [('ag', a), ('bg', b)]]
        sql = query.replace('FROM a ', f'FROM ag{prefix} ').replace('FULL JOIN b ', f'FULL JOIN bg{prefix} b ')
        cases.append({'id': f'global-{prefix}', 'setup': setup, 'sql': sql})
    cases_path = root/'flink-cases.json'
    cases_path.write_text(json.dumps(cases, indent=2)+'\n')
    runner = ROOT/'compatibility/flink-2.0-runner'
    # Use the exact already-accepted primary-source runner and fixed release
    # dependencies. Never silently rebuild or switch the reference version.
    fixed = json.loads((OUT/'change-stages-flink-acceptance.json').read_text())['reference_provenance']
    assert sha(runner/'src/main/java/dev/lume/Reference.java') == fixed['runner_source_sha256']
    assert sha(runner/'target/classes/dev/lume/Reference.class') == fixed['runner_class_sha256']
    jars = (runner/'target/classpath.txt').read_text().strip().split(':')
    for p in jars:
        assert sha(p) == fixed['jars_sha256'][p]
    cp = str(runner/'target/classes')+':'+':'.join(jars)
    reference_path = root/'flink-reference.json'
    log = OUT/'mixed-stages-flink.log'
    java = ['java', '-Xmx768m', *[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ['java.lang', 'java.util', 'java.io', 'java.nio']], '-Dorg.slf4j.simpleLogger.defaultLogLevel=error', '-cp', cp, 'dev.lume.Reference', str(cases_path), str(reference_path)]
    expected_reference = os.environ.get('LUME_MIXED_STAGES_REFERENCE_SHA256')
    if expected_reference:
        assert sha(reference_path) == expected_reference
    else:
        with log.open('w') as output:
            subprocess.run(java, stdout=output, stderr=output, cwd=ROOT, check=True)
    reference = json.loads(reference_path.read_text())
    assert reference['flink_version'] == '2.0.0' and len(reference['results']) == 6
    expected = {(r['mode'], r['id']): r for r in reference['results']}
    checks = []
    for path, h in accepted['decisions_sha256'].items():
        assert sha(path) == h
        d = json.loads(json.loads(Path(path).read_text())['payload'])
        prefix = sum(s['cut']['state']['offset'] for s in d['sources'])
        root_stage = d['stages'][-1]
        for mode in ['streaming', 'batch']:
            want = expected[mode, f'global-{prefix}']
            assert want['accepted'], want
            types = [normalized_type(f['type']) for f in want['schema']]
            plan = d['spec']['submission']['plan']
            assert plan['wire_version'] == 9
            schema = plan['kernel']['output_schema']
            wire_types = {'Int64': 'BIGINT', 'Float64': 'DOUBLE', 'Boolean': 'BOOLEAN', 'String': 'STRING'}
            assert [wire_types[f['data_type']] for f in schema] == types, (schema, want['schema'])
            assert [(f['name'], f['nullable']) for f in schema] == [(f['name'], f['nullable']) for f in want['schema']]
            actual = collections.Counter()
            for f in root_stage['output']['files']:
                p = Path(f['path'])
                if not p.exists(): p = Path(root_stage['output']['prepared']['pending'])
                assert sha(p) == f['sha256']
                for line in p.read_text().splitlines():
                    r = json.loads(line)
                    row = [None if v == 'Null' else str(v['Int']) for v in r['values']]
                    actual[normalized_row(row, types)] += 1 if r['op'] in ['+I', '+U'] else -1
            rows = collections.Counter()
            for r in want['rows']:
                rows[normalized_row(r['values'], types)] += 1 if r['kind'].startswith('+') else -1
            assert +actual == +rows, (path, mode, actual, rows)
            checks.append({'decision': path, 'mode': mode, 'prefix': prefix, 'matched': True})
    report = {'status': 'passed', 'flink_version': '2.0.0', 'reference_cases': 6,
              'decision_mode_checks': len(checks), 'checks': checks,
              'reference': str(reference_path), 'reference_sha256': sha(reference_path),
              'cases': str(cases_path), 'cases_sha256': sha(cases_path),
              'runner_source_sha256': fixed['runner_source_sha256'], 'runner_class_sha256': fixed['runner_class_sha256'],
              'jars_sha256': {p: sha(p) for p in jars}, 'fixture_sha256': {str(p): sha(p) for p in fixtures.iterdir()},
              'log': str(log), 'log_sha256': sha(log), 'script_sha256': sha(Path(__file__))}
    (OUT/'mixed-stages-flink-acceptance.json').write_text(json.dumps(report, indent=2)+'\n')
    print('Flink global staged decisions passed:', len(checks), 'decision/mode checks', flush=True)


if __name__ == '__main__':
    main()
