#!/usr/bin/env python3
"""Public changing-relation SQL versus a fixed Flink 2.0.0 runtime."""
import collections
import json
import os
import subprocess
import tempfile
from pathlib import Path
from concurrent_relational_acceptance import ROOT, fixture, wait
from explain_acceptance import start
from flink_expression_acceptance import normalized_type, normalized_row
from flink_relational_time_acceptance import sha
OUT = ROOT / 'test-results'
RUNNER = ROOT / 'compatibility/flink-2.0-runner'


def reference():
    source = ROOT / 'compatibility/change-sql-cases.json'
    cases = json.loads(source.read_text())
    folder = OUT / 'change-sql-oracle'
    folder.mkdir(exist_ok=True)
    cp = str(RUNNER / 'target/classes') + ':' + (RUNNER / 'target/classpath.txt').read_text().strip()
    proof = {'cases_sha256': sha(source),
             'runner_source_sha256': sha(RUNNER / 'src/main/java/dev/lume/Reference.java'),
             'runner_class_sha256': sha(RUNNER / 'target/classes/dev/lume/Reference.class'),
             'jars_sha256': {str(p): sha(p) for p in cp.split(':') if Path(p).is_file()}}
    ref, manifest = folder / 'reference.json', folder / 'provenance.json'
    if os.environ.get('LUME_CHANGE_SQL_REUSE_REFERENCE') == '1':
        assert json.loads(manifest.read_text()) == {**proof, 'reference_sha256': sha(ref)}
    else:
        with (OUT / 'change-sql-flink-reference.log').open('w') as log:
            subprocess.run(['java', '-Xmx768m',
                            *[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ['java.lang', 'java.util', 'java.io', 'java.nio']],
                            '-Dorg.slf4j.simpleLogger.defaultLogLevel=error', '-cp', cp, 'dev.lume.Reference', str(source), str(ref)],
                           stdout=log, stderr=log, check=True, timeout=600)
        manifest.write_text(json.dumps({**proof, 'reference_sha256': sha(ref)}, indent=2) + '\n')
    result = json.loads(ref.read_text())
    assert result['flink_version'] == '2.0.0' and len(result['results']) == len(cases) * 2
    assert all(c['accepted'] for c in result['results']), [c for c in result['results'] if not c['accepted']]
    return cases, {(r['id'], r['mode']): r for r in result['results']}, json.loads(manifest.read_text())


def main():
    cases, reference_rows, proof = reference()
    if os.environ.get('LUME_CHANGE_SQL_REFERENCE_ONLY') == '1':
        print(len(reference_rows), 'fixed Flink results recorded', flush=True)
        return
    binary = sha(ROOT / 'target/debug/lume')
    evidence = Path(tempfile.mkdtemp(prefix='change-sql-flink-', dir=OUT))
    checks = []
    with fixture(evidence, 'local', workers=1, rpc_version=24) as f:
        start(f, 'local')
        for case in cases:
            for mode in ('streaming', 'batch'):
                expected = reference_rows[(case['id'], mode)]
                text = f"SET 'execution.runtime-mode'='{mode}';SET 'lume.memory.limit'='16777216';" + case['sql']
                job = f.submit(text)
                done = wait(lambda: f.job(job), 40)
                types = [normalized_type(v['type']) for v in done['schema']]
                assert types == [normalized_type(v['type']) for v in expected['schema']], (case['id'], mode, done['schema'], expected['schema'])
                assert [v['name'] for v in done['schema']] == [v['name'] for v in expected['schema']], (case['id'], done['schema'], expected['schema'])
                assert [v['nullable'] for v in done['schema']] == [v['nullable'] for v in expected['schema']], (case['id'], mode, done['schema'], expected['schema'])
                actual, want = collections.Counter(normalized_row(r, types) for r in done['rows']), collections.Counter()
                for row in expected['rows']:
                    want[normalized_row(row['values'], types)] += 1 if row['kind'].startswith('+') else -1
                assert actual == +want, (case['id'], mode, actual, want)
                if mode == 'streaming':
                    point = done['checkpoints'][-1]
                    cut = json.loads(json.loads(Path(point['location']).read_text())['payload'])
                    assert cut['version'] == 2 and cut['profile'] == 'sql_change_task'
                    assert cut['submission']['plan']['wire_version'] == 9 and cut['submission']['sql'] == text
                    assert done['checkpoint_scope'] == 'sql_change_task'
                checks.append({'id': case['id'], 'mode': mode, 'done': done})
                print(case['id'], mode, 'matches fixed Flink schema and materialized result', flush=True)
        idle = f.record()
    assert sha(ROOT / 'target/debug/lume') == binary
    (OUT / 'change-sql-flink-acceptance.json').write_text(json.dumps({
        'status': 'passed', 'binary_sha256': binary, 'reference_provenance': proof,
        'evidence_root': str(evidence), 'checks': checks, 'worker_evidence': idle,
    }, indent=2) + '\n')


if __name__ == '__main__':
    main()
