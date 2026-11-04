#!/usr/bin/env python3
"""Compare computed-column results/types with the pinned, actual Flink 2.0.0."""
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
    cases_path = ROOT / 'compatibility/computed-cases.json'
    cases = json.loads(cases_path.read_text())
    assert len({c['id'] for c in cases}) == len(cases)
    with (OUT / 'flink-computed-reference-build.log').open('w') as log:
        subprocess.run(['mvn', '-B', '-ntp', '-f', str(RUNNER / 'pom.xml'), '-DskipTests', 'package', 'dependency:build-classpath'], stdout=log, stderr=log, check=True, timeout=600)
    cp = str(RUNNER / 'target/classes') + ':' + (RUNNER / 'target/classpath.txt').read_text().strip()
    java = ['java', '-Xmx768m', *[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ('java.lang', 'java.util', 'java.io', 'java.nio')], '-Dorg.slf4j.simpleLogger.defaultLogLevel=error', '-cp', cp, 'dev.lume.Reference', str(cases_path), str(OUT / 'flink-computed-reference.json')]
    checks = []
    with tempfile.TemporaryDirectory(prefix='lume-computed-oracle-') as directory:
        data = pathlib.Path(directory)
        json_input=data/'input.json'
        json_input.write_text('\n'.join(json.dumps(row) for row in [
            {'qty':2,'price':'1.25','name':'a','raw_ts':'2025-01-01 00:00:01.000','amount':999},
            {'qty':3,'price':'2.10','name':'流','raw_ts':'2025-01-01 00:00:02.000','twice':888},
            {'qty':None,'price':'4.00','name':None,'raw_ts':'2025-01-01 00:00:03.000'},
            {'qty':4,'price':None,'name':'b','raw_ts':'2025-01-01 00:00:04.000'}])+ '\n')
        csv_input=data/'input.csv';csv_input.write_text('1,a\n2,b\n3,流\n')
        for case in cases:
            case['setup']=[sql.replace('{INPUT_JSON}',str(json_input)).replace('{INPUT_CSV}',str(csv_input)) for sql in case['setup']]
        resolved_path=OUT/'flink-computed-resolved-cases.json';resolved_path.write_text(json.dumps(cases,ensure_ascii=False,indent=2))
        # Setup needs the same physical fixtures on both runtimes.
        reference_args=java.copy();reference_args[-2]=str(resolved_path)
        with (OUT/'flink-computed-reference.log').open('w') as log:
            subprocess.run(reference_args,stdout=log,stderr=log,check=True,timeout=240)
        reference=json.loads((OUT/'flink-computed-reference.json').read_text())
        assert reference['flink_version']=='2.0.0'
        indexed={(r['mode'],r['id']):r for r in reference['results']}
        assert len(indexed)==sum(len(c['modes']) for c in cases)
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
                    assert expected['accepted'] == case.get('accepted_modes',{}).get(mode,case.get('accepted',True)),expected
                    session = api('/sql/sessions', {})['id']
                    submitted = api('/sql/sessions/' + session + '/statements', {'sql': f"SET 'execution.runtime-mode'='{mode}';" + ';'.join(case['setup'])+';'+case['sql']})
                    if not expected['accepted']:
                        phase='submission'
                        if submitted.get('job_ids'):
                            until=time.monotonic()+15
                            while True:
                                rejected=api('/jobs/'+submitted['job_ids'][0])
                                if rejected['state'] in ('failed','succeeded'):break
                                assert time.monotonic()<until,rejected
                                time.sleep(.01)
                            assert rejected['state']=='failed',(case,mode,rejected,expected)
                            phase='execution'
                        checks.append({'id':case['id'],'mode':mode,'result':'both rejected','native_phase':phase,'flink_validated':expected.get('validated',False),'flink_error':expected.get('error'),'flink_causes':expected.get('causes',[])})
                        continue
                    assert submitted.get('job_ids'),(case,mode,submitted)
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
                    if case.get('ordered',False):
                        assert all(r['kind'] == '+I' for r in expected['rows']), expected
                        assert rows == [normalized_row(r['values'], wanted) for r in expected['rows']], (case, mode, rows, expected)
                    checks.append({'id': case['id'], 'mode': mode, 'types': schema, 'rows': job['rows'], 'result': 'ordered rows match' if case.get('ordered',False) else 'row multisets match'})
            jars = {jar_path.name: hashlib.sha256(jar_path.read_bytes()).hexdigest() for entry in cp.split(':') if (jar_path := pathlib.Path(entry)).is_file() and jar_path.name.startswith('flink-')}
            report = {'status': 'passed', 'scope': 'computed-column DDL acceptance, dependency resolution, physical file decoding, filters and derived event-time windows in streaming/batch; not complete expression functions or nullable inference', 'baseline': 'cc017da9ae12ea58d473d730a84d39440ef928a3', 'flink_version': '2.0.0', 'cases_sha256': hashlib.sha256(cases_path.read_bytes()).hexdigest(), 'flink_jars_sha256': jars, 'checks': checks}
            (OUT / 'flink-computed-acceptance.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n')
            print(f'{len(checks)} Flink computed-column mode/case checks match', flush=True)
        finally:
            p.send_signal(signal.SIGINT)
            p.wait(timeout=10)


if __name__ == '__main__':
    main()
