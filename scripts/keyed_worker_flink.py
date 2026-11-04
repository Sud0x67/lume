#!/usr/bin/env python3
"""Compare actual public Worker32 committed cuts with pinned Flink 2.0.0."""
import collections
import json
from pathlib import Path
import subprocess
import sys
from keyed_worker_acceptance import ROOT, OUT, QUERY, decision, sha
from keyed_sql_acceptance import output, sources, states, physical
from flink_expression_acceptance import normalized_type


def run(root, extra_roots=()):
    root = Path(root).resolve()
    extra_roots = [Path(p).resolve() for p in extra_roots]
    accepted = json.loads((root/'summary.json').read_text())
    assert accepted['status'] == 'passed' and (accepted.get('public_parallel_sql_delivered') or accepted.get('same_job_recovery_delivered'))
    assert sha(root/'lume') == accepted['binary_sha256']
    for other in extra_roots:
        report=json.loads((other/'summary.json').read_text())
        assert report['status']=='passed' and report['binary_sha256']==accepted['binary_sha256']
    folder = root/'flink'
    folder.mkdir()
    decisions, unique, cases, fixtures = {}, {}, [], {}
    for path in sorted(p for source_root in [root,*extra_roots] for p in source_root.glob('**/keyed-sql-[0-9]*.json')):
        d = decision(path)
        if not path.with_name(f"keyed-sql-release-{d['round']['epoch']:020}.json").is_file():
            continue
        generated = "'datagen'" in d['spec']['submission']['sql']
        offsets = tuple(s['delivered'] for s in sources(d))
        key = (generated, *offsets)
        decisions[str(path)] = (d, key)
        if key in unique:
            continue
        case_id = f"{'generated' if generated else 'file'}-{offsets[0]}-{offsets[1]}"
        unique[key] = case_id
        a = [(i%4,1) for i in range(1,offsets[0]+1)] if generated else [(1,10),(1,20),(2,7),(None,0)][:offsets[0]]
        b = [(i%4,1) for i in range(1,offsets[1]+1)] if generated else [(1,3),(3,4),(None,9)][:offsets[1]]
        setup = ['DROP TABLE IF EXISTS a','DROP TABLE IF EXISTS b']
        for table, rows in [('a',a),('b',b)]:
            fixture = folder/f'{case_id}-{table}.json'
            fixture.write_text(''.join(json.dumps({'k':k,'v':v})+'\n' for k,v in rows))
            fixtures[str(fixture)] = sha(fixture)
            setup.append(f"CREATE TABLE {table}(k BIGINT,v BIGINT) WITH('connector'='filesystem','path'='{fixture}','format'='json')")
        cases.append({'id':case_id,'setup':setup,'sql':QUERY})
    casepath = folder/'cases.json'
    casepath.write_text(json.dumps(cases,indent=2))
    runner = ROOT/'compatibility/flink-2.0-runner'
    fixed = json.loads((OUT/'change-stages-flink-acceptance.json').read_text())['reference_provenance']
    assert sha(runner/'src/main/java/dev/lume/Reference.java') == fixed['runner_source_sha256']
    assert sha(runner/'target/classes/dev/lume/Reference.class') == fixed['runner_class_sha256']
    jars = (runner/'target/classpath.txt').read_text().strip().split(':')
    assert all(sha(p) == fixed['jars_sha256'][p] for p in jars)
    reference = folder/'reference.json'
    java = ['java','-Xmx768m',*[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ['java.lang','java.util','java.io','java.nio']],
            '-Dorg.slf4j.simpleLogger.defaultLogLevel=error','-cp',str(runner/'target/classes')+':'+':'.join(jars),
            'dev.lume.Reference',str(casepath),str(reference)]
    print('fixed Flink cases',len(cases),'actual committed cuts',len(decisions),flush=True)
    with (folder/'runtime.log').open('w') as log:
        subprocess.run(java,cwd=ROOT,stdout=log,stderr=log,check=True)
    ref = json.loads(reference.read_text())
    assert ref['flink_version'] == '2.0.0' and len(ref['results']) == 2*len(cases)
    indexed = {(r['id'],r['mode']):r for r in ref['results']}
    checks, artifacts = [], {}
    for location,(d,key) in decisions.items():
        artifacts.update(states(d))
        actual = physical(b''.join(Path(f['path']).read_bytes() for f in output(d)['files']))
        for mode in ['streaming','batch']:
            r = indexed[unique[key],mode]
            assert r['accepted'],r
            assert [normalized_type(f['type']) for f in r['schema']] == ['BIGINT']*3
            schema = d['spec']['submission']['plan']['kernel']['output_schema']
            assert all(f['data_type']=='Int64' for f in schema)
            assert [(f['name'],f['nullable']) for f in schema] == [(f['name'],f['nullable']) for f in r['schema']]
            want = collections.Counter()
            for row in r['rows']:
                want[tuple(None if v is None else int(v) for v in row['values'])] += 1 if row['kind'].startswith('+') else -1
            assert actual == +want,(location,mode,actual,want)
            checks.append({'decision':location,'mode':mode,'prefix':unique[key],'matched':True})
    report = {'status':'passed','scope':'public Worker32 three-stage SQL, actual committed finite prefixes; not full SQL compatibility',
              'binary_sha256':accepted['binary_sha256'],'roots':list(map(str,[root,*extra_roots])),'checks':checks,'states_sha256':artifacts,
              'decisions_sha256':{p:sha(p) for p in decisions},'reference':str(reference),'reference_sha256':sha(reference),
              'cases_sha256':sha(casepath),'fixtures_sha256':fixtures,'reference_provenance':fixed,'script_sha256':sha(__file__)}
    (root/'flink-summary.json').write_text(json.dumps(report,indent=2))
    print('passed fixed Flink checks',len(checks),'states',len(artifacts),flush=True)

if __name__ == '__main__': run(sys.argv[1])
