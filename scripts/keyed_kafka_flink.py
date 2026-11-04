#!/usr/bin/env python3
"""Pinned Flink oracle for the visible Kafka records inside each released cut."""
import collections
import json
from pathlib import Path
import subprocess
import sys
from keyed_worker_acceptance import ROOT, OUT, QUERY, decision, sha
from keyed_sql_acceptance import output, states, physical
from keyed_kafka_acceptance import selected_ids
from flink_expression_acceptance import normalized_type


def run(root, extra_roots=()):
    root = Path(root).resolve()
    roots = [root,*[Path(p).resolve() for p in extra_roots]]
    accepted = json.loads((root/'summary.json').read_text())
    assert accepted['status']=='passed' and accepted['global_cut_version']==2
    for source in roots:
        report=json.loads((source/'summary.json').read_text())
        assert report['status']=='passed' and report['binary_sha256']==accepted['binary_sha256']
        assert sha(source/'lume')==accepted['binary_sha256']
    folder=root/'flink'
    folder.mkdir()
    decisions,unique,cases,fixtures={},{},[],{}
    for source in roots:
        ledger=json.loads((source/'producer-ledger.json').read_text())
        for path in sorted((source/'data/checkpoints').glob('**/keyed-sql-[0-9]*.json')):
            d=decision(path)
            d['location']=str(path)
            if not path.with_name(f"keyed-sql-release-{d['round']['epoch']:020}.json").is_file():continue
            assert d['version']==2
            ids=selected_ids(d,ledger)
            key=tuple(tuple(sorted(values)) for values in ids)
            decisions[str(path)]=(d,key)
            if key in unique:continue
            case_id=f'kafka-cut-{len(unique)}'
            unique[key]=case_id
            setup=['DROP TABLE IF EXISTS a','DROP TABLE IF EXISTS b']
            for table,values in zip(['a','b'],ids):
                fixture=folder/f'{case_id}-{table}.json'
                fixture.write_text(''.join(json.dumps({'k':v%4,'v':1})+'\n' for v in values))
                fixtures[str(fixture)]=sha(fixture)
                setup.append(f"CREATE TABLE {table}(k BIGINT,v BIGINT) WITH('connector'='filesystem','path'='{fixture}','format'='json')")
            cases.append({'id':case_id,'setup':setup,'sql':QUERY})
    casepath=folder/'cases.json'
    casepath.write_text(json.dumps(cases,indent=2))
    runner=ROOT/'compatibility/flink-2.0-runner'
    fixed=json.loads((OUT/'change-stages-flink-acceptance.json').read_text())['reference_provenance']
    assert sha(runner/'src/main/java/dev/lume/Reference.java')==fixed['runner_source_sha256']
    assert sha(runner/'target/classes/dev/lume/Reference.class')==fixed['runner_class_sha256']
    jars=(runner/'target/classpath.txt').read_text().strip().split(':')
    assert all(sha(p)==fixed['jars_sha256'][p] for p in jars)
    reference=folder/'reference.json'
    java=['java','-Xmx768m',*[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ['java.lang','java.util','java.io','java.nio']],
          '-Dorg.slf4j.simpleLogger.defaultLogLevel=error','-cp',str(runner/'target/classes')+':'+':'.join(jars),
          'dev.lume.Reference',str(casepath),str(reference)]
    print('fixed Flink cases',len(cases),'released Kafka cuts',len(decisions),flush=True)
    with (folder/'runtime.log').open('w') as log:subprocess.run(java,cwd=ROOT,stdout=log,stderr=log,check=True)
    ref=json.loads(reference.read_text())
    assert ref['flink_version']=='2.0.0' and len(ref['results'])==2*len(cases)
    indexed={(r['id'],r['mode']):r for r in ref['results']}
    checks,artifacts=[],{}
    for location,(d,key) in decisions.items():
        artifacts.update(states(d))
        actual=physical(b''.join(Path(f['path']).read_bytes() for f in output(d)['files']))
        for mode in ['streaming','batch']:
            r=indexed[unique[key],mode]
            assert r['accepted'],r
            assert [normalized_type(f['type']) for f in r['schema']]==['BIGINT']*3
            schema=d['spec']['submission']['plan']['kernel']['output_schema']
            assert all(f['data_type']=='Int64' for f in schema)
            assert [(f['name'],f['nullable']) for f in schema]==[(f['name'],f['nullable']) for f in r['schema']]
            want=collections.Counter()
            for row in r['rows']:want[tuple(None if v is None else int(v) for v in row['values'])]+=1 if row['kind'].startswith('+') else -1
            assert actual==+want,(location,mode,actual,want)
            checks.append({'decision':location,'mode':mode,'case':unique[key],'matched':True})
    assert all(sha(p)==h for p,h in artifacts.items())
    report={'status':'passed','scope':'Kafka Plan9 three-stage SQL; actual visible Broker records at released global cuts; not full SQL equivalence',
            'binary_sha256':accepted['binary_sha256'],'roots':list(map(str,roots)),'checks':checks,'states_sha256':artifacts,
            'decisions_sha256':{p:sha(p) for p in decisions},'reference':str(reference),'reference_sha256':sha(reference),
            'cases_sha256':sha(casepath),'fixtures_sha256':fixtures,'reference_provenance':fixed,'script_sha256':sha(__file__)}
    (root/'flink-summary.json').write_text(json.dumps(report,indent=2))
    print('passed fixed Flink checks',len(checks),'state artifacts',len(artifacts),flush=True)

if __name__=='__main__':run(sys.argv[1],sys.argv[2:])
