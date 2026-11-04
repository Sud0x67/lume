#!/usr/bin/env python3
"""Pinned Flink 2.0 results for actual data31 Owner process cuts."""
import collections
import json
from pathlib import Path
import subprocess
from owner_exchange_acceptance import ROOT, OUT, QUERIES, sha, read, cut, row, physical, live_input
from flink_expression_acceptance import normalized_type


def main():
    path = OUT/'owner-exchange-acceptance.json'; accepted=read(path)
    assert accepted['status']=='passed' and not accepted['public_parallel_sql_delivered']
    assert sha(accepted['driver_path'])==accepted['driver_sha256']
    root=Path(accepted['evidence_root'])/'flink'; root.mkdir()
    cases=[]; mapping={}; fixtures={}
    for check in accepted['checks']:
        case=Path(accepted['evidence_root'])/check['case']; es=read(case/'events.json')
        for point in [cut(p) for p in case.glob('cut-*.json')]:
            q=QUERIES.index(check['query']); processed=point['processed']; key=f'q{q}-n{processed}'
            mapping.setdefault(key,[]).append((check,point))
            if any(c['id']==key for c in cases): continue
            setup=['DROP TABLE IF EXISTS a','DROP TABLE IF EXISTS b']
            for name,values in zip(['a','b'],live_input(es[:processed]),strict=True):
                file=root/f'{key}-{name}.json'
                file.write_text(''.join(json.dumps({'k':k,'v':v})+'\n' for (k,v),n in values.items() for _ in range(n)))
                fixtures[str(file)]=sha(file)
                setup.append(f"CREATE TABLE {name}(k BIGINT,v BIGINT) WITH('connector'='filesystem','path'='{file}','format'='json')")
            cases.append({'id':key,'setup':setup,'sql':check['query']})
    case_path=root/'cases.json'; case_path.write_text(json.dumps(cases,indent=2)+'\n')
    runner=ROOT/'compatibility/flink-2.0-runner'
    fixed=read(OUT/'change-stages-flink-acceptance.json')['reference_provenance']
    assert sha(runner/'src/main/java/dev/lume/Reference.java')==fixed['runner_source_sha256']
    assert sha(runner/'target/classes/dev/lume/Reference.class')==fixed['runner_class_sha256']
    jars=(runner/'target/classpath.txt').read_text().strip().split(':');assert all(sha(p)==fixed['jars_sha256'][p] for p in jars)
    reference_path=root/'reference.json'
    java=['java','-Xmx768m',*[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ['java.lang','java.util','java.io','java.nio']],'-Dorg.slf4j.simpleLogger.defaultLogLevel=error','-cp',str(runner/'target/classes')+':'+':'.join(jars),'dev.lume.Reference',str(case_path),str(reference_path)]
    log=root/'runtime.log'
    with log.open('w') as f: subprocess.run(java,cwd=ROOT,stdout=f,stderr=f,check=True)
    reference=read(reference_path);assert reference['flink_version']=='2.0.0' and len(reference['results'])==2*len(cases)
    checks=[]
    for result in reference['results']:
        assert result['accepted'],result
        types=[normalized_type(f['type']) for f in result['schema']];assert set(types)=={'BIGINT'}
        view=collections.Counter()
        for record in result['rows']:
            values=tuple(None if v is None else int(v) for v in record['values']);view[values]+=1 if record['kind'].startswith('+') else -1
        for check,point in mapping[result['id']]:
            case=Path(accepted['evidence_root'])/check['case'];data=(case/'output.jsonl').read_bytes()[:point['output_bytes']]
            assert physical(data)==+view,(check['case'],point['processed'],result)
            schema=check['result']['schema'];assert [f['data_type'] for f in schema]==['Int64']*len(types)
            assert [(f['name'],f['nullable']) for f in schema]==[(f['name'],f['nullable']) for f in result['schema']],(schema,result['schema'])
            checks.append({'case':check['case'],'cut':point['id'],'processed':point['processed'],'mode':result['mode'],'reference_id':result['id'],'matched':True})
    report={'status':'passed','scope':'three data31 Owner fixture queries at durable prefixes; not full SQL compatibility','checks':checks,'driver_sha256':accepted['driver_sha256'],'acceptance_sha256':sha(path),'reference':str(reference_path),'reference_sha256':sha(reference_path),'cases':str(case_path),'cases_sha256':sha(case_path),'log':str(log),'log_sha256':sha(log),'fixtures_sha256':fixtures,'reference_provenance':fixed,'script_sha256':sha(__file__)}
    (OUT/'owner-exchange-flink-acceptance.json').write_text(json.dumps(report,indent=2)+'\n')
    print('data31 owner fixed Flink checks passed:',len(checks),flush=True)

if __name__=='__main__': main()
