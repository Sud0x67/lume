#!/usr/bin/env python3
"""Pinned Flink oracle for each actual partitioned SQL decision prefix."""
import collections
import json
from pathlib import Path
import subprocess
from keyed_sql_acceptance import ROOT, OUT, A, B, sha, read, decision, output, sources, physical
from flink_expression_acceptance import normalized_type


def main():
    path=OUT/'keyed-sql-acceptance.json';accepted=read(path);assert accepted['status']=='passed' and not accepted['public_parallel_sql_delivered'];assert sha(accepted['driver_path'])==accepted['driver_sha256']
    root=Path(accepted['evidence_root'])/'flink';root.mkdir()
    any_decision=decision(next(iter(accepted['decisions_sha256'])));query=any_decision['spec']['submission']['sql']
    cases=[];fixtures={}
    for name,na,nb in [('zero',0,0),('left',4,0),('all',4,3)]:
        setup=['DROP TABLE IF EXISTS a','DROP TABLE IF EXISTS b']
        for table,rows in [('a',A[:na]),('b',B[:nb])]:
            f=root/f'{name}-{table}.json';f.write_text(''.join(json.dumps({'k':k,'v':v})+'\n' for k,v in rows));fixtures[str(f)]=sha(f)
            setup.append(f"CREATE TABLE {table}(k BIGINT,v BIGINT) WITH('connector'='filesystem','path'='{f}','format'='json')")
        cases.append({'id':name,'setup':setup,'sql':query})
    casepath=root/'cases.json';casepath.write_text(json.dumps(cases,indent=2)+'\n')
    runner=ROOT/'compatibility/flink-2.0-runner';fixed=read(OUT/'change-stages-flink-acceptance.json')['reference_provenance']
    assert sha(runner/'src/main/java/dev/lume/Reference.java')==fixed['runner_source_sha256'] and sha(runner/'target/classes/dev/lume/Reference.class')==fixed['runner_class_sha256']
    jars=(runner/'target/classpath.txt').read_text().strip().split(':');assert all(sha(p)==fixed['jars_sha256'][p] for p in jars)
    referencepath=root/'reference.json';log=root/'runtime.log'
    java=['java','-Xmx768m',*[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ['java.lang','java.util','java.io','java.nio']],'-Dorg.slf4j.simpleLogger.defaultLogLevel=error','-cp',str(runner/'target/classes')+':'+':'.join(jars),'dev.lume.Reference',str(casepath),str(referencepath)]
    with log.open('w') as f:subprocess.run(java,cwd=ROOT,stdout=f,stderr=f,check=True)
    reference=read(referencepath);assert reference['flink_version']=='2.0.0' and len(reference['results'])==6;indexed={(r['mode'],r['id']):r for r in reference['results']}
    checks=[]
    for p,h in accepted['decisions_sha256'].items():
        assert sha(p)==h;d=decision(p);progress=tuple(s['delivered'] for s in sources(d));name={(0,0):'zero',(4,0):'left',(4,3):'all'}[progress]
        for mode in ['streaming','batch']:
            r=indexed[mode,name];assert r['accepted'],r;types=[normalized_type(f['type']) for f in r['schema']];assert types==['BIGINT']*3
            view=collections.Counter()
            for rec in r['rows']:view[tuple(None if v is None else int(v) for v in rec['values'])]+=1 if rec['kind'].startswith('+') else -1
            actual=physical(b''.join(Path(f['path']).read_bytes() for f in output(d)['files']));assert actual==+view,(p,r,actual)
            schema=d['spec']['submission']['plan']['kernel']['output_schema'];assert all(f['data_type']=='Int64' for f in schema);assert [(f['name'],f['nullable']) for f in schema]==[(f['name'],f['nullable']) for f in r['schema']]
            checks.append({'decision':p,'epoch':d['round']['epoch'],'mode':mode,'prefix':name,'matched':True})
    report={'status':'passed','scope':'finite raw Source prefixes for one three-stage partitioned SQL query; not full SQL compatibility','checks':checks,'driver_sha256':accepted['driver_sha256'],'acceptance_sha256':sha(path),'reference':str(referencepath),'reference_sha256':sha(referencepath),'cases':str(casepath),'cases_sha256':sha(casepath),'log':str(log),'log_sha256':sha(log),'fixtures_sha256':fixtures,'reference_provenance':fixed,'script_sha256':sha(__file__)}
    (OUT/'keyed-sql-flink-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print('keyed SQL fixed Flink cut checks passed:',len(checks),flush=True)

if __name__=='__main__':main()
