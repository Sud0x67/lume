#!/usr/bin/env python3
"""Audit real native30 cuts and compare selected actual cuts to pinned Flink2."""
import collections
import json
from pathlib import Path
import subprocess
from worker_stages_acceptance import payload,expected,ROOT,OUT
from change_task_acceptance import sha,physical
from flink_expression_acceptance import normalized_type,normalized_row


def main():
    reports=[OUT/f'admission-fencing-{name}.json' for name in ['acceptance','browser-acceptance','interop','workers']]
    accepted=[json.loads(p.read_text()) for p in reports]
    binary=sha(ROOT/'target/debug/lume')
    assert all(r['status']=='passed' and r['binary_sha256']==binary for r in accepted)
    roots=[Path(r['evidence_root']) for r in accepted]
    decisions={};states={};checks=[];selected={}
    for root in roots:
        for path in sorted(root.rglob('change-stages-[0-9]*.json')):
            d=payload(path);decisions[str(path)]=sha(path)
            a,b=[s['cut']['state']['offset'] for s in d['sources']]
            assert len(d['round']['participants'])==5 and len(d['stages'])==3
            assert len({p['attempt_id'] for p in d['round']['participants']})==5
            assert len({p['worker_instance'] for p in d['round']['participants']})==5
            assert d['stages'][0]['state']['flows']['output']==d['stages'][1]['state']['flows']['inputs'][0]
            assert d['stages'][1]['state']['flows']['output']==d['stages'][2]['state']['flows']['inputs'][0]
            for i,s in enumerate(d['stages']):
                assert s['participant']==d['round']['participants'][i+2]
                assert s['state']['flows']['output']['count']==s['state']['emitted']
                refs=[s['state']['ledger']]+[next(iter(v.values()))['state'] for v in s['state']['operators'].values()]
                for ref in refs:
                    p=Path(ref['path']);assert p.stat().st_size==ref['bytes'] and sha(p)==ref['sha256'];states[str(p)]=ref['sha256']
            output=d['stages'][-1]['output'];files=output['files']
            for f in files:assert sha(f['path'])==f['sha256']
            rows,count=physical([f['path'] for f in files]);assert rows==expected(a,b),(path,a,b,rows)
            assert count==d['stages'][-1]['state']['emitted']
            checks.append({'decision':str(path),'offsets':[a,b],'physical_changes':count,'matched':True})
            # Each observed offset pair is independently checked in streaming
            # and batch. Names are included because Browser query uses bucket.
            schema=d['spec']['submission']['plan']['kernel']['output_schema']
            selected.setdefault((a,b,schema[0]['name']),{'decision':str(path),'schema':schema})
    root=OUT/'admission-fencing-flink';root.mkdir(exist_ok=True)
    fixtures=root/'inputs';fixtures.mkdir(exist_ok=True)
    query='WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) SELECT COALESCE(q.k,b.k) AS NAME,COUNT(*) AS n,SUM(q.n) AS total FROM q FULL JOIN b ON q.k=b.k GROUP BY COALESCE(q.k,b.k)'
    cases=[];case_map={}
    for index,((a,b,name),value) in enumerate(sorted(selected.items())):
        setup=[]
        for table,n in [('a',a),('b',b)]:
            p=(fixtures/f'{table}-{n}.json').resolve()
            p.write_text(''.join(json.dumps({'k':i%4,'v':1})+'\n' for i in range(1,n+1)))
            setup.append(f"CREATE TABLE {table}{index}(k BIGINT,v BIGINT) WITH('connector'='filesystem','path'='{p}','format'='json')")
        id=f'durable-cut-{index}';cases.append({'id':id,'setup':setup,'sql':query.replace('NAME',name).replace('FROM a ',f'FROM a{index} ').replace('FULL JOIN b ',f'FULL JOIN b{index} b ')})
        case_map[id]=(a,b,value)
    cases_path=root/'cases.json';cases_path.write_text(json.dumps(cases,indent=2)+'\n')
    runner=ROOT/'compatibility/flink-2.0-runner'
    fixed=json.loads((OUT/'change-stages-flink-acceptance.json').read_text())['reference_provenance']
    assert sha(runner/'src/main/java/dev/lume/Reference.java')==fixed['runner_source_sha256']
    assert sha(runner/'target/classes/dev/lume/Reference.class')==fixed['runner_class_sha256']
    jars=(runner/'target/classpath.txt').read_text().strip().split(':')
    for p in jars:assert sha(p)==fixed['jars_sha256'][p]
    reference_path=root/'reference.json';log=OUT/'admission-fencing-flink.log'
    java=['java','-Xmx768m',*[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ['java.lang','java.util','java.io','java.nio']],'-Dorg.slf4j.simpleLogger.defaultLogLevel=error','-cp',str(runner/'target/classes')+':'+':'.join(jars),'dev.lume.Reference',str(cases_path),str(reference_path)]
    with log.open('w') as output:subprocess.run(java,stdout=output,stderr=output,cwd=ROOT,check=True)
    reference=json.loads(reference_path.read_text());assert reference['flink_version']=='2.0.0'
    assert len(reference['results'])==len(cases)*2
    comparisons=[]
    for r in reference['results']:
        assert r['accepted'],r
        a,b,value=case_map[r['id']];types=[normalized_type(f['type']) for f in r['schema']]
        assert types==['BIGINT']*3
        assert [(f['name'],f['nullable']) for f in r['schema']]==[(f['name'],f['nullable']) for f in value['schema']]
        rows=collections.Counter()
        for row in r['rows']:rows[normalized_row(row['values'],types)]+=1 if row['kind'].startswith('+') else -1
        want=collections.Counter({normalized_row([None if v is None else str(v) for v in row],types):count for row,count in expected(a,b).items()})
        assert +rows==want,(r,want)
        comparisons.append({'id':r['id'],'mode':r['mode'],'decision':value['decision'],'offsets':[a,b],'matched':True})
    report={'status':'passed','binary_sha256':binary,'flink_version':'2.0.0','full_sql_compatibility':False,'decisions_sha256':decisions,'states_sha256':states,'decision_checks':checks,'reference_checks':comparisons,'reference':str(reference_path),'reference_sha256':sha(reference_path),'cases':str(cases_path),'cases_sha256':sha(cases_path),'fixtures_sha256':{str(p):sha(p) for p in fixtures.iterdir()},'runner_source_sha256':fixed['runner_source_sha256'],'runner_class_sha256':fixed['runner_class_sha256'],'jars_sha256':{p:sha(p) for p in jars},'log':str(log),'log_sha256':sha(log),'reports_sha256':{str(p):sha(p) for p in reports},'script_sha256':sha(Path(__file__))}
    (OUT/'admission-fencing-flink-acceptance.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({'status':'passed','decisions':len(checks),'Flink_checks':len(comparisons)}),flush=True)


if __name__=='__main__':main()
