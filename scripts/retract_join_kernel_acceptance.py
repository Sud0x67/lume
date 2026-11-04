#!/usr/bin/env python3
"""Compare every retractable Join prefix to actual fixed Flink batch relations.

This is component evidence, not SQL submission/Worker/Checkpoint acceptance.
"""
import collections
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

ROOT=Path(__file__).resolve().parents[1]
OUT=ROOT/'test-results'
RUNNER=ROOT/'compatibility/flink-2.0-runner'

def sha(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def main():
    source=ROOT/'compatibility/retract-join-kernel-cases.json'
    cases=json.loads(source.read_text())
    folder=OUT/'retract-join-kernel-oracle';folder.mkdir(exist_ok=True)
    resolved=[]
    fixture_hashes={}
    fixtures=folder/'fixtures';fixtures.mkdir(exist_ok=True)
    for case in cases:
        inputs=[[],[]]
        for i,event in enumerate(case['events']):
            rows=inputs[event['side']]
            if event['op'] in ['insert','after']:rows.append(event['row'])
            else:rows.remove(event['row'])
            kind=case['kind'].upper()
            predicate='' if kind=='CROSS' else ' ON a.k=b.k'+(' AND a.n<b.n' if case['residual'] else '')
            names=[];setup=[]
            for side in range(2):
                name='rk_'+case['id'].replace('-','_')+'_'+str(i+1)+'_'+str(side)
                path=fixtures/(name+'.jsonl')
                path.write_text(''.join(json.dumps({'k':r[0],'n':r[1]})+'\n' for r in inputs[side]))
                fixture_hashes[str(path)]=sha(path);names.append(name)
                setup.append(f"CREATE TABLE {name}(k BIGINT,n BIGINT) WITH ('connector'='filesystem','path'='{path}','format'='json')")
            sql='SELECT a.k AS ak,a.n AS an,b.k AS bk,b.n AS bn FROM '+names[0]+f' a {kind} JOIN '+names[1]+' b'+predicate
            resolved.append({'id':case['id']+'-'+str(i+1),'modes':['batch'],'setup':setup,'sql':sql})
    resolved_path=folder/'cases.json';resolved_path.write_text(json.dumps(resolved,indent=2)+'\n')
    cp=str(RUNNER/'target/classes')+':'+(RUNNER/'target/classpath.txt').read_text().strip()
    proof={'source_cases_sha256':sha(source),'resolved_sha256':sha(resolved_path),'fixtures_sha256':fixture_hashes,
           'runner_source_sha256':sha(RUNNER/'src/main/java/dev/lume/Reference.java'),
           'runner_class_sha256':sha(RUNNER/'target/classes/dev/lume/Reference.class'),
           'jars_sha256':{str(p):sha(p) for p in cp.split(':') if Path(p).is_file()}}
    reference=folder/'reference.json';manifest=folder/'provenance.json'
    if os.environ.get('LUME_RETRACT_JOIN_REUSE_REFERENCE')=='1':assert json.loads(manifest.read_text())=={**proof,'reference_sha256':sha(reference)}
    else:
        with (OUT/'retract-join-kernel-flink.log').open('w') as log:
            subprocess.run(['java','-Xmx768m',*[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ['java.lang','java.util','java.io','java.nio']],'-Dorg.slf4j.simpleLogger.defaultLogLevel=error','-cp',cp,'dev.lume.Reference',str(resolved_path),str(reference)],cwd=ROOT,stdout=log,stderr=log,check=True,timeout=600)
        manifest.write_text(json.dumps({**proof,'reference_sha256':sha(reference)},indent=2)+'\n')
    ref=json.loads(reference.read_text());assert ref['flink_version']=='2.0.0'
    assert len(ref['results'])==180 and all(c['accepted'] for c in ref['results'])
    expected={r['id']:r for r in ref['results']}
    driver=ROOT/'target/debug/examples/retract_join_oracle';binary=sha(driver)
    checks=[]
    with tempfile.TemporaryDirectory(prefix='lume-retract-kernel-') as tmp:
        report=Path(tmp)/'native.json'
        subprocess.run([str(driver),str(source),str(Path(tmp)/'state'),str(report)],cwd=ROOT,check=True,timeout=120)
        native=json.loads(report.read_text());assert len(native['checks'])==360
        for c in native['checks']:
            want=expected[c['id']+'-'+str(c['prefix'])]
            assert [field['type'] for field in want['schema']]==['BIGINT']*4
            actual=collections.Counter(tuple(None if v is None else str(v) for v in row) for row in c['rows'])
            rows=collections.Counter()
            for row in want['rows']:rows[tuple(row['values'])]+=1 if row['kind'].startswith('+') else -1
            assert actual==+rows,(c,rows)
            snapshot=c['snapshot'];assert snapshot['version']==1 and snapshot['live_output']==len(c['rows'])
            assert snapshot['counts']==c['counts'] and snapshot['state']['entries']==sum(c['counts'])
            assert sha(snapshot['state']['path'])==snapshot['state']['sha256']
            checks.append(c)
    assert sha(driver)==binary
    result={'status':'passed','scope':'binary retractable Join kernel only; SQL/Plan/Worker/CPF integration remains pending',
            'driver_sha256':binary,'main_binary_sha256':sha(ROOT/'target/debug/lume'),
            'reference_provenance':json.loads(manifest.read_text()),'flink_prefixes':180,'cross_backend_restored_prefixes':360,'checks':checks}
    (OUT/'retract-join-kernel-acceptance.json').write_text(json.dumps(result,indent=2)+'\n')
    print('180 fixed Flink 2.0.0 prefix relations match 360 memory/disk-restored Join transitions; SQL integration pending')

if __name__=='__main__':main()
