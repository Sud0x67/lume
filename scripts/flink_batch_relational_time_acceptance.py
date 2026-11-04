#!/usr/bin/env python3
"""Plan7 batch stages against provenance-bound actual Flink 2.0.0 results."""
import collections
import json
import os
import pathlib
import subprocess
import tempfile
from concurrent_relational_acceptance import ROOT, fixture, wait
from flink_expression_acceptance import normalized_type, normalized_row
from flink_relational_time_acceptance import sha

OUT=ROOT/'test-results'
RUNNER=ROOT/'compatibility/flink-2.0-runner'


def reference():
    old=OUT/'relational-time-oracle'
    proof=json.loads((old/'provenance.json').read_text())
    assert proof['cases_sha256']==sha(ROOT/'compatibility/relational-time-cases.json')
    assert proof['reference_sha256']==sha(old/'reference.json')
    assert proof['resolved_sha256']==sha(old/'cases.json') and proof['events_sha256']==sha(old/'events.json')
    assert proof['runner_source_sha256']==sha(RUNNER/'src/main/java/dev/lume/Reference.java')
    assert proof['runner_class_sha256']==sha(RUNNER/'target/classes/dev/lume/Reference.class')
    for p,digest in proof['jars_sha256'].items():assert sha(p)==digest
    old_ref=json.loads((old/'reference.json').read_text());assert old_ref['flink_version']=='2.0.0'
    old_cases=json.loads((old/'cases.json').read_text())
    folder=OUT/'batch-relational-time-oracle';folder.mkdir(exist_ok=True)
    cases_path=ROOT/'compatibility/batch-relational-time-cases.json'
    cases=json.loads(cases_path.read_text())
    for c in cases:c['setup']=[s.replace('__EVENTS__',str(old/'events.json')) for s in c['setup']]
    resolved=folder/'cases.json';resolved.write_text(json.dumps(cases,indent=2)+'\n')
    cp=str(RUNNER/'target/classes')+':'+(RUNNER/'target/classpath.txt').read_text().strip()
    ref=folder/'reference.json';manifest=folder/'provenance.json'
    provenance={'cases_sha256':sha(cases_path),'resolved_sha256':sha(resolved),'events_sha256':sha(old/'events.json'),
        'runner_source_sha256':proof['runner_source_sha256'],'runner_class_sha256':proof['runner_class_sha256'],
        'jars_sha256':proof['jars_sha256']}
    if os.environ.get('LUME_BATCH_REL_TIME_REUSE_REFERENCE')=='1':assert json.loads(manifest.read_text())=={**provenance,'reference_sha256':sha(ref)}
    else:
        with (OUT/'batch-rel-time-flink-reference.log').open('w') as log:
            subprocess.run(['java','-Xmx768m',*[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ['java.lang','java.util','java.io','java.nio']],'-Dorg.slf4j.simpleLogger.defaultLogLevel=error','-cp',cp,'dev.lume.Reference',str(resolved),str(ref)],stdout=log,stderr=log,check=True,timeout=600)
        manifest.write_text(json.dumps({**provenance,'reference_sha256':sha(ref)},indent=2)+'\n')
    new_ref=json.loads(ref.read_text());assert new_ref['flink_version']=='2.0.0'
    indexed={r['id']:r for r in old_ref['results']+new_ref['results'] if r['mode']=='batch'}
    return old_cases+cases,indexed,{'existing':proof,'new':json.loads(manifest.read_text())}


def main():
    cases,refs,provenance=reference();binary=sha(ROOT/'target/debug/lume')
    for mode,p,broadcast in [('single-slot',1,False),('hash',4,False),('broadcast',4,True)]:
        checks=[]
        with tempfile.TemporaryDirectory(prefix='lume-batch-time-oracle-') as tmp,fixture(pathlib.Path(tmp),mode,workers=1 if p==1 else 2,slots=1,rpc_version=23,broadcast=broadcast) as f:
            for c in cases:
                want=refs[c['id']];assert want['accepted'],(c['id'],want)
                text=f"SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='{p}';SET 'lume.memory.limit'='4194304';"+';'.join(c['setup'])+';'+c['sql']
                job=f.submit(text);done=wait(lambda:f.job(job),50)
                types=[normalized_type(v['type']) for v in done['schema']]
                want_types=[normalized_type(v['type']) for v in want['schema']]
                assert types==want_types,(c['id'],types,want_types)
                assert [v['nullable'] for v in done['schema']]==[v['nullable'] for v in want['schema']],(c['id'],done['schema'],want['schema'])
                assert [v['name'] for v in done['schema']]==[v['name'] for v in want['schema']],(c['id'],done['schema'],want['schema'])
                expected=collections.Counter()
                for row in want['rows']:expected[normalized_row(row['values'],types)]+=1 if row['kind'].startswith('+') else -1
                actual=collections.Counter(normalized_row(row,types) for row in done['rows'])
                assert actual==+expected,(c['id'],actual,expected)
                point=done['checkpoints'][-1]
                payload=json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload'])
                assert payload['version']==11 and payload['plan']['wire_version']==7
                assert done['relational_stages'] and all(s['phase']=='completed' for s in done['relational_stages'])
                checks.append({'id':c['id'],'mode':'batch','schema':done['schema'],'rows':done['rows'],'payload_version':11,'stages':done['relational_stages']})
            evidence=f.record()
            assert all(r['deployment']['version']==23 and r['deployment']['profile']==7 for r in evidence['requests'])
        assert sha(ROOT/'target/debug/lume')==binary
        (OUT/f'batch-rel-time-flink-{mode}.json').write_text(json.dumps({'status':'passed','binary_sha256':binary,'reference_provenance':provenance,'checks':checks,'worker_evidence':evidence},ensure_ascii=False,indent=2)+'\n')
        print(mode,len(checks),'fixed Flink batch window checks passed',flush=True)


if __name__=='__main__':main()
