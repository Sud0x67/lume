#!/usr/bin/env python3
"""Fixed Flink 2.0 CTE/time-attribute/window comparison in real Lume layouts."""
import collections
import hashlib
import json
import os
import pathlib
import subprocess
import tempfile

from concurrent_relational_acceptance import ROOT, fixture, wait
from explain_acceptance import start, call
from flink_expression_acceptance import normalized_type, normalized_row

OUT=ROOT/'test-results'
RUNNER=ROOT/'compatibility/flink-2.0-runner'


def sha(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def main():
    source=ROOT/'compatibility/relational-time-cases.json'
    cases=json.loads(source.read_text())
    folder=OUT/'relational-time-oracle'
    folder.mkdir(exist_ok=True)
    events=folder/'events.json'
    events.write_text(''.join(json.dumps({'n':n,'raw_ts':f'2025-01-01 00:00:{sec:02}.000'})+'\n' for n,sec in [(1,1),(2,5),(3,11)]))
    for c in cases:
        c['setup']=[s.replace('__EVENTS__',str(events)) for s in c['setup']]
    resolved=folder/'cases.json'
    resolved.write_text(json.dumps(cases,ensure_ascii=False,indent=2)+'\n')
    cp=str(RUNNER/'target/classes')+':'+(RUNNER/'target/classpath.txt').read_text().strip()
    reference=folder/'reference.json'
    provenance=folder/'provenance.json'
    inputs={'cases_sha256':sha(source),'resolved_sha256':sha(resolved),'events_sha256':sha(events),
            'runner_source_sha256':sha(RUNNER/'src/main/java/dev/lume/Reference.java'),
            'runner_class_sha256':sha(RUNNER/'target/classes/dev/lume/Reference.class'),
            'jars_sha256':{str(p):sha(p) for p in cp.split(':') if pathlib.Path(p).is_file()}}
    if os.environ.get('LUME_REL_TIME_REUSE_REFERENCE')=='1':
        assert json.loads(provenance.read_text())=={**inputs,'reference_sha256':sha(reference)}
    else:
        with (OUT/'rel-time-flink-reference.log').open('w') as log:
            subprocess.run(['java','-Xmx768m',*[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ['java.lang','java.util','java.io','java.nio']],'-Dorg.slf4j.simpleLogger.defaultLogLevel=error','-cp',cp,'dev.lume.Reference',str(resolved),str(reference)],stdout=log,stderr=log,check=True,timeout=600)
        provenance.write_text(json.dumps({**inputs,'reference_sha256':sha(reference)},indent=2)+'\n')
    ref=json.loads(reference.read_text())
    assert ref['flink_version']=='2.0.0'
    indexed={(r['id'],r['mode']):r for r in ref['results']}
    assert len(indexed)==len(cases)*2
    binary=sha(ROOT/'target/debug/lume')
    for layout in os.environ.get('LUME_REL_TIME_LAYOUTS','local,whole,pipeline,durable,durable-pipeline').split(','):
        checks=[]
        with tempfile.TemporaryDirectory(prefix='lume-time-oracle-') as temp, fixture(pathlib.Path(temp),layout,workers=3,slots=4,rpc_version=22) as f:
            start(f,layout)
            for c in cases:
                for mode in c['modes']:
                    if mode=='batch' and layout not in ['local','whole']:
                        continue
                    expected=indexed[(c['id'],mode)]
                    assert expected['accepted']==(mode in c['accepted_modes']),(c['id'],mode,expected)
                    sid=f.api('/sql/sessions',{})['id']
                    text=f"SET 'execution.runtime-mode'='{mode}';"+';'.join(c['setup'])+';'+c['sql']
                    if not expected['accepted']:
                        result=call(f.endpoint,'/sql/sessions/'+sid+'/statements',{'sql':text},400)
                        assert not result.get('job_ids'),result
                        checks.append({'id':c['id'],'mode':mode,'result':'both rejected','flink_error':expected['error'],'lume_error':result})
                        continue
                    result=f.api('/sql/sessions/'+sid+'/statements',{'sql':text},202)
                    assert not result.get('error') and len(result['job_ids'])==1,(c['id'],mode,result)
                    done=wait(lambda:f.job(result['job_ids'][0]),35)
                    actual_types=[normalized_type(v['type']) for v in done['schema']]
                    expected_types=[normalized_type(v['type']) for v in expected['schema']]
                    assert actual_types==expected_types,(c['id'],mode,actual_types,expected_types)
                    assert [v['nullable'] for v in done['schema']]==[v['nullable'] for v in expected['schema']],(c['id'],mode,done['schema'],expected['schema'])
                    assert [v['name'] for v in done['schema']]==[v['name'] for v in expected['schema']],(c['id'],mode,done['schema'],expected['schema'])
                    want=collections.Counter()
                    for row in expected['rows']:
                        want[normalized_row(row['values'],expected_types)]+=1 if row['kind'].startswith('+') else -1
                    actual=collections.Counter(normalized_row(row,actual_types) for row in done['rows'])
                    assert actual==+want,(c['id'],mode,actual,want)
                    checks.append({'id':c['id'],'mode':mode,'result':'schema and materialized multiset match','schema':done['schema'],'rows':done['rows']})
            evidence=f.record()
        assert sha(ROOT/'target/debug/lume')==binary
        report={'status':'passed','binary_sha256':binary,'layout':layout,'reference_provenance':json.loads(provenance.read_text()),'checks':checks,'worker_evidence':evidence}
        (OUT/f'rel-time-flink-{layout}.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
        print(layout,len(checks),'fixed Flink relational event-time checks passed',flush=True)


if __name__=='__main__':
    main()
