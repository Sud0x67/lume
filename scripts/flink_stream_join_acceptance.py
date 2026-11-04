#!/usr/bin/env python3
"""Actual fixed Flink reference for incremental Join SQL and all stream layouts."""
import collections,json,os,pathlib,subprocess,tempfile
from concurrent_relational_acceptance import ROOT,fixture,wait
from explain_acceptance import start
from flink_expression_acceptance import normalized_type,normalized_row
from flink_relational_time_acceptance import sha
OUT=ROOT/'test-results';RUNNER=ROOT/'compatibility/flink-2.0-runner'


def reference():
    source=ROOT/'compatibility/stream-join-cases.json';cases=json.loads(source.read_text())
    folder=OUT/'stream-join-oracle';folder.mkdir(exist_ok=True)
    cp=str(RUNNER/'target/classes')+':'+(RUNNER/'target/classpath.txt').read_text().strip()
    proof={'cases_sha256':sha(source),'runner_source_sha256':sha(RUNNER/'src/main/java/dev/lume/Reference.java'),'runner_class_sha256':sha(RUNNER/'target/classes/dev/lume/Reference.class'),'jars_sha256':{str(p):sha(p) for p in cp.split(':') if pathlib.Path(p).is_file()}}
    ref=folder/'reference.json';manifest=folder/'provenance.json'
    if os.environ.get('LUME_STREAM_JOIN_REUSE_REFERENCE')=='1':assert json.loads(manifest.read_text())=={**proof,'reference_sha256':sha(ref)}
    else:
        with (OUT/'stream-join-flink-reference.log').open('w') as log:
            subprocess.run(['java','-Xmx768m',*[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ['java.lang','java.util','java.io','java.nio']],'-Dorg.slf4j.simpleLogger.defaultLogLevel=error','-cp',cp,'dev.lume.Reference',str(source),str(ref)],stdout=log,stderr=log,check=True,timeout=600)
        manifest.write_text(json.dumps({**proof,'reference_sha256':sha(ref)},indent=2)+'\n')
    results=json.loads(ref.read_text());assert results['flink_version']=='2.0.0'
    return cases,{(r['id'],r['mode']):r for r in results['results']},json.loads(manifest.read_text())


def main():
    cases,indexed,proof=reference();binary=sha(ROOT/'target/debug/lume')
    for layout in os.environ.get('LUME_STREAM_JOIN_LAYOUTS','local,whole,pipeline,durable,durable-pipeline').split(','):
        checks=[]
        with tempfile.TemporaryDirectory(prefix='lume-join-oracle-') as tmp,fixture(pathlib.Path(tmp),layout,workers=3,slots=4,rpc_version=24) as f:
            start(f,layout)
            for case in cases:
                for mode in (['streaming','batch'] if layout in ['local','whole'] else ['streaming']):
                    expected=indexed[(case['id'],mode)];assert expected['accepted'],(case['id'],mode,expected)
                    sql=f"SET 'execution.runtime-mode'='{mode}';SET 'lume.memory.limit'='8388608';"+("SET 'lume.state.backend'='disk';" if mode=='streaming' and 'pipeline' in layout else '')+case['sql']
                    job=f.submit(sql);done=wait(lambda:f.job(job),40)
                    types=[normalized_type(v['type']) for v in done['schema']];want_types=[normalized_type(v['type']) for v in expected['schema']]
                    assert types==want_types,(case['id'],types,want_types)
                    assert [v['name'] for v in done['schema']]==[v['name'] for v in expected['schema']],(case['id'],done['schema'],expected['schema'])
                    assert [v['nullable'] for v in done['schema']]==[v['nullable'] for v in expected['schema']],(case['id'],done['schema'],expected['schema'])
                    actual=collections.Counter(normalized_row(r,types) for r in done['rows']);want=collections.Counter()
                    for row in expected['rows']:want[normalized_row(row['values'],types)]+=1 if row['kind'].startswith('+') else -1
                    assert actual==+want,(case['id'],mode,actual,want)
                    if mode=='streaming':
                        point=done['checkpoints'][-1];payload=json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload'])
                        assert payload['version']==12 and payload['plan']['wire_version']==8 and payload['join_state']['version']==1
                        assert done['joins'] and all(j['phase']=='finished' and j['algorithm'].startswith('incremental_') for j in done['joins']),done
                    checks.append({'id':case['id'],'mode':mode,'schema':done['schema'],'rows':done['rows'],'joins':done['joins']})
            evidence=f.record()
        assert sha(ROOT/'target/debug/lume')==binary
        (OUT/f'stream-join-flink-{layout}.json').write_text(json.dumps({'status':'passed','binary_sha256':binary,'reference_provenance':proof,'checks':checks,'worker_evidence':evidence},ensure_ascii=False,indent=2)+'\n')
        print(layout,len(checks),'fixed Flink incremental Join checks passed',flush=True)


if __name__=='__main__':main()
