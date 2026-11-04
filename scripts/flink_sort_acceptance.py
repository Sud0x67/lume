#!/usr/bin/env python3
"""Compare ordered rows, not multisets, with the actual pinned Flink 2.0.0."""
import hashlib,json,pathlib,select,signal,subprocess,tempfile,time,urllib.request
from flink_expression_acceptance import normalized_type,normalized_row
ROOT=pathlib.Path(__file__).resolve().parents[1];RUNNER=ROOT/'compatibility/flink-2.0-runner';OUT=ROOT/'test-results'
def main():
    cases_path=ROOT/'compatibility/sort-cases.json';cases=json.loads(cases_path.read_text())
    with (OUT/'flink-sort-reference-build.log').open('w') as log:subprocess.run(['mvn','-B','-ntp','-f',str(RUNNER/'pom.xml'),'-DskipTests','package','dependency:build-classpath'],stdout=log,stderr=log,check=True,timeout=600)
    cp=str(RUNNER/'target/classes')+':'+(RUNNER/'target/classpath.txt').read_text().strip()
    java=['java','-Xmx768m',*[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ('java.lang','java.util','java.io','java.nio')],'-Dorg.slf4j.simpleLogger.defaultLogLevel=error','-cp',cp,'dev.lume.Reference',str(cases_path),str(OUT/'flink-sort-reference.json')]
    with (OUT/'flink-sort-reference.log').open('w') as log:subprocess.run(java,stdout=log,stderr=log,check=True,timeout=240)
    reference=json.loads((OUT/'flink-sort-reference.json').read_text());assert reference['flink_version']=='2.0.0';indexed={r['id']:r for r in reference['results']};assert len(indexed)==len(cases)
    with tempfile.TemporaryDirectory(prefix='lume-sort-reference-') as directory:
        p=subprocess.Popen([str(ROOT/'target/debug/lume'),'start','--local','--web-address','127.0.0.1:0','--data-dir',directory],cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        try:
            assert select.select([p.stdout],[],[],20)[0];url=p.stdout.readline().strip().removeprefix('Lume Console ')
            def api(path,body=None):
                req=urllib.request.Request(url+'/api/v1'+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
                with urllib.request.urlopen(req,timeout=15) as r:return json.load(r)
            checks=[];differences=[]
            for case in cases:
                expected=indexed[case['id']];assert expected['accepted'],expected
                session=api('/sql/sessions',{})['id'];submitted=api('/sql/sessions/'+session+'/statements',{'sql':"SET 'execution.runtime-mode'='batch';"+case['sql']});assert not submitted.get('error'),submitted
                until=time.monotonic()+15
                while True:
                    job=api('/jobs/'+submitted['job_ids'][0]);assert job['state']!='failed',job
                    if job['state']=='succeeded':break
                    assert time.monotonic()<until,job;time.sleep(.01)
                schema=[normalized_type(f['type']) for f in job['schema']];wanted=[normalized_type(f['type']) for f in expected['schema']];assert schema==wanted,(case,schema,wanted)
                rows=[normalized_row(row,schema) for row in job['rows']];oracle=[normalized_row(r['values'],wanted) for r in expected['rows']]
                if difference:=case.get('intentional_difference'):
                    assert rows==[normalized_row(row,schema) for row in difference['lume_rows']] and oracle==[normalized_row(row,wanted) for row in difference['flink_rows']],(case,rows,oracle)
                    differences.append({'id':case['id'],**difference});continue
                assert rows==oracle,(case,rows,oracle)
                checks.append({'id':case['id'],'rows':job['rows'],'types':schema,'result':'ordered rows match'})
            report={'status':'passed','scope':'12 curated batch ORDER BY cases; 11 ordered row/type matches and 1 signed-zero constant-CAST difference explicitly verified; not complete SQL/CHAR/nullability or distributed Shuffle equivalence','flink_version':'2.0.0','baseline':'cc017da9ae12ea58d473d730a84d39440ef928a3','cases_sha256':hashlib.sha256(cases_path.read_bytes()).hexdigest(),'checks':checks,'intentional_differences':differences}
            report['flink_jars_sha256']={jar_path.name:hashlib.sha256(jar_path.read_bytes()).hexdigest() for entry in cp.split(':') if (jar_path:=pathlib.Path(entry)).is_file() and jar_path.name.startswith('flink-')}
            (OUT/'flink-sort-acceptance.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps(report,ensure_ascii=False,indent=2))
        finally:p.send_signal(signal.SIGINT);p.wait(timeout=10)
if __name__=='__main__':main()
