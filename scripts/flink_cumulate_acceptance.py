#!/usr/bin/env python3
"""Fixed Flink 2.0 CUMULATE oracle with reusable, hash-bound reference evidence."""
import collections,hashlib,json,os,pathlib,subprocess,tempfile
from concurrent_relational_acceptance import ROOT,fixture,wait
from explain_acceptance import start
from flink_expression_acceptance import normalized_type,normalized_row
OUT=ROOT/'test-results';RUNNER=ROOT/'compatibility/flink-2.0-runner'
def sha(p):return hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest()
def main():
    source_cases=ROOT/'compatibility/cumulate-cases.json';cases=json.loads(source_cases.read_text())
    assert len({c['id'] for c in cases})==len(cases)
    layout=os.environ.get('LUME_CUMULATE_LAYOUT','local');reuse=os.environ.get('LUME_CUMULATE_REUSE_REFERENCE')=='1'
    if not reuse:
        with (OUT/'flink-cumulate-reference-build.log').open('w') as log:subprocess.run(['mvn','-B','-ntp','-f',str(RUNNER/'pom.xml'),'-DskipTests','package','dependency:build-classpath'],stdout=log,stderr=log,check=True,timeout=600)
    cp=str(RUNNER/'target/classes')+':'+(RUNNER/'target/classpath.txt').read_text().strip()
    # Stable owned fixtures make the resolved SQL reproducible across layouts.
    data=OUT/'cumulate-oracle-fixtures';data.mkdir(exist_ok=True)
    rows=[{'n':n,'k':k,'amount':a,'ts':ts} for n,k,a,ts in [
      (1,'a','1.25','1969-12-31 23:59:55.000'),(2,'a','2.10','1969-12-31 23:59:59.999'),
      (1,'a','1.25','1970-01-01 00:00:00.000'),(2,'流','2.10','1970-01-01 00:00:01.999'),
      (2,'流','2.10','1970-01-01 00:00:02.000'),(None,None,None,'1970-01-01 00:00:03.999'),
      (3,'a','3.75','1970-01-01 00:00:05.000'),(4,'a','4.25','1970-01-01 00:00:09.999'),
      (5,'流','5.50','1970-01-01 00:00:10.000'),(6,'流','6.50','1970-01-01 00:00:11.000'),(7,'a','7.50','1970-01-01 00:00:13.000')]]
    null_input=data/'null-time.json';null_input.write_text(json.dumps({'n':7,'k':'a','amount':'7.50','ts':None})+'\n')
    input=data/'input.json';input.write_text(''.join(json.dumps(r,ensure_ascii=False)+'\n' for r in rows));empty=data/'empty.json';empty.write_text('')
    variants={}
    for name,values in [('wide-avg',[9223372036854775807,9223372036854775805,9223372036854775807]),('negative-avg',[-1,-2]),('null-avg',[None,None])]:
        path=data/(name+'.json');path.write_text(''.join(json.dumps({'n':n,'k':'a','amount':None,'ts':f"1970-01-01 00:00:{1+i*2:02}.000"})+'\n' for i,n in enumerate(values)));variants[name]=path
    for c in cases:
        table='cw_'+c['id'].replace('-','_');path=empty if c['source']=='empty' else null_input if c['source']=='null-time' else variants.get(c['source'],input)
        watermark='' if c['source']=='no-watermark' else ",WATERMARK FOR ts AS ts-INTERVAL '1' SECOND"
        c['setup']=[f"CREATE TABLE {table}(n BIGINT,k STRING,amount DECIMAL(18,2),ts TIMESTAMP(3){watermark}) WITH ('connector'='filesystem','path'='{path}','format'='json')"]
        c['sql']=c['sql'].replace('__S__',table)
    resolved=OUT/'flink-cumulate-resolved-cases.json';resolved.write_text(json.dumps(cases,ensure_ascii=False,indent=2)+'\n')
    reference_path=OUT/'flink-cumulate-reference.json';manifest=OUT/'flink-cumulate-reference-provenance.json'
    provenance={'cases_sha256':sha(source_cases),'resolved_sha256':sha(resolved),'fixture_sha256':{str(p):sha(p) for p in [input,empty,null_input,*variants.values()]},'runner_source_sha256':sha(RUNNER/'src/main/java/dev/lume/Reference.java'),'runner_class_sha256':sha(RUNNER/'target/classes/dev/lume/Reference.class'),'jars_sha256':{str(p):sha(p) for p in cp.split(':') if pathlib.Path(p).is_file()}}
    if reuse:assert json.loads(manifest.read_text())=={**provenance,'reference_sha256':sha(reference_path)},'reference provenance changed'
    else:
        java=['java','-Xmx768m',*[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ['java.lang','java.util','java.io','java.nio']],'-Dorg.slf4j.simpleLogger.defaultLogLevel=error','-cp',cp,'dev.lume.Reference',str(resolved),str(reference_path)]
        with (OUT/'flink-cumulate-reference.log').open('w') as log:subprocess.run(java,stdout=log,stderr=log,check=True,timeout=600)
        manifest.write_text(json.dumps({**provenance,'reference_sha256':sha(reference_path)},indent=2)+'\n')
    reference=json.loads(reference_path.read_text());assert reference['flink_version']=='2.0.0'
    indexed={(r['id'],r['mode']):r for r in reference['results']};assert len(indexed)==sum(len(c['modes']) for c in cases)
    binary=sha(ROOT/'target/debug/lume');checks=[]
    with tempfile.TemporaryDirectory(prefix='lume-cumulate-oracle-') as tmp:
        with fixture(pathlib.Path(tmp),layout,rpc_version=19) as f:
            start(f,layout)
            for c in cases:
                for mode in c['modes']:
                    if layout in ['blocking','fanout'] and mode!='batch':continue
                    expected=indexed[(c['id'],mode)]
                    wanted_accept=c.get('accepted_modes',{}).get(mode,c['accepted'])
                    reference_failure=None
                    if 'known_reference_failure' in c:
                        known=c['known_reference_failure'];assert not expected['accepted'] and known['contains'] in str(expected),(c['id'],expected)
                        reference_failure=expected;expected=indexed[(known['equivalent'],mode)];assert expected['accepted']
                    else:assert expected['accepted']==wanted_accept,(c['id'],mode,expected)
                    if layout in ['pipeline','durable','durable-pipeline'] and c['id'] in ['derived-batch','shared-cumulative-batch']:continue
                    sid=f.api('/sql/sessions',{})['id']
                    sql=f"SET 'execution.runtime-mode'='{mode}';"+("SET 'parallelism.default'='4';" if layout=='fanout' else '')+';'.join(c['setup'])+';'+c['sql']
                    import urllib.request,urllib.error
                    req=urllib.request.Request(f.endpoint+'/api/v1/sql/sessions/'+sid+'/statements',data=json.dumps({'sql':sql}).encode(),headers={'Content-Type':'application/json'})
                    try:
                        with urllib.request.urlopen(req,timeout=15) as r:status,submitted=r.status,json.load(r)
                    except urllib.error.HTTPError as e:status,submitted=e.code,json.load(e)
                    if not wanted_accept:
                        if submitted.get('job_ids'):
                            j=wait(lambda:f.job(submitted['job_ids'][0],'failed'),30)
                        else:assert submitted.get('code'),(c['id'],submitted)
                        checks.append({'id':c['id'],'mode':mode,'result':'both rejected','flink_validated':expected.get('validated',False),'flink_error':expected.get('error')})
                        continue
                    assert status==202 and submitted.get('job_ids'),(c['id'],mode,status,submitted)
                    j=wait(lambda:f.job(submitted['job_ids'][0]),30)
                    types=[normalized_type(v['type']) for v in j['schema']];wanted=[normalized_type(v['type']) for v in expected['schema']];assert types==wanted,(c['id'],mode,types,wanted)
                    nullable=[v['nullable'] for v in j['schema']];assert nullable==[v['nullable'] for v in expected['schema']],(c['id'],mode,nullable,expected['schema'])
                    observed=collections.Counter(normalized_row(r,types) for r in j['rows']);materialized=collections.Counter()
                    for r in expected['rows']:materialized[normalized_row(r['values'],wanted)]+=1 if r['kind'].startswith('+') else -1
                    assert observed==+materialized,(c['id'],mode,j['rows'],expected)
                    checks.append({'id':c['id'],'mode':mode,'result':'equivalent positional oracle matches; named reference planner failure' if reference_failure else 'types nullable and row multisets match','reference_failure':reference_failure,'types':types,'nullable':nullable,'rows':j['rows']})
            idle=f.record()
    assert binary==sha(ROOT/'target/debug/lume')
    report={'status':'passed','scope':'CUMULATE timestamp(3) file Source raw TVF/aggregates, named/positional calls, offsets, boundary/null semantics and rejections in selected layout; not full Flink SQL','layout':layout,'baseline':'cc017da9ae12ea58d473d730a84d39440ef928a3','binary_sha256':binary,'reference_provenance':json.loads(manifest.read_text()),'checks':checks,'worker_evidence':idle}
    (OUT/('flink-cumulate-'+layout+'-acceptance.json')).write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(layout,len(checks),'Flink CUMULATE checks passed',flush=True)
if __name__=='__main__':main()
