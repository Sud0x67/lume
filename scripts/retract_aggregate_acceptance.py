#!/usr/bin/env python3
"""Compare exact aggregate component prefixes with fixed Flink 2.0.0."""
import collections,hashlib,json,os,struct,subprocess,tempfile
from pathlib import Path
from flink_expression_acceptance import normalized_type,normalized_row
ROOT=Path(__file__).resolve().parents[1];OUT=ROOT/'test-results';RUNNER=ROOT/'compatibility/flink-2.0-runner'
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def value(v):
    if v=='Null':return None
    if 'Decimal' in v:
        n,s=v['Decimal'];sign='-' if n<0 else '';digits=str(abs(n)).zfill(s+1);return sign+digits[:-s]+'.'+digits[-s:] if s else str(n)
    if 'Float' in v:return struct.unpack('>d',struct.pack('>Q',v['Float']))[0]
    return next(iter(v.values()))
def main():
    source=ROOT/'compatibility/retract-aggregate-cases.json';cases=json.loads(source.read_text());folder=OUT/'retract-aggregate-oracle';folder.mkdir(exist_ok=True);fixtures=folder/'fixtures';fixtures.mkdir(exist_ok=True);resolved=[];hashes={}
    for case in cases:
        rows=[]
        for i,e in enumerate(case['events']):
            if e['op'] in ['insert','after']:rows.append(e['row'])
            else:rows.remove(e['row'])
            name='ra_'+case['id'].replace('-','_')+'_'+str(i+1);path=fixtures/(name+'.jsonl');path.write_text(''.join(json.dumps(dict(zip(['g','v','d','s','f'],map(value,row),strict=True)))+'\n' for row in rows));hashes[str(path)]=sha(path)
            setup=f"CREATE TABLE {name}(g BIGINT,v {case['v_type']},d DECIMAL(10,2),s STRING,f DOUBLE) WITH ('connector'='filesystem','path'='{path}','format'='json')"
            resolved.append({'id':case['id']+'-'+str(i+1),'modes':['batch'],'setup':[setup],'sql':case['query'].replace('FROM t','FROM '+name)})
    path=folder/'cases.json';path.write_text(json.dumps(resolved,indent=2)+'\n');cp=str(RUNNER/'target/classes')+':'+(RUNNER/'target/classpath.txt').read_text().strip();proof={'source_sha256':sha(source),'resolved_sha256':sha(path),'fixtures_sha256':hashes,'runner_source_sha256':sha(RUNNER/'src/main/java/dev/lume/Reference.java'),'runner_class_sha256':sha(RUNNER/'target/classes/dev/lume/Reference.class'),'jars_sha256':{str(p):sha(p) for p in cp.split(':') if Path(p).is_file()}};reference=folder/'reference.json';manifest=folder/'provenance.json'
    if os.environ.get('LUME_RETRACT_AGGREGATE_REUSE_REFERENCE')=='1':assert json.loads(manifest.read_text())=={**proof,'reference_sha256':sha(reference)}
    else:
        with (OUT/'retract-aggregate-flink.log').open('w') as log:subprocess.run(['java','-Xmx768m',*[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ['java.lang','java.util','java.io','java.nio']],'-Dorg.slf4j.simpleLogger.defaultLogLevel=error','-cp',cp,'dev.lume.Reference',str(path),str(reference)],cwd=ROOT,stdout=log,stderr=log,check=True,timeout=600)
        manifest.write_text(json.dumps({**proof,'reference_sha256':sha(reference)},indent=2)+'\n')
    ref=json.loads(reference.read_text());assert ref['flink_version']=='2.0.0' and len(ref['results'])==96 and all(c['accepted'] for c in ref['results']);expected={c['id']:c for c in ref['results']};driver=ROOT/'target/debug/examples/retract_aggregate_oracle';binary=sha(driver)
    with tempfile.TemporaryDirectory(prefix='lume-retract-aggregate-oracle-') as tmp:
        native=Path(tmp)/'native.json';subprocess.run([str(driver),str(source),str(Path(tmp)/'state'),str(native)],cwd=ROOT,check=True,timeout=180);report=json.loads(native.read_text());assert len(report['checks'])==192
        for c in report['checks']:
            want=expected[c['id']+'-'+str(c['prefix'])];types=[normalized_type(f['type']) for f in c['schema']];wanted=[normalized_type(f['type']) for f in want['schema']];assert types==wanted,(c['id'],types,wanted)
            assert [f['name'] for f in c['schema']]==[f['name'] for f in want['schema']],(c['id'],c['schema'],want['schema'])
            assert [f['nullable'] for f in c['schema']]==[f['nullable'] for f in want['schema']],(c['id'],c['schema'],want['schema'])
            actual=collections.Counter(normalized_row(r,types) for r in c['rows']);rows=collections.Counter()
            for r in want['rows']:rows[normalized_row(r['values'],types)]+=1 if r['kind'].startswith('+') else -1
            assert actual==+rows,(c['id'],c['prefix'],actual,rows)
            assert c['snapshot']['processed']==c['prefix'] and c['snapshot']['version']==2
            assert sha(c['snapshot']['state']['path'])==c['snapshot']['state']['sha256']
    assert sha(driver)==binary
    result={'status':'passed','scope':'retractable aggregate component; task-wide CPF/SQL outer Join integration remains pending','driver_sha256':binary,'main_binary_sha256':sha(ROOT/'target/debug/lume'),'reference_provenance':json.loads(manifest.read_text()),'flink_prefixes':96,'cross_backend_restored_prefixes':192,**report}
    (OUT/'retract-aggregate-acceptance.json').write_text(json.dumps(result,indent=2)+'\n');print('96 fixed Flink aggregate prefix relations match 192 memory/disk-restored prefixes, including schema and BIGINT/INT wrapping')
if __name__=='__main__':main()
