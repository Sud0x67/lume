#!/usr/bin/env python3
"""Fixed Flink relation prefixes versus staged programs and RowOp Arrow edges."""
import collections,hashlib,json,os,re,subprocess,tempfile
from pathlib import Path
from flink_expression_acceptance import normalized_type,normalized_row
ROOT=Path(__file__).resolve().parents[1];OUT=ROOT/'test-results';RUNNER=ROOT/'compatibility/flink-2.0-runner'
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def empty_flow():return {'count':0,'sha256':[0]*32}
def observe(flow,op,row):
    kind={'Insert':0,'UpdateBefore':1,'UpdateAfter':2,'Delete':3}[op]
    count=flow['count']+1
    payload=json.dumps([1,'change_flow',count,flow['sha256'],kind,row],separators=(',',':'),ensure_ascii=False).encode()
    flow.update(count=count,sha256=list(hashlib.sha256(payload).digest()))
def audit_flows(cases,checks):
    definitions={c['id']:c for c in cases};histories={}
    for check in checks:
        key=(check['id'],check['initial_backend']);layout=check['layout'];stages=layout['stages']
        if check['prefix']==1:
            histories[key]=[{'inputs':[empty_flow() for _ in s['inputs']],'output':empty_flow()} for s in stages]
        flows=histories[key];event=definitions[check['id']]['events'][check['prefix']-1]
        raw_op={'insert':'Insert','delete':'Delete','before':'UpdateBefore','after':'UpdateAfter'}[event['op']]
        raw_row=['Null' if value is None else {'Int':value} for value in event['row']]
        for stage in stages:
            for port,source in enumerate(stage['inputs']):
                if 'source' in source and check['sources'][source['source']]==event['table']:
                    observe(flows[stage['id']]['inputs'][port],raw_op,raw_row)
        for transfer in check['edges']:
            producer,consumer=transfer['producer'],transfer['consumer']
            assert producer<consumer
            observe(flows[producer]['output'],transfer['op'],transfer['row'])
            ports=[i for i,source in enumerate(stages[consumer]['inputs']) if source=={'stage':producer}]
            assert len(ports)==1
            observe(flows[consumer]['inputs'][ports[0]],transfer['op'],transfer['row'])
        for change in check['changes']:observe(flows[layout['root']]['output'],change['op'],change['row'])
        for stage,actual,want in zip(stages,check['snapshot']['stages'],flows,strict=True):
            assert actual['flows']==want,(check['id'],check['prefix'],stage['id'])
            assert actual['emitted']==want['output']['count']
            assert [c['sequence'] for c in actual['ports']]==[f['count'] for f in want['inputs']]
def main():
    source=ROOT/'compatibility/change-graph-cases.json';cases=json.loads(source.read_text());folder=OUT/'change-graph-oracle';folder.mkdir(exist_ok=True);fixtures=folder/'fixtures';fixtures.mkdir(exist_ok=True);resolved=[];hashes={}
    for case in cases:
        inputs={name:[] for name in ['a','b','c']}
        for i,event in enumerate(case['events']):
            rows=inputs[event['table']]
            if event['op'] in ['insert','after']:rows.append(event['row'])
            else:rows.remove(event['row'])
            setup=[];names={}
            for table,rows in inputs.items():
                name='cg_'+case['id'].replace('-','_')+'_'+str(i+1)+'_'+table;names[table]=name;path=fixtures/(name+'.jsonl');path.write_text(''.join(json.dumps({'k':r[0],'v':r[1]})+'\n' for r in rows));hashes[str(path)]=sha(path)
                setup.append(f"CREATE TABLE {name}(k BIGINT,v BIGINT) WITH ('connector'='filesystem','path'='{path}','format'='json')")
            def replace_table(match):
                tail=case['query'][match.end():]
                alias=re.match(r'\s+([A-Za-z_][A-Za-z0-9_]*)',tail)
                explicit=alias and alias[1].upper() not in {'INNER','LEFT','RIGHT','FULL','CROSS','JOIN','ON','WHERE','GROUP','HAVING','UNION','ORDER','LIMIT'}
                return match[1]+' '+names[match[2]]+('' if explicit else ' AS '+match[2])
            query=re.sub(r'\b(FROM|JOIN)\s+([abc])\b',replace_table,case['query'])
            resolved.append({'id':case['id']+'-'+str(i+1),'modes':['batch'],'setup':setup,'sql':query})
    path=folder/'cases.json';path.write_text(json.dumps(resolved,indent=2)+'\n');cp=str(RUNNER/'target/classes')+':'+(RUNNER/'target/classpath.txt').read_text().strip();proof={'source_sha256':sha(source),'resolved_sha256':sha(path),'fixtures_sha256':hashes,'runner_source_sha256':sha(RUNNER/'src/main/java/dev/lume/Reference.java'),'runner_class_sha256':sha(RUNNER/'target/classes/dev/lume/Reference.class'),'jars_sha256':{str(p):sha(p) for p in cp.split(':') if Path(p).is_file()}};reference=folder/'reference.json';manifest=folder/'provenance.json'
    if os.environ.get('LUME_CHANGE_GRAPH_REUSE_REFERENCE')=='1':assert json.loads(manifest.read_text())=={**proof,'reference_sha256':sha(reference)}
    else:
        with (OUT/'change-graph-flink.log').open('w') as log:subprocess.run(['java','-Xmx768m',*[f'--add-opens=java.base/{p}=ALL-UNNAMED' for p in ['java.lang','java.util','java.io','java.nio']],'-Dorg.slf4j.simpleLogger.defaultLogLevel=error','-cp',cp,'dev.lume.Reference',str(path),str(reference)],cwd=ROOT,stdout=log,stderr=log,check=True,timeout=600)
        manifest.write_text(json.dumps({**proof,'reference_sha256':sha(reference)},indent=2)+'\n')
    ref=json.loads(reference.read_text());assert ref['flink_version']=='2.0.0' and len(ref['results'])==162 and all(c['accepted'] for c in ref['results']);expected={c['id']:c for c in ref['results']};driver=ROOT/'target/debug/examples/change_stages_oracle';binary=sha(driver)
    tmp=tempfile.mkdtemp(prefix='change-stages-oracle-',dir=OUT)
    native=Path(tmp)/'native.json';subprocess.run([str(driver),str(source),str(Path(tmp)/'state'),str(native)],cwd=ROOT,check=True,timeout=180);report=json.loads(native.read_text());assert len(report['checks'])==324
    for c in report['checks']:
        want=expected[c['id']+'-'+str(c['prefix'])];types=[normalized_type(f['type']) for f in c['schema']];wanted=[normalized_type(f['type']) for f in want['schema']];assert types==wanted,(c['id'],types,wanted)
        assert [f['name'] for f in c['schema']]==[f['name'] for f in want['schema']],(c['id'],c['schema'],want['schema'])
        assert [f['nullable'] for f in c['schema']]==[f['nullable'] for f in want['schema']],(c['id'],c['schema'],want['schema'])
        actual=collections.Counter(normalized_row(r,types) for r in c['rows']);rows=collections.Counter()
        for r in want['rows']:rows[normalized_row(r['values'],types)]+=1 if r['kind'].startswith('+') else -1
        assert actual==+rows,(c['id'],c['prefix'],actual,rows)
        snapshot=c['snapshot'];assert snapshot['version']==1
        for stage in snapshot['stages']:
            assert stage['version']==2
            for cut in stage['ports']:assert cut['sequence']==cut['tally']['added']+cut['tally']['removed']
            refs=[stage['ledger']]+[next(iter(s.values()))['state'] for s in stage['operators'].values()]
            assert all(sha(s['path'])==s['sha256'] for s in refs)
    audit_flows(cases,report['checks'])
    assert sha(driver)==binary
    result={'status':'passed','scope':'connector-free staged programs, lossless RowOp Arrow edges, and one aligned component cut; distributed SQL deployment and global task decisions remain pending','evidence_root':tmp,'driver_sha256':binary,'main_binary_sha256':sha(ROOT/'target/debug/lume'),'reference_provenance':json.loads(manifest.read_text()),'flink_prefixes':162,'cross_backend_restored_prefixes':324,**report}
    (OUT/'change-stages-flink-acceptance.json').write_text(json.dumps(result,indent=2)+'\n');print('162 fixed Flink relation prefixes match 324 restored staged programs through RowOp Arrow, including typed schemas, nested outer Join, UNION and private aggregates')
if __name__=='__main__':main()
