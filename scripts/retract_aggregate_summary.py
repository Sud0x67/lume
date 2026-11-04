#!/usr/bin/env python3
"""Bind retractable aggregate component, SQL lowering and refreshed fleet evidence."""
import datetime,hashlib,json,os,re,urllib.request
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1];OUT=ROOT/'test-results'
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def read(n):return json.loads((OUT/n).read_text())
def idle(workers):assert all(w['active_tasks']==w['reserved_bytes']==w['queued_event_bytes']==0 for w in workers)
def main():
    binary=sha(ROOT/'target/debug/lume');driver=sha(ROOT/'target/debug/examples/retract_aggregate_oracle');previous=read('retract-join-kernel-summary.json');assert sha(OUT/'lume-pre-retract-aggregate')==previous['binary_sha256']
    report=read('retract-aggregate-acceptance.json');assert report['status']=='passed' and report['main_binary_sha256']==binary and report['driver_sha256']==driver
    assert report['flink_prefixes']==96 and report['cross_backend_restored_prefixes']==192 and len(report['checks'])==192
    proof=report['reference_provenance'];folder=OUT/'retract-aggregate-oracle';runner=ROOT/'compatibility/flink-2.0-runner'
    assert proof['source_sha256']==sha(ROOT/'compatibility/retract-aggregate-cases.json')
    assert proof['resolved_sha256']==sha(folder/'cases.json') and proof['reference_sha256']==sha(folder/'reference.json')
    assert proof['runner_source_sha256']==sha(runner/'src/main/java/dev/lume/Reference.java') and proof['runner_class_sha256']==sha(runner/'target/classes/dev/lume/Reference.class')
    for path,digest in {**proof['jars_sha256'],**proof['fixtures_sha256']}.items():assert sha(path)==digest
    reference=read('retract-aggregate-oracle/reference.json');assert reference['flink_version']=='2.0.0' and len(reference['results'])==96 and all(c['accepted'] for c in reference['results'])
    assert len({(c['id'],c['prefix'],c['initial_backend']) for c in report['checks']})==192
    assert {c['initial_backend'] for c in report['checks']}=={'Memory','Disk'}
    for c in report['checks']:assert c['snapshot']['processed']==c['prefix'] and c['snapshot']['version']==1 and len(c['snapshot']['spec_sha256'])==64
    sql=read('retract-aggregate-sql-acceptance.json');assert sql['status']=='passed' and sql['binary_sha256']==binary and sql['historical_binary_sha256']==previous['binary_sha256'] and sql['sql_cases']==12 and sql['join_aggregate_restore_cases']==3
    assert len([c for c in sql['checks'] if 'mode' in c])==12
    restores=[c for c in sql['checks'] if c.get('case')=='decimal-avg-source-vector-restore'];assert len(restores)==3
    for c in sql['checks']:
        if 'worker_evidence' in c:idle(c['worker_evidence']['idle_workers'])
    for c in restores:assert c['job']['rows']==c['terminal']['rows']==[['60.500000','1800']] and c['stopped']['version']==12 and 0<c['stopped']['join_state']['produced']<1800
    inner=read('retract-aggregate-inner-regression.json');assert inner['status']=='passed' and inner['binary_sha256']==binary and len(inner['checks'])==15
    for c in inner['checks']:idle(c['idle_workers'])
    expression=read('retract-aggregate-expression-regression.json');assert expression['binary_sha256']==binary
    assert expression['report']['status']=='passed' and len(expression['report']['checks'])==129 and len(expression['report']['intentional_differences'])==1 and not expression['report']['failures']
    assert expression['reference_sha256']==sha(OUT/'retract-aggregate-expression-reference.json')
    cli=read('retract-aggregate-cli.json');assert cli['status']=='passed' and cli['binary_sha256']==binary and len(cli['checks'])==4
    for c in cli['checks']:
        if 'job' in c:assert c['job']['rows']==[['-0.166667','3']] and c['job']['metrics']['input_rows']=='3'
    rust=(OUT/'retract-aggregate-rust.log').read_text();assert sum(map(int,re.findall(r'test result: ok\. (\d+) passed',rust)))==332 and 'test result: FAILED' not in rust
    assert '11 passed; 0 failed' in (OUT/'retract-aggregate-unit.log').read_text()
    assert (OUT/'retract-aggregate-fmt.log').read_text()==''
    for name in ['clippy','build','driver-build']:assert 'Finished' in (OUT/f'retract-aggregate-{name}.log').read_text()
    assert (OUT/'retract-aggregate-architecture.log').read_text().count('passed')==4
    for name in ['acceptance','unit','rust','sql','expression-regression','inner-regression','cli','preview']:
        assert 'Traceback (most recent call last)' not in (OUT/f'retract-aggregate-{name}.log').read_text()
    allowed={'crates/lume-application/src/lib.rs','crates/lume-application/src/expression.rs','crates/lume-engine/src/aggregate.rs','crates/lume-engine/src/decimal.rs','crates/lume-engine/src/lib.rs'}
    for name,digest in previous['source_sha256'].items():
        if (name.endswith('.rs') or name.endswith('Cargo.toml') or name=='Cargo.lock') and name not in allowed:assert sha(ROOT/name)==digest,('unplanned production change',name)
    for name,digest in previous['frontend_sha256'].items():assert sha(ROOT/name)==digest
    fleet=read('retract-aggregate-preview-fleet.json');assert fleet['binary_sha256']==binary
    assert sha(OUT/'current-preview-fleet.json')==sha(OUT/'retract-aggregate-preview-fleet.json')
    live=[]
    for kind,count in [('workers',3),('coordinators',5)]:
        assert len(fleet[kind])==count
        for e in fleet[kind]:
            proc=Path('/proc')/str(e['pid']);assert sha(proc/'exe')==binary and os.readlink(proc/'cwd')==e['cwd']
            assert (proc/'cmdline').read_bytes().split(b'\0')[:-1]==[a.encode() for a in e['argv']]
            assert (proc/'stat').read_text().rsplit(')',1)[1].split()[19]==e['start_ticks']
            path='/rpc/v1/info' if kind=='workers' else '/api/v1/jobs'
            with urllib.request.urlopen(f"http://127.0.0.1:{e['port']}{path}",timeout=5) as response:value=json.load(response)
            if kind=='workers':idle([value]);assert e['stream_join_capability']=={'version':24,'incremental_joins':True,'plan_wire_versions':[8],'checkpoint_payloads':[12],'data_protocol':21}
            else:assert all(j['state'] in ['succeeded','stopped','cancelled','failed'] for j in value['items'])
            live.append({'port':e['port'],'pid':e['pid'],'binary_sha256':binary})
    assert fleet['stream_join_explain'] and fleet['batch_relational_time_explain'] and fleet['relational_time_explain']
    paths=sorted((ROOT/'crates').rglob('*.rs'))+sorted((ROOT/'crates').rglob('Cargo.toml'))+sorted((ROOT/'docs').glob('*.md'))
    paths += [ROOT/p for p in ['README.md','Cargo.toml','Cargo.lock','compatibility/features.json','compatibility/retract-aggregate-cases.json','scripts/retract_aggregate_summary.py','scripts/retract_aggregate_acceptance.py','scripts/retract_aggregate_sql_acceptance.py','scripts/retract_aggregate_cli_acceptance.py','scripts/check_architecture.py','examples/decimal-avg.sql']]
    result={'at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'status':'passed_scoped_retractable_aggregate_acceptance','full_p0_p7_complete':False,'outer_sql_available':False,
            'binary_sha256':binary,'driver_sha256':driver,'historical_binary_sha256':previous['binary_sha256'],
            'scope':'retractable aggregate component, paged row/value multiplicities, DISTINCT/extrema/HAVING transitions, nested outer Join input and cross-backend immutable snapshots; new Decimal AVG SQL lowering uses frozen exact decimal opcodes',
            'rust_tests':332,'aggregate_tests':11,'flink_prefix_relations':96,'cross_backend_restored_prefixes':192,'decimal_avg_sql_cases':12,'historical_worker_join_aggregate_restores':3,'existing_join_process_regressions':15,
            'expression_regression':{'matched':129,'registered_differences':1,'unregistered_failures':0},'cli_examples':4,'fmt':'passed','clippy':'passed','architecture':'passed',
            'reports':{n:sha(OUT/n) for n in ['retract-aggregate-acceptance.json','retract-aggregate-sql-acceptance.json','retract-aggregate-inner-regression.json','retract-aggregate-expression-regression.json','retract-aggregate-cli.json','retract-aggregate-preview-fleet.json','current-preview-fleet.json','retract-join-kernel-summary.json']},
            'source_sha256':{str(p.relative_to(ROOT)):sha(p) for p in paths},'frontend_sha256':previous['frontend_sha256'],
            'logs_sha256':{p.name:sha(p) for p in sorted(OUT.glob('retract-aggregate-*.log')) if p.name!='retract-aggregate-summary.log'},'live_previews':live,
            'remaining':['typed RowOp task/graph input ports','SQL outer Join planning and new versioned Plan/Worker/CPF admission','one consistent Source/Join/aggregate/Sink cut','outer SQL process/Kafka/Console acceptance','window retractions and state partitioning','full numeric/SQL compatibility and full P0-P7']}
    assert sha(ROOT/'target/debug/lume')==binary
    (OUT/'retract-aggregate-summary.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('Retractable aggregate accepted: 332 Rust, 96 Flink prefixes, 192 restored prefixes, 12 SQL cases, 3 historical Worker Join/aggregate restores, 15 process regressions; outer SQL integration pending')
if __name__=='__main__':main()
