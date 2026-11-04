#!/usr/bin/env python3
"""Verify one-cut relation graph, codec migration and current-build regressions."""
import datetime,hashlib,json,os,re,urllib.request
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1];OUT=ROOT/'test-results'
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def read(n):return json.loads((OUT/n).read_text())
def idle(workers):assert all(w['active_tasks']==w['reserved_bytes']==w['queued_event_bytes']==0 for w in workers)
def main():
    binary=sha(ROOT/'target/debug/lume');driver=sha(ROOT/'target/debug/examples/change_graph_oracle');previous=read('retract-aggregate-summary.json');assert sha(OUT/'lume-pre-change-graph')==previous['binary_sha256']
    report=read('change-graph-acceptance.json');assert report['status']=='passed' and report['main_binary_sha256']==binary and report['driver_sha256']==driver
    assert report['flink_prefixes']==162 and report['cross_backend_restored_prefixes']==324 and len(report['checks'])==324
    proof=report['reference_provenance'];folder=OUT/'change-graph-oracle';runner=ROOT/'compatibility/flink-2.0-runner'
    assert proof['source_sha256']==sha(ROOT/'compatibility/change-graph-cases.json') and proof['resolved_sha256']==sha(folder/'cases.json') and proof['reference_sha256']==sha(folder/'reference.json')
    assert proof['runner_source_sha256']==sha(runner/'src/main/java/dev/lume/Reference.java') and proof['runner_class_sha256']==sha(runner/'target/classes/dev/lume/Reference.class')
    for path,digest in {**proof['fixtures_sha256'],**proof['jars_sha256']}.items():assert sha(path)==digest
    reference=read('change-graph-oracle/reference.json');assert reference['flink_version']=='2.0.0' and len(reference['results'])==162 and all(c['accepted'] for c in reference['results'])
    assert len({(c['id'],c['prefix'],c['initial_backend']) for c in report['checks']})==324
    assert {c['initial_backend'] for c in report['checks']}=={'Memory','Disk'}
    for c in report['checks']:
        cut=c['snapshot'];assert cut['version']==1 and len(cut['spec_sha256'])==64
        for p in cut['ports']:assert p['sequence']==p['tally']['added']+p['tally']['removed'] and p['tally']['added']>=p['tally']['removed']
        for state in cut['operators'].values():
            if 'Aggregate' in state:assert state['Aggregate']['version']==2
    migration=read('change-graph-migration-acceptance.json');assert migration['status']=='passed' and migration['binary_sha256']==binary and migration['v1_file_unchanged']
    assert migration['writer_sha256']==sha(OUT/'retract-aggregate-v1-writer') and migration['reader_sha256']==sha(ROOT/'target/debug/examples/retract_aggregate_migrate')
    assert migration['case_sha256']==sha(OUT/'change-graph-migration/case.json')
    m=migration['migration'];assert m['old']['version']==1 and m['migrated']['version']==m['after']['version']==2 and m['migrated']['rows']==2 and m['after']['rows']==1
    for cut in [m['old'],m['migrated'],m['after']]:assert sha(cut['state']['path'])==cut['state']['sha256']
    regressions=read('change-graph-regressions.json');assert regressions['status']=='passed' and regressions['binary_sha256']==binary and len(regressions['reports'])==4
    for item in regressions['reports']:assert item['report_sha256']==sha(OUT/f"change-graph-{item['name']}-regression.json")
    join=read('change-graph-join-regression.json');assert join['main_binary_sha256']==binary and join['flink_prefixes']==180 and len(join['checks'])==360
    aggregate=read('change-graph-aggregate-regression.json');assert aggregate['main_binary_sha256']==binary and aggregate['flink_prefixes']==96 and len(aggregate['checks'])==192 and all(c['snapshot']['version']==2 for c in aggregate['checks'])
    sql=read('change-graph-sql-regression.json');assert sql['binary_sha256']==binary and sql['sql_cases']==12 and sql['join_aggregate_restore_cases']==3
    for c in sql['checks']:
        if 'worker_evidence' in c:idle(c['worker_evidence']['idle_workers'])
    inner=read('change-graph-inner-regression.json');assert inner['binary_sha256']==binary and len(inner['checks'])==15
    for c in inner['checks']:idle(c['idle_workers'])
    for old in ['retract-aggregate-acceptance.json','retract-aggregate-sql-acceptance.json']:
        assert sha(OUT/old)==previous['reports'][old]
    rust=(OUT/'change-graph-rust.log').read_text();assert sum(map(int,re.findall(r'test result: ok\. (\d+) passed',rust)))==344 and 'test result: FAILED' not in rust
    components=(OUT/'change-graph-components.log').read_text();assert '12 passed; 0 failed' in components and '11 passed; 0 failed' in components and '10 passed; 0 failed' in components
    assert (OUT/'change-graph-fmt.log').read_text()==''
    for name in ['clippy','build','driver-build']:assert 'Finished' in (OUT/f'change-graph-{name}.log').read_text()
    assert (OUT/'change-graph-architecture.log').read_text().count('passed')==4
    for name in ['acceptance','components','rust','migration','regressions','join-regression','aggregate-regression','sql-regression','inner-regression']:
        assert 'Traceback (most recent call last)' not in (OUT/f'change-graph-{name}.log').read_text()
    allowed={'crates/lume-core/src/lib.rs','crates/lume-application/src/lib.rs','crates/lume-engine/src/lib.rs','crates/lume-engine/src/retract_join.rs','crates/lume-engine/src/retract_aggregate.rs','crates/lume-engine/tests/retract_aggregate.rs'}
    for name,digest in previous['source_sha256'].items():
        if (name.endswith('.rs') or name.endswith('Cargo.toml') or name=='Cargo.lock') and name not in allowed:assert sha(ROOT/name)==digest,('unplanned source change',name)
    for name,digest in previous['frontend_sha256'].items():assert sha(ROOT/name)==digest
    # No new production task capability is advertised at this component stage.
    # Existing previews retain the previous accepted SQL build and idle fleet.
    fleet=read('current-preview-fleet.json');assert fleet['binary_sha256']==previous['binary_sha256'];live=[]
    for group in ['workers','coordinators']:
        for e in fleet[group]:
            proc=Path('/proc')/str(e['pid']);assert sha(proc/'exe')==fleet['binary_sha256'] and os.readlink(proc/'cwd')==e['cwd']
            assert (proc/'cmdline').read_bytes().split(b'\0')[:-1]==[a.encode() for a in e['argv']]
            assert (proc/'stat').read_text().rsplit(')',1)[1].split()[19]==e['start_ticks']
            endpoint='/rpc/v1/info' if group=='workers' else '/api/v1/jobs'
            with urllib.request.urlopen(f"http://127.0.0.1:{e['port']}{endpoint}",timeout=5) as response:value=json.load(response)
            if group=='workers':idle([value])
            else:assert all(j['state'] in ['succeeded','stopped','cancelled','failed'] for j in value['items'])
            live.append({'port':e['port'],'pid':e['pid'],'binary_sha256':fleet['binary_sha256']})
    paths=sorted((ROOT/'crates').rglob('*.rs'))+sorted((ROOT/'crates').rglob('Cargo.toml'))+sorted((ROOT/'docs').glob('*.md'))
    paths += [ROOT/p for p in ['README.md','Cargo.toml','Cargo.lock','compatibility/features.json','compatibility/change-graph-cases.json','scripts/change_graph_summary.py','scripts/change_graph_acceptance.py','scripts/change_graph_migration_acceptance.py','scripts/change_graph_regressions.py','scripts/check_architecture.py','scripts/retract_aggregate_acceptance.py']]
    result={'at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'status':'passed_scoped_change_graph_acceptance','full_p0_p7_complete':False,'outer_sql_available':False,'production_rowop_task_graph_available':False,
            'binary_sha256':binary,'driver_sha256':driver,'historical_sql_binary_sha256':previous['binary_sha256'],
            'scope':'typed Source change ports and sequenced EOF, bounded relation tree execution with Map/Union/Join/private aggregates; one logical source/operator cut audited by edge histories and live multisets; exact source payloads and aggregate v1-to-v2 row-key migration',
            'rust_tests':344,'graph_tests':12,'flink_relation_prefixes':162,'restored_graph_prefixes':324,'actual_v1_writer_migration':'passed',
            'regressions':{'join_flink_prefixes':180,'join_restored_prefixes':360,'aggregate_flink_prefixes':96,'aggregate_restored_prefixes':192,'sql_cases':12,'historical_worker_join_aggregate_restores':3,'inner_join_process_scenarios':15},
            'fmt':'passed','clippy':'passed','architecture':'passed',
            'reports':{n:sha(OUT/n) for n in ['change-graph-acceptance.json','change-graph-migration-acceptance.json','change-graph-regressions.json','change-graph-join-regression.json','change-graph-aggregate-regression.json','change-graph-sql-regression.json','change-graph-inner-regression.json','retract-aggregate-summary.json']},
            'source_sha256':{str(p.relative_to(ROOT)):sha(p) for p in paths},'frontend_sha256':previous['frontend_sha256'],
            'logs_sha256':{p.name:sha(p) for p in sorted(OUT.glob('change-graph-*.log')) if p.name!='change-graph-summary.log'},
            'existing_sql_previews':{'binary_sha256':fleet['binary_sha256'],'component_build_deployed':False,'processes':live},
            'remaining':['production Arrow/RowOp task input/output adapters','SQL outer Join planning and new Plan/Worker/CPF','external Source positions, in-flight frames and Sink decision in one task cut','outer SQL/Kafka/process/Console acceptance','shared producer fanout and Upsert normalization','state partitioning and full P0-P7']}
    assert sha(ROOT/'target/debug/lume')==binary
    (OUT/'change-graph-summary.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('Change graph accepted: 344 Rust, 162 Flink relation prefixes, 324 graph restores, actual v1->v2 migration and 15 process regressions; production task/outer SQL integration pending')
if __name__=='__main__':main()
