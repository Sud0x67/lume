#!/usr/bin/env python3
"""Bind batch-window acceptance to this build, reference inputs and live previews."""
import datetime,json,os,pathlib,re,urllib.request
from flink_relational_time_acceptance import sha
ROOT=pathlib.Path(__file__).resolve().parents[1]
OUT=ROOT/'test-results';BIN=ROOT/'target/debug/lume'


def main():
    binary=sha(BIN);reports={}
    rebuild=json.loads((OUT/'batch-rel-time-rebuild-equivalence.json').read_text())
    assert rebuild['before_sha256']==rebuild['after_sha256']==binary
    def checked(name,count=None,status=True):
        path=OUT/name;r=json.loads(path.read_text())
        assert r['binary_sha256']==binary,('binary',name)
        # Exact executable identity is authoritative after a byte-identical rebuild.
        if status:assert r['status']=='passed',name
        if count is not None:assert len(r['checks'])==count,(name,len(r['checks']))
        reports[name]={'sha256':sha(path),'checks':len(r.get('checks',[]))};return r
    def idle(workers):assert all(w['active_tasks']==w['reserved_bytes']==w['queued_event_bytes']==0 for w in workers)
    def api(port,path):
        with urllib.request.urlopen(f'http://127.0.0.1:{port}'+path,timeout=5) as r:return json.load(r)
    native=checked('batch-rel-time-acceptance.json',12)
    assert native['historical_binary_sha256']==sha(OUT/'lume-pre-batch-rel-time')
    assert native['historical_binary_sha256']==json.loads((OUT/'rel-time-summary.json').read_text())['binary_sha256']
    for c in native['checks']:
        idle(c['idle_workers'])
        if 'done' in c:
            assert c['proof']['payload']['version']==11 and c['proof']['payload']['plan']['wire_version']==7
            assert all(s['phase']=='completed' for s in c['done']['relational_stages'])
    assert len(native['checks'][0]['proof']['rejected_deployments'])==8
    assert native['checks'][-1]['error']['code']=='UnsupportedFeature'
    source=ROOT/'compatibility/batch-relational-time-cases.json'
    folder=OUT/'batch-relational-time-oracle'
    old=OUT/'relational-time-oracle'
    for layout in ['single-slot','hash','broadcast']:
        r=checked(f'batch-rel-time-flink-{layout}.json',23);p=r['reference_provenance']['new'];before=r['reference_provenance']['existing']
        assert p['cases_sha256']==sha(source) and p['resolved_sha256']==sha(folder/'cases.json') and p['reference_sha256']==sha(folder/'reference.json')
        assert p['events_sha256']==sha(old/'events.json')
        assert before['cases_sha256']==sha(ROOT/'compatibility/relational-time-cases.json')
        assert before['reference_sha256']==sha(old/'reference.json') and before['resolved_sha256']==sha(old/'cases.json')
        for provenance in [p,before]:
            assert provenance['runner_source_sha256']==sha(ROOT/'compatibility/flink-2.0-runner/src/main/java/dev/lume/Reference.java')
            assert provenance['runner_class_sha256']==sha(ROOT/'compatibility/flink-2.0-runner/target/classes/dev/lume/Reference.class')
            for jar,digest in provenance['jars_sha256'].items():assert sha(jar)==digest
        idle(r['worker_evidence']['idle_workers'])
        assert all(c['payload_version']==11 for c in r['checks'])
        assert all(d['deployment']['version']==23 and d['deployment']['profile']==7 for d in r['worker_evidence']['requests'])
    kafka=checked('kafka-batch-rel-time-acceptance.json',18)
    assert sum('read_committed exactly15' in c for c in kafka['checks'])==3
    assert all(any(mode in c and 'Worker23' in c for c in kafka['checks']) for mode in ['rematerialize','decision','committed'])
    browser=checked('batch-rel-time-browser.json');idle(browser['worker_evidence']['idle_workers'])
    assert browser['job']['rows']==browser['restored']['rows'] and len(browser['job']['rows'])==4
    assert len({s['process_id'] for s in browser['job']['relational_stages']})==2
    for p in browser['screenshots']:assert (ROOT/p).is_file()
    cli=checked('batch-rel-time-cli.json',3)
    assert {c['port'] for c in cli['checks']}=={8091,8101,8121}
    for c in cli['checks']:assert len(c['job']['rows'])==4 and c['job']['metrics']['input_rows']=='40'
    for name in ['shared-cte-acceptance.json','parallel-distinct-acceptance.json']:
        r=checked(name,12,status=False)
        for c in r['checks']:idle(c['idle_workers'])
    stream=checked('rel-time-acceptance.json',16)
    for c in stream['checks']:idle(c['idle_workers'])
    for layout,count in [('local',34),('whole',34),('pipeline',17),('durable',17),('durable-pipeline',17)]:checked(f'rel-time-flink-{layout}.json',count)
    local=json.loads((OUT/'local-acceptance.json').read_text());assert local['status']=='passed' and len(local['checks'])==9
    reports['local-acceptance.json']={'sha256':sha(OUT/'local-acceptance.json'),'checks':9}
    rust=(OUT/'batch-rel-time-rust.log').read_text()
    count=sum(int(n) for n in re.findall(r'test result: ok\. (\d+) passed',rust));assert count==305 and 'test result: FAILED' not in rust
    for name in ['window_journal_v11_rejects_relabels_and_reopens_shared_distinct_policy','relational_window_stages_keep_raw_ports_and_replay_final_without_inputs','relational_window_graph_rejects_invalid_virtual_fields_and_time_indexes']:assert name+' ... ok' in rust
    assert (OUT/'batch-rel-time-fmt.log').read_text()==''
    assert 'Finished' in (OUT/'batch-rel-time-clippy.log').read_text() and 'Finished' in (OUT/'batch-rel-time-build.log').read_text()
    assert 'Cluster modules passed' in (OUT/'batch-rel-time-architecture.log').read_text()
    regular=(OUT/'batch-rel-time-regular-browser.log').read_text();assert '12 passed' in regular and '40 skipped' in regular
    for name in ['acceptance','flink','kafka','browser','shared-regression','distinct-regression','stream-flink-regression','stream-regression','regular-browser','http','cli','preview']:
        assert 'Traceback (most recent call last)' not in (OUT/f'batch-rel-time-{name}.log').read_text(),name
    previous=json.loads((OUT/'rel-time-summary.json').read_text())
    allowed={'crates/lume-core/src/rel_batch.rs','crates/lume-engine/src/rel_stage.rs','crates/lume-cluster/src/client.rs','crates/lume-cluster/src/batch.rs','crates/lume-cluster/src/worker.rs','crates/lume-cluster/src/rel_time_wire.rs','crates/lume-cluster/src/rel_store.rs','crates/lume-cluster/src/batch_store.rs','crates/lume-engine/tests/relational_stages.rs'}
    for name,digest in previous['source_sha256'].items():
        if (name.endswith('.rs') or name.endswith('Cargo.toml') or name=='Cargo.lock') and name not in allowed:assert sha(ROOT/name)==digest,('unplanned source change',name)
    for name,digest in previous['frontend_sha256'].items():assert sha(ROOT/name)==digest,('frontend changed',name)
    fleet=json.loads((OUT/'batch-rel-time-preview-fleet.json').read_text());assert fleet['binary_sha256']==binary and fleet['relational_batch_windows']
    live=[]
    for kind in ['workers','coordinators']:
        assert len(fleet[kind])==(3 if kind=='workers' else 5)
        for e in fleet[kind]:
            proc=pathlib.Path('/proc')/str(e['pid'])
            assert sha(proc/'exe')==binary and os.readlink(proc/'cwd')==e['cwd']
            assert proc.joinpath('cmdline').read_bytes().split(b'\0')[:-1]==[a.encode() for a in e['argv']]
            assert proc.joinpath('stat').read_text().rsplit(')',1)[1].split()[19]==e['start_ticks']
            if kind=='workers':
                idle([api(e['port'],'/rpc/v1/info')]);assert api(e['port'],'/rpc/v23/info')=={'version':23,'relational_batch_windows':True,'profile':7,'dag_version':7,'artifact_version':7,'journal_version':11,'plan_wire_versions':[7],'checkpoint_payloads':[11],'max_partitions':32}
            else:assert all(j['state'] in ['succeeded','stopped','cancelled','failed'] for j in api(e['port'],'/api/v1/jobs')['items'])
            live.append({'port':e['port'],'pid':e['pid'],'exe_sha256':binary})
    sources=sorted((ROOT/'crates').rglob('*.rs'))+sorted((ROOT/'crates').rglob('Cargo.toml'))+sorted((ROOT/'docs').glob('*.md'))
    sources += [ROOT/p for p in ['README.md','Cargo.toml','Cargo.lock','compatibility/features.json','compatibility/batch-relational-time-cases.json','scripts/batch_relational_time_summary.py','scripts/batch_relational_time_acceptance.py','scripts/flink_batch_relational_time_acceptance.py','scripts/batch_relational_time_browser.py','scripts/kafka_batch_relational_time_cases.py','scripts/kafka_acceptance.py','web/lume-console/tests/batch-relational-time.spec.ts','examples/relational-window-stages.sql']]
    result={'at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'status':'passed_scoped_batch_relational_window_acceptance','full_p0_p7_complete':False,'binary_sha256':binary,'historical_binary_sha256':native['historical_binary_sha256'],
        'rebuild_equivalence':rebuild,'contracts':{'plan':7,'worker_admission':23,'profile':7,'artifact':7,'journal':11,'final_checkpoint':11},
        'scope':'bounded root TUMBLE/HOP/CUMULATE with relation/Join/shared CTE inputs, raw stage ports, optional parallel DISTINCT, fixed-input recomputation, unreported artifact adoption, same-Job Coordinator recovery and final commit reconciliation',
        'rust_tests':305,'native_scenarios':12,'rejected_deployments':8,'flink_batch_checks':69,'kafka_checks':18,'stream_regression_flink_checks':119,'stream_regression_scenarios':16,'batch_regression_scenarios':24,
        'browser':{'dedicated_passed':1,'regular_passed':12,'regular_skipped':40},'fmt':'passed','clippy':'passed','architecture':'passed','reports':reports,'live_previews':live,
        'source_sha256':{str(p.relative_to(ROOT)):sha(p) for p in sources},'frontend_sha256':previous['frontend_sha256'],
        'log_sha256':{p.name:sha(p) for p in sorted(OUT.glob('batch-rel-time-*.log')) if p.name!='batch-rel-time-summary.log'},
        'remaining':['stateful window sharding and multiple streaming Compute participants','window_time chaining and stateful private branches','streaming Join and shared producers','Hash/Broadcast streaming exchange','configured source idleness','HA and cross-machine storage','full P0-P7']}
    assert sha(BIN)==binary
    (OUT/'batch-rel-time-summary.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print('Scoped batch relational windows accepted: 305 Rust, 69 Flink, 12 process scenarios, 18 Kafka checks; full P0-P7 incomplete')


if __name__=='__main__':main()
