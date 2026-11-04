#!/usr/bin/env python3
"""Bind actual Plan7/Worker22/CPF10/11 acceptance to source and live processes."""
import datetime,hashlib,json,pathlib,re,urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1]
OUT=ROOT/'test-results'
BIN=ROOT/'target/debug/lume'
def sha(path):return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()
def read(name):return json.loads((OUT/name).read_text())
def idle(workers):assert all(w['active_tasks']==w['reserved_bytes']==w['queued_event_bytes']==0 for w in workers)
def get(port,path):
    with urllib.request.urlopen(f'http://127.0.0.1:{port}{path}',timeout=5) as r:return json.load(r)


def main():
    binary=sha(BIN);reports={}
    def checked(name,count=None,status=True):
        path=OUT/name;r=read(name)
        if status:assert r['status']=='passed',name
        assert r['binary_sha256']==binary,name
        assert path.stat().st_mtime_ns>=BIN.stat().st_mtime_ns,('stale',name)
        if count is not None:assert len(r['checks'])==count,name
        reports[name]={'sha256':sha(path),'checks':len(r.get('checks',[]))}
        return r
    native=checked('rel-time-acceptance.json',16)
    assert native['historical_sha256']==sha(OUT/'lume-pre-rel-time')
    assert native['historical_sha256']==read('rel-time-historical-binary.json')['sha256']
    for c in native['checks']:idle(c['idle_workers'])
    assert sum(len(c.get('malformed',[])) for c in native['checks'])==7
    for c in native['checks']:
        if c['case'].startswith('window-tumble-stop-restore'):assert c['physical']['physical_windows']==24
        if c['case'].startswith('window-hop-stop-restore'):assert c['physical']['physical_windows']==127
        if c['case'].startswith('window-cumulate-stop-restore'):assert c['physical']['physical_windows']==116
        if c['case'].startswith('cpf11-'):assert c['done']['rows']==c['replayed']['rows']
    for layout,count in [('local',34),('whole',34),('pipeline',17),('durable',17),('durable-pipeline',17)]:
        r=checked(f'rel-time-flink-{layout}.json',count)
        p=r['reference_provenance'];folder=OUT/'relational-time-oracle'
        assert p['cases_sha256']==sha(ROOT/'compatibility/relational-time-cases.json')
        for key,path in [('resolved_sha256',folder/'cases.json'),('events_sha256',folder/'events.json'),('reference_sha256',folder/'reference.json'),('runner_source_sha256',ROOT/'compatibility/flink-2.0-runner/src/main/java/dev/lume/Reference.java'),('runner_class_sha256',ROOT/'compatibility/flink-2.0-runner/target/classes/dev/lume/Reference.class')]:assert p[key]==sha(path)
        for path,digest in p['jars_sha256'].items():assert sha(path)==digest
        idle(r['worker_evidence']['idle_workers'])
    kafka=checked('kafka-rel-time-acceptance.json',19)
    assert sum('exactly63' in c for c in kafka['checks'])==3
    assert any('future Source watermark' in c for c in kafka['checks'])
    browser=checked('rel-time-browser.json');idle(browser['worker_evidence']['idle_workers'])
    assert (ROOT/browser['screenshot']).is_file() and (OUT/'console-relational-time-mobile.png').is_file()
    cli=checked('rel-time-cli-examples.json',4)
    assert {c['payload_version'] for c in cli['checks']}=={10,11}
    for c in cli['checks']:
        if 'job' in c:assert len(c['job']['rows'])==4 and c['job']['metrics']['input_rows']=='40'
        else:assert c['local_rows']==4 and c['input_rows']==40
    for name,count in [('network21-acceptance.json',16),('network21-cpf9-compatibility.json',2),('network21-control-recovery.json',2),('stream-union-acceptance.json',9),('input-gate-acceptance.json',8)]:
        r=checked(name,count)
        for c in r['checks']:idle(c['idle_workers'])
    valve=checked('flink-input-gate-acceptance.json')
    assert valve['trace_count']==36 and valve['compared_progress_steps']==4128
    assert valve['probe_binary_sha256']==sha(ROOT/'target/debug/examples/input_gate_trace')
    for layout,count in [('local',46),('whole',46),('durable',23),('pipeline',23),('durable-pipeline',23)]:checked(f'flink-stream-union-{layout}-acceptance.json',count)
    checked('flink-cte-local-acceptance.json',44,status=False)
    checked('flink-shared-cte-parallel-acceptance.json',24,status=False)
    shared=checked('shared-cte-acceptance.json',12,status=False)
    for c in shared['checks']:idle(c['idle_workers'])
    local=read('local-acceptance.json');assert local['status']=='passed' and len(local['checks'])==9
    reports['local-acceptance.json']={'sha256':sha(OUT/'local-acceptance.json'),'checks':9}

    rust=(OUT/'rel-time-rust.log').read_text()
    tests=sum(int(n) for n in re.findall(r'test result: ok\. (\d+) passed',rust))
    assert tests==302 and 'test result: FAILED' not in rust
    for name in ['time_attributes_forward_by_position_and_materialize_in_explicit_expressions',
                 'relational_windows_have_a_strict_plan_and_source_compute_ownership',
                 'a_window_adapter_cannot_persist_a_watermark_beyond_the_source_vector']:
        assert name+' ... ok' in rust
    assert (OUT/'rel-time-fmt.log').read_text()==''
    assert 'Finished' in (OUT/'rel-time-clippy.log').read_text()
    assert 'Cluster modules passed' in (OUT/'rel-time-architecture.log').read_text()
    regular=(OUT/'rel-time-regular-browser.log').read_text();assert '12 passed' in regular and '39 skipped' in regular
    for name in ['rel-time-acceptance.log','rel-time-flink.log','rel-time-kafka.log','rel-time-browser.log','rel-time-network21-regression.log','rel-time-union-regression.log','rel-time-gate-regression.log','rel-time-shared-native-regression.log']:
        assert 'Traceback (most recent call last)' not in (OUT/name).read_text(),name

    previous=read('network21-summary.json')
    frozen=['Cargo.lock','crates/lume-cluster/src/protocol.rs','crates/lume-cluster/src/channel.rs',
            'crates/lume-cluster/src/multi_wire.rs','crates/lume-cluster/src/stage_handle.rs','crates/lume-sql/src/lib.rs']
    for name in frozen:assert sha(ROOT/name)==previous['source_sha256'][name],name
    fleet=read('rel-time-preview-fleet.json');assert fleet['binary_sha256']==binary and fleet['relational_time_windows']
    live=[]
    for kind in ['workers','coordinators']:
        assert len(fleet[kind])==(3 if kind=='workers' else 5)
        for e in fleet[kind]:
            proc=pathlib.Path('/proc')/str(e['pid'])
            assert sha(proc/'exe')==binary
            assert proc.joinpath('stat').read_text().rsplit(')',1)[1].split()[19]==e['start_ticks']
            assert str(proc.joinpath('cwd').resolve())==e['cwd']
            assert proc.joinpath('cmdline').read_bytes().split(b'\0')[:-1]==[a.encode() for a in e['argv']]
            if kind=='workers':
                idle([get(e['port'],'/rpc/v1/info')])
                assert get(e['port'],'/rpc/v22/info')=={'version':22,'relational_event_time':True,'plan_wire_versions':[7],'checkpoint_payloads':[10,11],'data_protocol':21}
            else:assert all(j['state'] in ['succeeded','stopped','cancelled','failed'] for j in get(e['port'],'/api/v1/jobs')['items'])
            live.append({'port':e['port'],'pid':e['pid'],'exe_sha256':binary})
    sources=[ROOT/'Cargo.toml',ROOT/'Cargo.lock',ROOT/'README.md',ROOT/'compatibility/features.json',ROOT/'compatibility/relational-time-cases.json']
    sources+=sorted((ROOT/'crates').rglob('*.rs'))+sorted((ROOT/'crates').rglob('Cargo.toml'))+sorted((ROOT/'docs').glob('*.md'))
    sources+=[ROOT/p for p in ['examples/relational-window-stream.sql','examples/relational-window-batch.sql','scripts/relational_time_summary.py','scripts/relational_time_acceptance.py','scripts/flink_relational_time_acceptance.py','scripts/kafka_acceptance.py','scripts/kafka_relational_time_cases.py','scripts/relational_time_browser.py','scripts/check_architecture.py','web/lume-console/tests/relational-time.spec.ts']]
    summary={'at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'status':'passed_scoped_relational_time_acceptance',
        'full_p0_p7_complete':False,'binary_sha256':binary,'historical_binary_sha256':native['historical_sha256'],
        'scope':'stateless streaming WITH/positional time traits and root TUMBLE/HOP/CUMULATE on local/whole/network/durable; local/whole batch root windows with shared CTE; guarded Source/global watermarks and Plan7/CPF10/11 recovery',
        'contracts':{'plan':7,'worker_admission':22,'stream_checkpoint':10,'batch_checkpoint':11,'network_data_and_barrier':21,'unchanged_sources':frozen},
        'rust_tests':tests,'native_scenarios':16,'forged_cut_cases':7,'flink_time_checks':119,'kafka_checks':19,
        'regression_flink_checks':161+44+24,'regression_network_scenarios':16+2+2,
        'browser':{'regular_passed':12,'regular_skipped':39,'dedicated_passed':1,'narrow_window_view':True},
        'fmt':'passed','clippy':'passed','architecture':'passed','reports':reports,'live_previews':live,
        'remaining':['distributed batch window root profile','window_time chaining and stateful private branches','shared streaming producer and non-deterministic reuse','streaming joins','configured source idleness','multiple stateful Compute tasks','HA and cross-machine storage','full P0-P7'],
        'source_sha256':{str(p.relative_to(ROOT)):sha(p) for p in sources},
        'frontend_sha256':{str(p.relative_to(ROOT)):sha(p) for p in sorted((ROOT/'web/lume-console/dist').rglob('*')) if p.is_file()},
        'log_sha256':{p.name:sha(p) for p in sorted(OUT.glob('rel-time-*.log')) if p.name!='rel-time-summary.log'},
    }
    assert sha(BIN)==binary
    (OUT/'rel-time-summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
    print('Scoped relational time accepted: 302 Rust, 119 new Flink checks, 16 process scenarios, 19 Kafka; full P0-P7 remains incomplete')


if __name__=='__main__':main()
