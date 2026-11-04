#!/usr/bin/env python3
"""Audit global partitioned SQL evidence without claiming Worker integration."""
import datetime
import hashlib
import json
from pathlib import Path
import re
from keyed_sql_acceptance import ROOT, OUT, A, B, PHASES, sha, read, decision, output, sources, states, expected, physical


def digest(value):return hashlib.sha256(json.dumps(value,separators=(',',':'),ensure_ascii=False).encode()).hexdigest()

def main():
    ap=OUT/'keyed-sql-acceptance.json';fp=OUT/'keyed-sql-flink-acceptance.json';a=read(ap);f=read(fp)
    assert a['status']==f['status']=='passed' and not a['full_goal_complete'] and not a['public_parallel_sql_delivered']
    assert len(a['checks'])==10 and {c['case'] for c in a['checks']}=={f'{b}-{p}' for b in ['memory','disk'] for p in PHASES}
    assert sha(a['driver_path'])==a['driver_sha256']==f['driver_sha256'] and sha(ap)==f['acceptance_sha256']
    root=Path(a['evidence_root']);artifacts={str(ap):sha(ap),str(fp):sha(fp)};state_files={};decisions={}
    for c in a['checks']:
        case=root/c['case'];assert c['killed']['pid']==c['gate']['pid'] and c['killed']['exe_sha256']==a['driver_sha256'] and c['killed']['cmdline'][0]==a['driver_path']
        assert c['gate']['phase']==c['phase'] and c['killed']['start_ticks']>0
        assert bool(c['discarded_working'])==c['case'].startswith('disk-')
        assert all(not Path(p).exists() for p in c['discarded_working'])
        selected=decision(c['selected']);assert sha(c['selected'])==c['selected_sha256']
        assert selected['round']['epoch']==(1 if c['phase'] in ['inflight','prepared'] else 3 if c['phase']=='final' else 2)
        for path in sorted((case/'lineage').glob('keyed-sql-[0-9]*.json')):
            d=decision(path);epoch=d['round']['epoch'];p=d['round']['parallelism'];assert path.name==f'keyed-sql-{epoch:020}.json'
            assert d['spec']['groups']==8 and d['spec']['config']['parallelism']==3
            round_sha=digest([1,'sql_keyed_change_round',digest([1,'sql_keyed_change_stages',d['spec']]),d['round']])
            assert len(d['prepared'])==2+3*(1+p)
            assert len({v['attempt_id'] for v in d['round']['participants']})==len(d['prepared'])
            hosts={};owners={};ss=sources(d);assert len(ss)==2
            for i,prep in enumerate(d['prepared']):
                assert prep['round_sha256']==round_sha and prep['participant']==d['round']['participants'][i] and prep['participant']['task_id']==i
                kind,body=next(iter(prep['state'].items()))
                if kind=='source':
                    assert body['port']==i;cut=body['cut'];assert cut['state']['offset']==cut['delivered'] and cut['max_event'] is None and cut['watermark'] is None
                    name='a' if i==0 else 'b';data=''.join(json.dumps({'k':k,'v':v},separators=(',',':'))+'\n' for k,v in (A if i==0 else B)).encode()
                    assert c['original_inputs_sha256'][str(case/f'{name}.json')]==hashlib.sha256(data).hexdigest()
                    for ref in cut['state']['files']:assert ref['sha256']==hashlib.sha256(data).hexdigest() and ref['size']==len(data)
                elif kind=='stage':hosts[body['stage']]=body
                elif kind=='owner':owners[body['stage'],body['state']['owner']]=body['state']
                else:raise AssertionError(kind)
            assert set(hosts)=={0,1,2} and len(owners)==3*p
            for stage,host in hosts.items():
                router,merge=host['router'],host['merge'];assert router['parallelism']==merge['parallelism']==p
                assert sum(v['count'] for v in router['received'])==sum(v['count'] for v in router['filtered'])+sum(v['count'] for g in router['dispatched'] for v in g['inputs'])
                groups={}
                for owner in range(p):
                    o=owners[stage,owner];assert o['received']==router['sent'][owner] and o['output']==merge['received'][owner]
                    assert o['logical_eof']==[port['ended'] for port in router['ports']]
                    for g in o['groups']:
                        assert g['key_group'] not in groups;groups[g['key_group']]=g
                        assert int(merge['positions'].get(str(g['key_group']),0))==g['state']['emitted']
                assert {g['group']:g['inputs'] for g in router['dispatched']}=={group:g['routed'] for group,g in groups.items()}
                assert sum(g['state']['emitted'] for g in groups.values())==merge['output']['count']
                assert (host['output'] is not None)==(stage==2)
            assert hosts[0]['merge']['output']==hosts[1]['router']['received'][0]
            assert hosts[1]['merge']['output']==hosts[2]['router']['received'][0]
            for raw,stage,port in [(0,0,0),(1,1,1)]:
                logical=hosts[stage]['router']['ports'][port];assert logical['sequence']==ss[raw]['delivered'] and logical['ended']==ss[raw]['ended']
            out=output(d);assert out['flow']==hosts[2]['merge']['output']
            actual=physical(b''.join(Path(v['path']).read_bytes() for v in out['files']));assert actual==expected(A[:ss[0]['delivered']],B[:ss[1]['delivered']])
            for v in out['files']:assert sha(v['path'])==v['sha256']
            state_files.update(states(d));decisions[str(path)]=sha(path)
            # Every decided epoch in a completed case must have its exact release.
            release=read(case/'lineage'/f'keyed-sql-release-{epoch:020}.json');assert release['version']==1 and release['profile']=='sql_keyed_change_stages_manifest'
            payload=json.loads(release['payload']);assert hashlib.sha256(release['payload'].encode()).hexdigest()==release['sha256'];assert payload['version']==1 and payload['profile']=='sql_keyed_change_stages_release' and payload['epoch']==epoch and payload['round_sha256']==round_sha and payload['decision_sha256']==sha(path)
        final=decision(c['result']['selected']);assert final['round']['kind']=='final' and all(s['ended'] for s in sources(final))
        assert c['result']['parallelism']==5 and c['terminal_result']['parallelism']==7
        assert c['terminal_result']['selected']==c['result']['selected'] and c['terminal_result']['rows']==c['result']['rows']
        assert all(not (case/f'{n}.json').exists() for n in ['a','b'])
        for v in case.rglob('*'):
            if v.is_file() and v.suffix in ['.json','.log']:artifacts[str(v)]=sha(v)
    assert decisions==a['decisions_sha256'] and len(decisions)==34 and len(state_files)==590
    assert all(sha(p)==h for p,h in a['state_artifacts_sha256'].items())
    assert len(f['checks'])==68 and all(v['matched'] for v in f['checks']) and {v['mode'] for v in f['checks']}=={'batch','streaming'}
    for name in ['reference','cases','log']:assert sha(f[name])==f[name+'_sha256'];artifacts[f[name]]=sha(f[name])
    for p,h in f['fixtures_sha256'].items():assert sha(p)==h;artifacts[p]=h
    fixed=f['reference_provenance'];runner=ROOT/'compatibility/flink-2.0-runner'
    assert sha(runner/'src/main/java/dev/lume/Reference.java')==fixed['runner_source_sha256'] and sha(runner/'target/classes/dev/lume/Reference.class')==fixed['runner_class_sha256']
    assert all(sha(p)==h for p,h in fixed['jars_sha256'].items())
    assert sha(ROOT/'scripts/keyed_sql_acceptance.py')==a['script_sha256'] and sha(ROOT/'scripts/keyed_sql_flink.py')==f['script_sha256']
    rust=(OUT/'keyed-sql-rust.log').read_text();count=sum(map(int,re.findall(r'test result: ok\. (\d+) passed',rust)));assert count==425 and 'test result: FAILED' not in rust
    tests=['kafka_partition_progress_cannot_be_hidden_by_total_progress','real_sources_three_stages_and_all_owner_preparations_commit_restore_and_rescale','stale_missing_wrong_owner_and_mismatched_receipts_never_publish_or_release','failed_global_callbacks_never_release_and_reopening_reconciles_exact_output_once'];assert all(n+' ... ok' in rust for n in tests)
    assert 'owned_keyed_sql_process_fixture ... ignored' in rust
    assert not (OUT/'keyed-sql-fmt.log').read_text().strip()
    assert 'Engine modules passed' in (OUT/'keyed-sql-architecture.log').read_text()
    assert 'Finished' in (OUT/'keyed-sql-clippy.log').read_text() and not re.search(r'^(error|warning):',(OUT/'keyed-sql-clippy.log').read_text(),re.M)
    for name in ['rust','tests','fmt','architecture','clippy','driver-build','acceptance','flink-driver']:p=OUT/f'keyed-sql-{name}.log';artifacts[str(p)]=sha(p)
    previous=read(OUT/'owner-exchange-summary.json');assert previous['status']=='passed' and sha(previous['driver_path'])==previous['driver_sha256']
    public=read(OUT/'admission-fencing-summary.json');assert sha(ROOT/'target/debug/lume')==public['binary_sha256']
    source={str(p.relative_to(ROOT)):sha(p) for folder in ['crates','scripts','docs'] for p in (ROOT/folder).rglob('*') if p.is_file() and p.suffix in ['.rs','.py','.toml','.md']}
    for p in ['Cargo.toml','Cargo.lock','compatibility/features.json']:source[p]=sha(ROOT/p)
    report={'status':'passed','accepted_at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'scope':a['scope'],'orchestration':'local_serial','full_goal_complete':False,'public_parallel_sql_delivered':False,'driver_path':a['driver_path'],'driver_sha256':a['driver_sha256'],'rust_tests':count,'keyed_sql_tests':4,'owned_process_cases':10,'global_decisions':len(decisions),'state_artifacts':len(state_files),'flink_cut_mode_checks':68,'state_artifacts_sha256':state_files,'decisions_sha256':decisions,'artifacts_sha256':artifacts,'source_sha256':source,'previous_owner_exchange_summary_sha256':sha(OUT/'owner-exchange-summary.json'),'previous_public_binary_sha256':public['binary_sha256'],'remaining':['compose actual Source21, stage hosts and Owner31 with propagating multi-stage aligned cuts','Worker admission/deployment, budgets, leases/retirement, native global release and durable Job/SQL integration','public API SQL parallelism/rescale, EXPLAIN, Console and real distributed failure acceptance','live Kafka on this profile, remote state/HA, advanced SQL/connectors and full P0-P7 scope']}
    (OUT/'keyed-sql-summary.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps({k:report[k] for k in ['status','rust_tests','keyed_sql_tests','owned_process_cases','global_decisions','state_artifacts','flink_cut_mode_checks','public_parallel_sql_delivered','full_goal_complete']}),flush=True)

if __name__=='__main__':main()
