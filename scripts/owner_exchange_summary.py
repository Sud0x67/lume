#!/usr/bin/env python3
"""Audit independent Owner/data31 evidence; keep public SQL delivery false."""
import datetime
import json
from pathlib import Path
import re
from owner_exchange_acceptance import ROOT, OUT, QUERIES, sha, read, cut, physical, expected, state_files


def main():
    path=OUT/'owner-exchange-acceptance.json';fp=OUT/'owner-exchange-flink-acceptance.json'
    accepted=read(path);flink=read(fp)
    assert accepted['status']==flink['status']=='passed'
    assert accepted['full_goal_complete'] is False and accepted['public_parallel_sql_delivered'] is False
    assert len(accepted['checks'])==6 and sha(accepted['driver_path'])==accepted['driver_sha256']==sha(ROOT/'target/debug/examples/owner_exchange_process')
    assert flink['acceptance_sha256']==sha(path) and flink['driver_sha256']==accepted['driver_sha256']
    root=Path(accepted['evidence_root']); artifacts={};states={}; rounds=0;owners=0
    for check in accepted['checks']:
        case=root/check['case']; es=read(case/'events.json');assert sha(case/'events.json')==check['events_sha256']
        assert check['query'] in QUERIES
        first=check['first_processes']; assert len(first)==4 and len({p['pid'] for p in first})==4
        assert all(p['sha256']==accepted['driver_sha256'] for p in first+check['restored_owner_processes']+check['killed'])
        assert check['selected_cut']['processed']==(len(es) if check['case'].endswith('committed') else 24)
        assert sha(case/'output.jsonl')==check['output_sha256']
        log=(case/'output.jsonl').read_bytes();assert physical(log)==expected(check['query'],es)
        for attempt in case.glob('attempt-*'):
            frozen=read(attempt/'frozen.json');p=frozen['parallelism']; proof=read(attempt/'process.json')
            owner_proofs=[read(q) for q in sorted(attempt.glob('owner-*/process.json'))]
            assert len(owner_proofs)==p and len({proof['pid'],*[x['pid'] for x in owner_proofs]})==p+1
            owners+=p
            for prepared in attempt.glob('owner-*/prepared-*.json'):
                o=read(prepared); assert o['parallelism']==p and all(g['owner']==o['owner']==g['key_group']*p//8 for g in o['groups'])
                assert sum(g['state']['emitted'] for g in o['groups'])>=o['output']['count']
                assert sum(f['count'] for g in o['groups'] for f in g['routed'])>=o['received']['count']
            for done in attempt.glob('owner-*/done.json'):
                d=read(done); ch=d['channel'];assert ch['released'] and ch['pending_bytes']==0 and ch['sequence']==ch['acknowledged']
                assert ch['capacity_bytes']==2*1024*1024
        for cpath in case.glob('cut-*.json'):
            c=cut(cpath);image=c['image'];assert sum(p['sequence'] for p in image['ports'])==c['processed']
            assert image['max_parallelism']==8 and image['routing_version']==1
            assert sum(f['count'] for f in image['received'])==sum(f['count'] for f in image['filtered'])+sum(f['count'] for g in image['groups'] for f in g['routed'])
            data=log[:c['output_bytes']];import hashlib
            assert hashlib.sha256(data).hexdigest()==c['output_sha256']
            assert physical(data)==expected(check['query'],es[:c['processed']])
            states.update(state_files(image));rounds+=1
        final=cut(check['final_cut']);assert final['processed']==len(es) and final['image']['parallelism']==7 and all(p['ended'] for p in final['image']['ports'])
        for file in case.rglob('*'):
            if file.is_file() and file.suffix in ['.json','.jsonl','.log']:artifacts[str(file)]=sha(file)
    for p,h in accepted['state_artifacts_sha256'].items():assert sha(p)==h
    assert len(states)>0 and len(flink['checks'])==rounds*2 and {c['mode'] for c in flink['checks']}=={'streaming','batch'} and all(c['matched'] for c in flink['checks'])
    for field in ['reference','cases','log']:
        assert sha(flink[field])==flink[field+'_sha256'];artifacts[flink[field]]=sha(flink[field])
    for p,h in flink['fixtures_sha256'].items():assert sha(p)==h;artifacts[p]=h
    fixed=flink['reference_provenance'];runner=ROOT/'compatibility/flink-2.0-runner'
    assert sha(runner/'src/main/java/dev/lume/Reference.java')==fixed['runner_source_sha256'] and sha(runner/'target/classes/dev/lume/Reference.class')==fixed['runner_class_sha256']
    for p,h in fixed['jars_sha256'].items():assert sha(p)==h
    assert sha(ROOT/'scripts/owner_exchange_acceptance.py')==accepted['script_sha256'] and sha(ROOT/'scripts/owner_exchange_flink.py')==flink['script_sha256']
    rust=(OUT/'owner-exchange-rust.log').read_text(); count=sum(map(int,re.findall(r'test result: ok\. (\d+) passed',rust)))
    assert count==421 and 'test result: FAILED' not in rust
    names=['owner_restores_without_router_ledger_or_foreign_group_files','independent_owners_reassemble_valid_state_and_resume_group_cursors_across_rescale','missing_input_or_output_receipts_cannot_be_prepared_and_output_replay_is_atomic','ready_and_barrier_are_enqueued_to_all_owners_before_any_ack','malformed_replayed_foreign_and_misrouted_frames_leave_receiver_unchanged','stalled_owner_bounds_memory_and_abort_unblocks_producer','output_barrier_requires_transition_boundary_and_expected_epoch']
    assert all(n+' ... ok' in rust for n in names)
    for name in ['clippy','driver-build']:
        text=(OUT/f'owner-exchange-{name}.log').read_text();assert 'Finished' in text and not re.search(r'^(warning|error):',text,re.M)
    assert not (OUT/'owner-exchange-fmt.log').read_text().strip()
    assert 'Engine modules passed' in (OUT/'owner-exchange-architecture.log').read_text()
    for name in ['rust','engine-tests','channel-tests','clippy','fmt','architecture','driver-build','acceptance','flink-driver']:
        p=OUT/f'owner-exchange-{name}.log';artifacts[str(p)]=sha(p)
    artifacts[str(path)]=sha(path);artifacts[str(fp)]=sha(fp)
    previous=read(OUT/'keyed-stages-summary.json');public=read(OUT/'admission-fencing-summary.json')
    assert previous['status']==public['status']=='passed'
    assert sha(previous['driver_path'])==previous['driver_sha256']
    assert sha(OUT/'lume-pre-keyed-stages')==public['binary_sha256']
    sources={str(p.relative_to(ROOT)):sha(p) for folder in ['crates','scripts','docs'] for p in (ROOT/folder).rglob('*') if p.is_file() and p.suffix in ['.rs','.py','.toml','.md']}
    for p in ['Cargo.toml','Cargo.lock','compatibility/features.json']:sources[p]=sha(ROOT/p)
    report={'status':'passed','scope':accepted['scope'],'full_goal_complete':False,'public_parallel_sql_delivered':False,'accepted_at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'driver_sha256':accepted['driver_sha256'],'driver_path':accepted['driver_path'],'rust_tests':count,'owner_channel_tests':len(names),'owned_process_cases':6,'owner_process_instances':owners,'durable_fixture_cuts':rounds,'flink_cut_mode_checks':len(flink['checks']),'state_artifacts':len(states),'state_artifacts_sha256':states,'artifacts_sha256':artifacts,'source_sha256':sources,'previous_component_summary_sha256':sha(OUT/'keyed-stages-summary.json'),'previous_public_summary_sha256':sha(OUT/'admission-fencing-summary.json'),'previous_public_binary_sha256':public['binary_sha256'],'remaining':['public Source/Owner/output global checkpoint and root commit integration','Worker admission tickets, slots, leases, retirement and native deployment capability','persistent Job/SQL parallelism/rescale, EXPLAIN, Console and public API failure acceptance','cross-machine state, HA, advanced SQL/connectors and remaining full P0-P7 scope']}
    (OUT/'owner-exchange-summary.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({k:report[k] for k in ['status','rust_tests','owned_process_cases','owner_process_instances','durable_fixture_cuts','flink_cut_mode_checks','state_artifacts','public_parallel_sql_delivered','full_goal_complete']}),flush=True)

if __name__=='__main__':main()
