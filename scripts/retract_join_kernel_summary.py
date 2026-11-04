#!/usr/bin/env python3
"""Verify component evidence without advertising outer SQL or redeployed previews."""
import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import urllib.request

ROOT=Path(__file__).resolve().parents[1]
OUT=ROOT/'test-results'
def sha(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def read(name):return json.loads((OUT/name).read_text())

def main():
    binary=sha(ROOT/'target/debug/lume');driver=sha(ROOT/'target/debug/examples/retract_join_oracle')
    previous=read('stream-join-summary.json');assert sha(OUT/'lume-pre-retract-join')==previous['binary_sha256']
    report=read('retract-join-kernel-acceptance.json')
    assert report['status']=='passed' and report['driver_sha256']==driver and report['main_binary_sha256']==binary
    assert report['flink_prefixes']==180 and report['cross_backend_restored_prefixes']==360 and len(report['checks'])==360
    provenance=report['reference_provenance']
    folder=OUT/'retract-join-kernel-oracle';runner=ROOT/'compatibility/flink-2.0-runner'
    assert provenance['source_cases_sha256']==sha(ROOT/'compatibility/retract-join-kernel-cases.json')
    assert provenance['resolved_sha256']==sha(folder/'cases.json') and provenance['reference_sha256']==sha(folder/'reference.json')
    assert provenance['runner_source_sha256']==sha(runner/'src/main/java/dev/lume/Reference.java')
    assert provenance['runner_class_sha256']==sha(runner/'target/classes/dev/lume/Reference.class')
    for path,digest in {**provenance['jars_sha256'],**provenance['fixtures_sha256']}.items():assert sha(path)==digest
    oracle=read('retract-join-kernel-oracle/reference.json');assert oracle['flink_version']=='2.0.0' and len(oracle['results'])==180 and all(c['accepted'] for c in oracle['results'])
    assert {c['initial_backend'] for c in report['checks']}=={'Memory','Disk'}
    assert len({(c['id'],c['prefix'],c['initial_backend']) for c in report['checks']})==360
    assert all(c['snapshot']['version']==1 and c['snapshot']['live_output']==len(c['rows']) and c['snapshot']['counts']==c['counts'] for c in report['checks'])
    failed_values=read('retract-join-kernel-oracle/values-reference.json')
    assert len(failed_values['results'])==180
    original_errors=[c for c in failed_values['results'] if not c['accepted']]
    assert {c['id'] for c in original_errors}=={'full-1','full-19','full-residual-1','full-residual-19'}
    assert all('PruneEmptyJoin' in c['error'] for c in original_errors)

    regression=read('retract-join-kernel-inner-regression.json')
    assert regression['status']=='passed' and regression['binary_sha256']==binary and len(regression['checks'])==15
    for c in regression['checks']:
        assert all(w['active_tasks']==w['reserved_bytes']==w['queued_event_bytes']==0 for w in c['idle_workers'])
    assert regression['checks'][0]['physical']['rows']==1800 and len(regression['checks'][0]['rejected'])==11
    assert sha(OUT/'stream-join-acceptance.json')==previous['reports']['stream-join-acceptance.json']['sha256']
    rust=(OUT/'retract-join-kernel-rust.log').read_text()
    assert sum(map(int,re.findall(r'test result: ok\. (\d+) passed',rust)))==321 and 'test result: FAILED' not in rust
    assert '10 passed; 0 failed' in (OUT/'retract-join-kernel-unit.log').read_text()
    assert (OUT/'retract-join-kernel-fmt.log').read_text()==''
    for name in ['clippy','build','main-build']:assert 'Finished' in (OUT/f'retract-join-kernel-{name}.log').read_text()
    assert (OUT/'retract-join-kernel-architecture.log').read_text().count('passed')==4
    for name in ['acceptance','inner-regression','rust','unit','clippy']:
        assert 'Traceback (most recent call last)' not in (OUT/f'retract-join-kernel-{name}.log').read_text()

    changed={'crates/lume-core/src/lib.rs','crates/lume-engine/src/lib.rs','crates/lume-engine/src/stream_join.rs'}
    for name,digest in previous['source_sha256'].items():
        if (name.endswith('.rs') or name.endswith('Cargo.toml') or name=='Cargo.lock') and name not in changed:
            assert sha(ROOT/name)==digest,('unplanned production change',name)
    for name,digest in previous['frontend_sha256'].items():assert sha(ROOT/name)==digest
    # Existing previews intentionally continue to run the last accepted SQL engine.
    # This component stage has no new plan, Worker capability or public SQL route.
    fleet=read('stream-join-preview-fleet.json');assert fleet['binary_sha256']==previous['binary_sha256']
    live=[]
    for group in ['workers','coordinators']:
        for entry in fleet[group]:
            proc=Path('/proc')/str(entry['pid']);assert sha(proc/'exe')==fleet['binary_sha256']
            assert os.readlink(proc/'cwd')==entry['cwd']
            assert (proc/'cmdline').read_bytes().split(b'\0')[:-1]==[a.encode() for a in entry['argv']]
            assert (proc/'stat').read_text().rsplit(')',1)[1].split()[19]==entry['start_ticks']
            path='/rpc/v1/info' if group=='workers' else '/api/v1/jobs'
            with urllib.request.urlopen(f"http://127.0.0.1:{entry['port']}{path}",timeout=5) as response:value=json.load(response)
            if group=='workers':assert value['active_tasks']==value['reserved_bytes']==value['queued_event_bytes']==0
            else:assert all(j['state'] in ['succeeded','stopped','cancelled','failed'] for j in value['items'])
            live.append({'port':entry['port'],'pid':entry['pid'],'binary_sha256':fleet['binary_sha256']})
    paths=sorted((ROOT/'crates').rglob('*.rs'))+sorted((ROOT/'crates').rglob('Cargo.toml'))+sorted((ROOT/'docs').glob('*.md'))
    paths += [ROOT/p for p in ['Cargo.toml','Cargo.lock','README.md','compatibility/features.json','compatibility/retract-join-kernel-cases.json','scripts/retract_join_kernel_acceptance.py','scripts/retract_join_kernel_summary.py','scripts/check_architecture.py']]
    result={'at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'status':'passed_scoped_retractable_join_kernel_acceptance',
        'full_p0_p7_complete':False,'outer_sql_available':False,'binary_sha256':binary,'driver_sha256':driver,'previous_binary_sha256':previous['binary_sha256'],
        'rust_tests':321,'kernel_tests':10,'actual_flink_prefix_relations':180,'cross_backend_restored_prefixes':360,'existing_inner_join_process_regressions':15,
        'scope':'binary paged INNER/LEFT/RIGHT/FULL/CROSS state kernel; checked association transitions, multiplicity, NULL-extension retractions, nested changelog input and independent immutable snapshots',
        'fmt':'passed','clippy':'passed','architecture':'passed',
        'reference_fixture_note':'VALUES/constant-empty FULL Join triggers fixed Flink PruneEmptyJoin type errors in four prefixes. All 180 prefixes were rerun from exact nullable JSON input rows; no empty-input cases excluded.',
        'reports':{n:sha(OUT/n) for n in ['retract-join-kernel-acceptance.json','retract-join-kernel-inner-regression.json','stream-join-summary.json','retract-join-kernel-oracle/values-reference.json','retract-join-kernel-oracle/values-provenance.json']},
        'source_sha256':{str(p.relative_to(ROOT)):sha(p) for p in paths},'frontend_sha256':previous['frontend_sha256'],
        'logs_sha256':{p.name:sha(p) for p in sorted(OUT.glob('retract-join-kernel-*.log')) if p.name!='retract-join-kernel-summary.log'},
        'existing_sql_previews':{'binary_sha256':fleet['binary_sha256'],'component_build_deployed':False,'processes':live},
        'remaining':['SQL planning and RowOp relation ports','root aggregate retractions including MIN/MAX/DISTINCT','new Plan/Worker/CPF capability with task-wide cuts','process fault, Kafka and Console acceptance for outer Join','TTL/time bounds and state partitioning','full P0-P7']}
    assert sha(ROOT/'target/debug/lume')==binary and sha(ROOT/'target/debug/examples/retract_join_oracle')==driver
    (OUT/'retract-join-kernel-summary.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print('Retractable Join kernel accepted: 321 Rust tests, 180 Flink prefix relations, 360 restored prefixes and 15 existing Join process regressions. Outer SQL integration remains pending.')

if __name__=='__main__':main()
