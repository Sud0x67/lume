#!/usr/bin/env python3
"""Bind mixed Compute, durable release and regressions to this exact build."""
import datetime
import hashlib
import json
from pathlib import Path
import re
from global_change_stages_acceptance import ROOT, OUT, sha, digest, flow


def audit_report(path):
    r=json.loads(path.read_text());assert r['status']=='passed'
    assert r['full_goal_complete'] is False and r['distributed_change_stages_enabled'] is False
    assert sha(r['test_binary'])==r['test_binary_sha256']
    for p,h in r['source_sha256'].items():assert sha(ROOT/p)==h
    assert sha(r['log'])==r['log_sha256']
    for family in ['decisions_sha256','release_receipts_sha256','state_sha256']:
        for p,h in r[family].items():assert Path(p).is_relative_to(r['evidence_root']) and sha(p)==h
    for c in r['checks']:assert sha(c['scenario'])==c['scenario_sha256']
    for p in r['decisions_sha256']:
        e=json.loads(Path(p).read_text());assert hashlib.sha256(e['payload'].encode()).hexdigest()==e['sha256']
        d=json.loads(e['payload']);assert d['profile']=='sql_change_stages' and d['version']==1
        fingerprint=digest([1,'change_stages_round',digest([1,'sql_change_stages',d['spec']]),d['round']])
        for s in d['sources']:assert s['round_sha256']==fingerprint
        for s in d['stages']:assert s['round_sha256']==fingerprint and s['state']['version']==2
        output=d['stages'][-1]['output'];records=[]
        for f in output['files']:
            assert Path(f['path']).is_file() and sha(f['path'])==f['sha256']
            for line in Path(f['path']).read_text().splitlines():
                row=json.loads(line);records.append(({'+I':0,'-U':1,'+U':2,'-D':3}[row['op']],row['values']))
        assert flow(records)==output['flow']==d['stages'][-1]['state']['flows']['output']
        receipt=Path(p).parent/f"change-stage-release-{d['round']['epoch']:020}.json"
        assert str(receipt) in r['release_receipts_sha256']
        e=json.loads(receipt.read_text());assert hashlib.sha256(e['payload'].encode()).hexdigest()==e['sha256']
        release=json.loads(e['payload']);assert release['profile']=='sql_change_stages_release' and release['version']==1
        assert release['epoch']==d['round']['epoch'] and release['round_sha256']==fingerprint and release['decision_sha256']==sha(p)
    return r


def main():
    tcp_path=OUT/'mixed-stages-acceptance.json';global_path=OUT/'mixed-stages-global-acceptance.json'
    tcp=audit_report(tcp_path);glob=audit_report(global_path)
    assert tcp['rust_test_cases']==5 and len(tcp['checks'])==3
    assert len(tcp['decisions_sha256'])==12 and len(tcp['state_sha256'])==72
    assert glob['rust_test_cases']==11 and glob['scenario_count']==10
    assert len(glob['decisions_sha256'])==26 and len(glob['state_sha256'])==156
    assert all(c['independent_compute_processes'] is False for c in tcp['checks'] if 'transport' in c)
    for r,name in [(tcp,'mixed_stages_acceptance.py'),(glob,'mixed_stages_global_acceptance.py')]:assert r['script_sha256']==sha(ROOT/'scripts'/name)
    flink_path=OUT/'mixed-stages-flink-acceptance.json';flink=json.loads(flink_path.read_text())
    assert flink['status']=='passed' and flink['flink_version']=='2.0.0' and flink['reference_cases']==6 and flink['decision_mode_checks']==24
    assert {(c['decision'],c['mode']) for c in flink['checks']}=={(p,m) for p in tcp['decisions_sha256'] for m in ['streaming','batch']}
    for key in ['reference','cases','log']:assert sha(flink[key])==flink[key+'_sha256']
    for group in ['fixture_sha256','jars_sha256']:
        for p,h in flink[group].items():assert sha(p)==h
    assert sha(ROOT/'compatibility/flink-2.0-runner/src/main/java/dev/lume/Reference.java')==flink['runner_source_sha256']
    assert sha(ROOT/'compatibility/flink-2.0-runner/target/classes/dev/lume/Reference.class')==flink['runner_class_sha256']
    assert flink['script_sha256']==sha(ROOT/'scripts/mixed_stages_flink.py')
    prior_path=OUT/'mixed-stages-global-flink-acceptance.json';prior=json.loads(prior_path.read_text())
    assert prior['status']=='passed' and prior['reused_reference'] and prior['decision_mode_checks']==52
    assert {(c['decision'],c['mode']) for c in prior['checks']}=={(p,m) for p in glob['decisions_sha256'] for m in ['streaming','batch']}
    assert all(c['matched'] for c in flink['checks']+prior['checks'])
    assert sha(prior['reference'])==prior['reference_sha256'] and sha(prior['reference_report'])==prior['reference_report_sha256']
    assert prior['source_sha256']==sha(ROOT/'scripts/mixed_stages_global_flink.py')
    regressions_path=OUT/'mixed-stages-regressions.json';reg=json.loads(regressions_path.read_text())
    binary=sha(ROOT/'target/debug/lume');assert reg['status']=='passed' and reg['binary_sha256']==binary
    assert [r['name'] for r in reg['reports']]==['network','historical','native','legacy','graph']
    for r in reg['reports']:
        assert sha(r['report'])==r['report_sha256'] and sha(r['log'])==r['log_sha256'] and r['runner_binary_sha256']==binary
        assert sha(OUT/r['original'])==r['historical_sha256']
        data=json.loads(Path(r['report']).read_text());assert data['status']=='passed'
        declared=data.get('binary_sha256',data.get('main_binary_sha256'));assert declared is None or declared==binary
    rust=(OUT/'mixed-stages-rust.log').read_text();assert 'FAILED' not in rust and 'error:' not in rust
    count=sum(map(int,re.findall(r'test result: ok\. (\d+) passed',rust)));assert count==395
    clippy=(OUT/'mixed-stages-clippy.log').read_text();assert 'Finished' in clippy and 'error:' not in clippy
    assert (OUT/'mixed-stages-format.log').read_text()==''
    assert (OUT/'mixed-stages-architecture.log').read_text().count('passed:')==4
    for kind in ['main','examples']:assert 'Finished' in (OUT/f'mixed-stages-{kind}-build.log').read_text()
    files=[tcp_path,global_path,flink_path,prior_path,regressions_path]+[OUT/f'mixed-stages-{n}.log' for n in ['rust','clippy','format','architecture','main-build','examples-build']]
    report={'status':'passed','scope':'mixed Source21/RowOp28 Compute executors, real TCP chain in one process and durable cross-process release receipt; no Worker admission',
            'full_goal_complete':False,'distributed_change_stages_enabled':False,'accepted_at':datetime.datetime.now(datetime.UTC).isoformat(),
            'binary_sha256':binary,'previous_binary_sha256':sha(OUT/'lume-pre-mixed-stages'),'rust_tests':count,'compute_component_tests':5,'global_component_tests':11,
            'retained_tcp_scenarios':3,'sigkill_scenarios':10,'global_decisions':38,'release_receipts':38,'state_artifacts':228,
            'flink_decision_mode_checks':76,'legacy_regression_groups':5,'reports_sha256':{str(p):sha(p) for p in files},
            'source_sha256':{str(p.relative_to(ROOT)):sha(p) for folder in ['crates','scripts'] for p in sorted((ROOT/folder).rglob('*')) if p.suffix in ['.rs','.py']},
            'remaining':['Worker admission and independent Source driver with initial floor1','mixed input polling and prepare/release RPC lifecycle',
                         'durable deployment/control logs and recovery readiness','public SQL/Restore/Console and independent Compute process faults',
                         'state partitioning, changing external Sinks, window retractions, HA and remaining P0-P7']}
    (OUT/'mixed-stages-summary.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({k:report[k] for k in ['status','rust_tests','global_decisions','release_receipts','state_artifacts','flink_decision_mode_checks','legacy_regression_groups','binary_sha256']}))


if __name__=='__main__':main()
