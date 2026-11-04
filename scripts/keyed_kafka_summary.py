#!/usr/bin/env python3
"""Bind released Kafka cuts, genuine process runs, browser, oracle and source."""
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
from keyed_worker_acceptance import ROOT,OUT,sha
from keyed_kafka_acceptance import verify_job
from keyed_kafka_interop import OLD
from kafka_acceptance import IMAGE


def read(path):return json.loads(Path(path).read_text())


def main():
    native,browser,interop=[Path(p).resolve() for p in sys.argv[1:]]
    roots=[native,browser,interop]
    reports=[read(r/'summary.json') for r in roots]
    binary=sha(ROOT/'target/debug/lume')
    producer=sha(ROOT/'target/debug/examples/kafka_fixture')
    auditor=sha(ROOT/'target/debug/examples/keyed_cut_audit')
    assert all(r['status']=='passed' and r['binary_sha256']==binary for r in reports)
    assert reports[0]['global_cut_version']==2 and reports[0]['raw_protocol']==33
    assert len(reports[0]['cases'])==5
    for root,report in zip(roots,reports):
        assert sha(root/'lume')==binary
        for p in read(root/'fleet.json'):
            expected=OLD if root==interop and p['argv'][1]=='worker' else binary
            assert p['sha256']==expected and p['exit_code'] in (0,-9)
            assert sha(p['argv'][0])==expected
            proc=Path(f"/proc/{p['pid']}")
            if proc.exists():assert (proc/'stat').read_text().rsplit(')',1)[1].split()[19]!=p['start_ticks'],'owned process still live'
        assert all(w['active_tasks']==w['admitted_tasks']==w['reserved_bytes']==0 for w in report['idle'])
        if root!=interop:
            assert report['producer_sha256']==producer==sha(root/'kafka-fixture')
            broker=read(root/'broker.json');retired=read(root/'broker-retired.json')
            assert broker['Config']['Image']==IMAGE
            assert broker['Config']['Labels']['lume.acceptance']==retired['label']
            assert broker['Id']==retired['id'] and retired['removed']
    assert reports[2]['legacy_worker_sha256']==OLD
    assert reports[2]['rejection']['code']=='UnsupportedFeature'
    assert 'keyed_stages' in (native/'example-explain.log').read_text()
    ledger=read(native/'producer-ledger.json')
    checks=read(native/'checks.json')
    assert len(checks)==5
    for case in checks:
        for key in ['job','before','after','offset_only']:
            if key in case and case[key]['state'] in ['stopped','succeeded']:
                verify_job(case[key],ledger)
    br=read(browser/'browser-result.json')
    assert br['status']=='passed' and br['page_errors']==[]
    assert len(br['live']['placements'])==14 and len(br['done']['placements'])==20
    assert br['done']['metrics']['input_rows']=='20'
    verify_job(br['done'],read(browser/'producer-ledger.json'))
    assert (browser/'reboot.json.done').is_file() and '1 passed' in (browser/'playwright.log').read_text()
    witnesses=read(native/'witnesses/summary.json')
    assert witnesses['status']=='passed' and witnesses['auditor_sha256']==auditor==sha(native/'witnesses/keyed-cut-audit')
    assert len(witnesses['cases'])==reports[0]['witness_cases']==7
    for case in witnesses['cases']:
        assert sha(case['path'])==case['sha256']
        if case['case']=='genuine-v2':assert case['audit']['runtime_accepted']
        elif case['case']=='legacy-v1-read-only':
            assert case['audit']['metadata_accepted'] and not case['audit']['runtime_accepted']
            assert case['api_rejection']['code']=='UnsupportedFeature'
        else:
            assert not case['audit']['metadata_accepted']
            assert case['api_rejection']['code']=='Validation'
    flink=read(native/'flink-summary.json')
    assert flink['status']=='passed' and flink['binary_sha256']==binary
    assert sha(flink['reference'])==flink['reference_sha256']
    for key in ['states_sha256','decisions_sha256','fixtures_sha256']:
        assert all(sha(p)==h for p,h in flink[key].items())
    outputs={}
    releases={}
    for path in flink['decisions_sha256']:
        audited=json.loads(subprocess.check_output([str(native/'witnesses/keyed-cut-audit'),path],text=True))
        assert audited['metadata_accepted'] and audited['runtime_accepted'] and audited['version']==2
        d=json.loads(read(path)['payload'])
        for p in d['prepared']:
            for f in (p['state'].get('stage',{}).get('output') or {}).get('files',[]):
                assert sha(f['path'])==f['sha256']
                outputs[f['path']]=f['sha256']
        release=Path(path).with_name(f"keyed-sql-release-{d['round']['epoch']:020}.json")
        envelope=read(release)
        assert hashlib.sha256(envelope['payload'].encode()).hexdigest()==envelope['sha256']
        receipt=json.loads(envelope['payload'])
        assert receipt['version']==1 and receipt['profile']=='sql_keyed_change_stages_release'
        assert receipt['epoch']==d['round']['epoch'] and receipt['decision_sha256']==sha(path)
        assert receipt['round_sha256']==d['prepared'][0]['round_sha256']
        releases[str(release)]=sha(release)
    rust=(OUT/'keyed-kafka-rust-v2.log').read_text()
    assert 'FAILED' not in rust and 'error:' not in rust
    counts=[tuple(map(int,x)) for x in re.findall(r'test result: ok\. (\d+) passed; (\d+) failed; (\d+) ignored',rust)]
    passed,failed,ignored=map(sum,zip(*counts));assert passed>=441 and failed==0 and ignored==1
    assert 'Finished' in (OUT/'keyed-kafka-build-v2.log').read_text()
    assert 'Finished' in (OUT/'keyed-kafka-clippy-v2.log').read_text()
    assert 'Cluster modules passed:' in (OUT/'keyed-kafka-architecture-v2.log').read_text()
    assert sha(OUT/'lume-pre-keyed-kafka')==OLD
    sources={str(p):sha(p) for base in ['crates','scripts','docs','examples','web/lume-console/src','web/lume-console/tests']
             for p in (ROOT/base).rglob('*') if p.is_file() and p.suffix in ['.rs','.py','.md','.toml','.ts','.tsx','.css','.sql']}
    sources.update({str(ROOT/p):sha(ROOT/p) for p in ['Cargo.toml','Cargo.lock','rust-toolchain.toml','README.md','compatibility/features.json','web/lume-console/package.json','web/lume-console/package-lock.json']})
    archive=native/'source-snapshot'
    for source,digest in sources.items():
        target=archive/Path(source).relative_to(ROOT)
        target.parent.mkdir(parents=True,exist_ok=True)
        if not target.exists():shutil.copyfile(source,target)
        assert sha(target)==digest,'source archive changed'
    artifacts={str(p):sha(p) for r in roots for p in r.rglob('*.json')
               if p.name in ['summary.json','fleet.json','checks.json','browser-result.json','broker.json','broker-retired.json','producer-ledger.json','reboot.json','reboot.json.done','flink-summary.json'] or p.name.startswith('produced-')}
    artifacts.update({str(p):sha(p) for p in OUT.glob('keyed-kafka-*-v2*.log')})
    artifacts.update({str(browser/name):sha(browser/name) for name in ['offsets.png','desktop.png','mobile.png','playwright.log','recon.txt','recon.png']})
    artifacts[str(native/'example-explain.log')]=sha(native/'example-explain.log')
    artifacts.update(outputs)
    artifacts.update(releases)
    report={'status':'passed','scope':'Worker32 Plan9 Kafka raw33, global v2 host Source witnesses, bounded and unbounded recovery; shared local filesystem',
            'binary_sha256':binary,'producer_sha256':producer,'auditor_sha256':auditor,'native_root':str(native),'browser_root':str(browser),'interop_root':str(interop),
            'rust_passed':passed,'rust_ignored_process_fixture':ignored,'native_cases':reports[0]['cases'],'witness_cases':len(witnesses['cases']),
            'historical_worker_cases':len(reports[2]['cases']),'browser_cases':1,'committed_decisions':len(flink['decisions_sha256']),
            'state_artifacts':len(flink['states_sha256']),'fixed_flink_checks':len(flink['checks']),'global_cut_version':2,'raw_protocol':33,
            'output_artifacts':len(outputs),
            'full_goal_complete':False,'source_archive_root':str(archive),'sources_sha256':sources,'artifacts_sha256':artifacts}
    (OUT/'keyed-kafka-summary.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({k:v for k,v in report.items() if k not in ['sources_sha256','artifacts_sha256']},indent=2))

if __name__=='__main__':main()
