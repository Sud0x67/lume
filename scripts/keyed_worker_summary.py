#!/usr/bin/env python3
"""Bind native Worker32, guards, fixed Flink and browser evidence to one build."""
import json
from pathlib import Path
import re
import sys
from keyed_worker_acceptance import ROOT, OUT, sha, verify


def read(path): return json.loads(Path(path).read_text())


def main():
    native, guards, browser = [Path(p).resolve() for p in sys.argv[1:]]
    reports = [read(p/'summary.json') for p in [native,guards,browser]]
    binary = sha(ROOT/'target/debug/lume')
    for root,report in zip([native,guards,browser],reports):
        assert report['status']=='passed' and report['binary_sha256']==binary==sha(root/'lume')
        for process in read(root/'fleet.json'):
            assert process['sha256']==binary and process['exit_code'] in (0,-9)
            proc=Path(f"/proc/{process['pid']}")
            if proc.exists():
                assert (proc/'stat').read_text().rsplit(')',1)[1].split()[19] != process['start_ticks'], 'owned process still live'
    native_checks=read(native/'checks.json')
    assert len(native_checks)==5
    for c in native_checks:
        for key in ['job','before','after','restored']:
            if key in c and c[key]['state'] in ('succeeded','stopped'):
                verify(c[key], not c['case'].startswith('public-file'))
    guard_checks=reports[1]['checks']
    assert len(guard_checks)==4
    verify(guard_checks[0]['job'],True)
    assert guard_checks[0]['job']['metrics']['input_rows']=='0'
    assert all(i['active_tasks']==i['reserved_bytes']==0 for i in reports[1]['idle'])
    flink=read(native/'flink-summary.json')
    assert flink['status']=='passed' and flink['binary_sha256']==binary
    assert sha(flink['reference'])==flink['reference_sha256']
    for key in ['states_sha256','decisions_sha256','fixtures_sha256']:
        assert all(sha(p)==h for p,h in flink[key].items())
    br=read(browser/'browser-result.json')
    assert br['status']=='passed' and br['page_errors']==[]
    assert len(br['live']['placements'])==14 and len(br['done']['placements'])==20
    assert br['done']['state']=='stopped'
    verify(br['done'],True)
    assert all(i['active_tasks']==i['reserved_bytes']==0 for i in reports[2]['idle'])
    assert '1 passed' in (browser/'playwright.log').read_text()
    log=(OUT/'keyed-worker-rust-tests.log').read_text()
    assert 'FAILED' not in log and 'error:' not in log
    counts=[tuple(map(int,x)) for x in re.findall(r'test result: ok\. (\d+) passed; (\d+) failed; (\d+) ignored',log)]
    passed,failed,ignored=map(sum,zip(*counts))
    assert passed>=431 and failed==0 and ignored==1
    assert 'Finished' in (OUT/'keyed-worker-clippy.log').read_text()
    assert 'Cluster modules passed:' in (OUT/'keyed-worker-architecture.log').read_text()
    assert 'built in' in (OUT/'keyed-worker-ui-build.log').read_text()
    old=OUT/'lume-pre-keyed-worker'
    assert sha(old)=='4df041c180029a61e94ef98ccb21847ba500186afa15ff89bfa7cb5383f10d6b'
    sources={str(p):sha(p) for prefix in ['crates','scripts','docs'] for p in (ROOT/prefix).rglob('*') if p.is_file() and p.suffix in ['.rs','.py','.md','.toml']}
    sources.update({str(p):sha(p) for p in (ROOT/'web/lume-console/src').rglob('*') if p.is_file()})
    sources.update({str(ROOT/p):sha(ROOT/p) for p in ['Cargo.toml','Cargo.lock','compatibility/features.json','README.md','web/lume-console/tests/keyed-worker.spec.ts']})
    artifacts={str(root/name):sha(root/name) for root in [native,guards,browser] for name in ['summary.json','fleet.json']}
    artifacts.update({str(p):sha(p) for p in [native/'checks.json',native/'flink-summary.json',browser/'browser-result.json',browser/'desktop.png',browser/'mobile.png']})
    artifacts.update({str(p):sha(p) for p in OUT.glob('keyed-worker-*.log') if p.name != 'keyed-worker-summary.log'})
    report={'status':'passed','scope':'public Worker32 Plan9 partitioned SQL with explicit whole-graph recovery and P3/P5 rescale; shared local filesystem',
            'binary_sha256':binary,'native_root':str(native),'guards_root':str(guards),'browser_root':str(browser),
            'rust_passed':passed,'rust_ignored_process_fixture':ignored,'native_cases':reports[0]['cases'],
            'guard_cases':[c['case'] for c in guard_checks],'fixed_flink_checks':len(flink['checks']),
            'committed_decisions':len(flink['decisions_sha256']),'state_artifacts':len(flink['states_sha256']),
            'browser_checks':1,'public_parallel_sql_delivered':True,'automatic_restart_delivered':False,
            'durable_coordinator_delivered':False,'full_goal_complete':False,'sources_sha256':sources,
            'artifacts_sha256':artifacts,'prior_public_binary_preserved':str(old)}
    (OUT/'keyed-worker-summary.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({k:v for k,v in report.items() if k not in ['sources_sha256','artifacts_sha256']},indent=2))

if __name__=='__main__': main()
