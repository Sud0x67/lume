#!/usr/bin/env python3
"""Audit exact build, process exit, SQL/control identities and cut evidence."""
import json
from pathlib import Path
import re
import shutil
import sys
from keyed_worker_acceptance import ROOT,OUT,sha,verify
from durable_keyed_acceptance import journal

OLD='b9bee7c774888e7ad39b8e1e5db6fa14cd078ac5e86e1aaf5b6f411d67d9a21a'
def read(p):return json.loads(Path(p).read_text())

def main():
    native,faults,browser,interop=[Path(p).resolve() for p in sys.argv[1:]]
    roots=[native,faults,browser,interop]
    reports=[read(r/'summary.json') for r in roots]
    binary=sha(ROOT/'target/debug/lume')
    assert all(r['status']=='passed' and r['binary_sha256']==binary for r in reports)
    manifests=[]
    for root in roots:
        for manifest in root.rglob('fleet.json'):
            manifests.append(manifest)
            for p in read(manifest):
                expected=OLD if root==interop and p['argv'][1]=='worker' else binary
                assert p['sha256']==expected and p['exit_code'] in (0,-9)
                assert sha(p['argv'][0])==expected
                proc=Path(f"/proc/{p['pid']}")
                if proc.exists():assert (proc/'stat').read_text().rsplit(')',1)[1].split()[19]!=p['start_ticks'],'owned process remains live'
    assert len(reports[0]['cases'])==4 and len(reports[1]['cases'])==5
    for c in read(native/'checks.json'):
        for key in ['before','after']:
            if key in c and c[key]['state'] in ['stopped','succeeded']:verify(c[key],True)
    assert all(w['active_tasks']==w['reserved_bytes']==0 for w in reports[0]['idle'])
    fc=read(faults/'checks.json')
    assert len(fc)==5 and {c['case'] for c in fc}=={'sql-transaction','savepoint-decision','stop-decision','cancel-intent','first-release'}
    for c in fc:
        job=c['job']
        if job['state']!='cancelled':verify(job,True)
        if c['case']=='first-release':assert job['metrics']['input_rows']==job['metrics']['output_rows']=='0'
        assert all(w['active_tasks']==w['reserved_bytes']==0 for w in c['idle'])
        assert sha(faults/c['case']/'gate-observed.json')==c['gate_sha256']
    for root in [native,*[faults/c['case'] for c in fc],interop,browser]:
        for path in (root/'data/checkpoints').glob('*/durable-job.json'):
            journal(root/'data',path.parent.name)
    br=read(browser/'browser-result.json')
    assert br['status']=='passed' and br['page_errors']==[]
    assert len(br['live']['placements'])==14 and len(br['done']['placements'])==20
    verify(br['done'],True)
    assert (browser/'reboot.json.done').is_file() and '1 passed' in (browser/'playwright.log').read_text()
    assert all(w['active_tasks']==w['reserved_bytes']==0 for w in reports[2]['idle'])
    assert reports[3]['historical_worker_sha256']==OLD and not reports[3]['final']['placements']
    verify(reports[3]['done'])
    flink=read(native/'flink-summary.json')
    assert flink['status']=='passed' and flink['binary_sha256']==binary
    assert sha(flink['reference'])==flink['reference_sha256']
    for key in ['states_sha256','decisions_sha256','fixtures_sha256']:
        assert all(sha(p)==h for p,h in flink[key].items())
    rust=(OUT/'durable-keyed-rust-tests.log').read_text()
    assert 'FAILED' not in rust and 'error:' not in rust
    counts=[tuple(map(int,x)) for x in re.findall(r'test result: ok\. (\d+) passed; (\d+) failed; (\d+) ignored',rust)]
    passed,failed,ignored=map(sum,zip(*counts));assert passed>=437 and failed==0 and ignored==1
    assert 'Finished' in (OUT/'durable-keyed-clippy.log').read_text()
    assert 'Cluster modules passed:' in (OUT/'durable-keyed-architecture.log').read_text()
    assert sha(OUT/'lume-pre-durable-keyed')==OLD
    sources={str(p):sha(p) for base in ['crates','scripts','docs','web/lume-console/src','web/lume-console/tests'] for p in (ROOT/base).rglob('*') if p.is_file() and p.suffix in ['.rs','.py','.md','.toml','.ts','.tsx','.css']}
    sources.update({str(ROOT/p):sha(ROOT/p) for p in ['Cargo.toml','Cargo.lock','README.md','compatibility/features.json']})
    archive=native/'source-snapshot'
    for source,digest in sources.items():
        target=archive/Path(source).relative_to(ROOT)
        target.parent.mkdir(parents=True,exist_ok=True)
        if not target.exists():shutil.copyfile(source,target)
        assert sha(target)==digest,'source archive changed'
    artifacts={str(p):sha(p) for r in roots for p in r.rglob('*.json') if p.name in ['summary.json','fleet.json','checks.json','gate-observed.json','browser-result.json','checks-resume.json','reboot.json','reboot.json.done','flink-summary.json']}
    artifacts.update({str(p):sha(p) for p in OUT.glob('durable-keyed-*.log') if p.name!='durable-keyed-summary.log'})
    artifacts.update({str(browser/name):sha(browser/name) for name in ['desktop.png','mobile.png','playwright.log']})
    report={'status':'passed','scope':'durable optional Worker32 Plan9 keyed SQL; same Job, native SQL/control receipts, bounded restart and explicit rescale; shared local filesystem',
            'binary_sha256':binary,'native_root':str(native),'faults_root':str(faults),'browser_root':str(browser),'interop_root':str(interop),
            'rust_passed':passed,'rust_ignored_process_fixture':ignored,'native_cases':reports[0]['cases'],'fsynced_fault_cases':reports[1]['cases'],
            'historical_worker_cases':1,'browser_cases':1,'committed_decisions':len(flink['decisions_sha256']),'state_artifacts':len(flink['states_sha256']),
            'fixed_flink_checks':len(flink['checks']),'same_job_recovery_delivered':True,'automatic_restart_delivered':True,
            'full_goal_complete':False,'source_archive_root':str(archive),'sources_sha256':sources,'artifacts_sha256':artifacts}
    (OUT/'durable-keyed-summary.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({k:v for k,v in report.items() if k not in ['sources_sha256','artifacts_sha256']},indent=2))

if __name__=='__main__':main()
