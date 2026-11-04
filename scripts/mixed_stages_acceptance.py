#!/usr/bin/env python3
"""Retain and independently audit actual TCP mixed-input Compute chains."""
import collections
import datetime
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
from global_change_stages_acceptance import ROOT, OUT, sha, digest, flow


def main():
    cargo=shutil.which('cargo') or str(Path.home()/'.cargo/bin/cargo')
    built=subprocess.run([cargo,'test','-p','lume-cluster','--lib','--no-run','--locked','--message-format=json'],cwd=ROOT,capture_output=True,text=True,check=True)
    (OUT/'mixed-stages-test-build.log').write_text(built.stdout+built.stderr)
    artifacts=[json.loads(line) for line in built.stdout.splitlines() if line.startswith('{')]
    binary=Path(next(a['executable'] for a in artifacts if a.get('reason')=='compiler-artifact' and a['target']['name']=='lume_cluster' and a.get('executable')))
    binary_sha=sha(binary)
    root=Path(tempfile.mkdtemp(prefix='mixed-stages-tcp-',dir=OUT)).resolve()
    log=OUT/'mixed-stages-retained-tests.log'
    with log.open('w') as output:
        subprocess.run([str(binary),'stage_compute_tests','--nocapture','--test-threads=1'],cwd=ROOT,env={**os.environ,'LUME_MIXED_STAGES_EVIDENCE_ROOT':str(root)},stdout=output,stderr=output,check=True)
    assert '8 passed; 0 failed' in log.read_text() and sha(binary)==binary_sha
    scenarios=list(sorted(root.rglob('tcp-scenario.json')))+list(sorted(root.rglob('zero-stop-scenario.json')))
    assert len(scenarios)==3
    checks=[];decisions={};states={};receipts={}
    for path in scenarios:
        scenario=json.loads(path.read_text());assert scenario['status']=='passed'
        scope=path.parent/'lineage'
        if path.name=='tcp-scenario.json':
            assert scenario['transport']=='real_tcp' and scenario['independent_compute_processes'] is False
            assert scenario['stages']==3 and scenario['source_inputs']==2 and scenario['source_rows']==6
            assert len(scenario['channels'])==4 and all(c['released'] and c['pending_bytes']==0 for c in scenario['channels'])
        else:
            assert scenario['source_rows']==0 and scenario['stop_before_ready_release']
        previous=None
        for p in sorted(scope.glob('change-stages-[0-9]*.json')):
            envelope=json.loads(p.read_text());assert envelope['version']==1 and envelope['profile']=='sql_change_stages_manifest'
            assert hashlib.sha256(envelope['payload'].encode()).hexdigest()==envelope['sha256']
            d=json.loads(envelope['payload']);assert d['version']==1 and d['profile']=='sql_change_stages'
            assert d['round']['epoch']==(previous['round']['epoch']+1 if previous else 1)
            assert p.name==f"change-stages-{d['round']['epoch']:020}.json"
            fingerprint=digest([1,'change_stages_round',digest([1,'sql_change_stages',d['spec']]),d['round']])
            assert [s['task_id'] for s in d['round']['participants']]==list(range(5))
            assert len(d['sources'])==2 and len(d['stages'])==3
            for i,source in enumerate(d['sources']):
                assert source['round_sha256']==fingerprint and source['participant']==d['round']['participants'][i]
                assert source['cut']['state']['offset']==source['cut']['delivered']
                for f in source['cut']['state']['files']:assert sha(f['path'])==f['sha256']
            for i,stage in enumerate(d['stages']):
                assert stage['round_sha256']==fingerprint and stage['participant']==d['round']['participants'][i+2]
                assert (stage['output'] is not None)==(i==2)
                s=stage['state'];assert s['version']==2 and s['flows']['output']['count']==s['emitted']
                refs=[s['ledger']]+[next(iter(v.values()))['state'] for v in s['operators'].values()]
                for ref in refs:
                    f=Path(ref['path']);assert f.resolve()==f and f.is_relative_to(scope)
                    assert f.stat().st_size==ref['bytes'] and sha(f)==ref['sha256'];states[str(f)]=ref['sha256']
            s0,s1,s2=[s['state'] for s in d['stages']]
            assert s0['flows']['output']==s1['flows']['inputs'][0]
            assert s1['flows']['output']==s2['flows']['inputs'][0]
            offsets=tuple(s['cut']['state']['offset'] for s in d['sources'])
            for raw,state,port,name in [(0,s0,0,'a'),(1,s1,1,'b')]:
                cut=d['sources'][raw]['cut'];assert state['ports'][port]['sequence']==cut['delivered'] and state['ports'][port]['ended']==cut['ended']
                values=[json.loads(line) for line in (path.parent/f'{name}.json').read_text().splitlines()]
                assert state['flows']['inputs'][port]==flow((0,[{'Int':r['k']},{'Int':r['v']}]) for r in values[:cut['delivered']])
            materialized=collections.Counter();records=[];output=d['stages'][-1]['output']
            for f in output['files']:
                target=Path(f['path']);assert target.is_file() and sha(target)==f['sha256']
                for line in target.read_text().splitlines():
                    r=json.loads(line);assert r['version']==1
                    op={'+I':0,'-U':1,'+U':2,'-D':3}[r['op']];records.append((op,r['values']))
                    row=tuple(None if v=='Null' else v['Int'] for v in r['values']);materialized[row]+=1 if op in (0,2) else -1;assert materialized[row]>=0
            assert flow(records)==output['flow']==s2['flows']['output']
            expected={(0,0):collections.Counter(),(2,2):collections.Counter({(1,1,30):1,(3,1,None):1}),(2,4):collections.Counter({(1,2,60):1,(2,1,None):1,(3,1,None):1})}[offsets]
            assert +materialized==expected
            receipt=scope/f"change-stage-release-{d['round']['epoch']:020}.json";r=json.loads(receipt.read_text());assert hashlib.sha256(r['payload'].encode()).hexdigest()==r['sha256'];r=json.loads(r['payload']);assert r['version']==1 and r['profile']=='sql_change_stages_release' and r['round_sha256']==fingerprint and r['decision_sha256']==sha(p)
            receipts[str(receipt)]=sha(receipt);decisions[str(p)]=sha(p)
            if previous:
                old=previous['stages'][-1]['output']['files'];assert output['files'][:len(old)]==old
            previous=d
        assert previous['round']['kind']==('final' if path.name=='tcp-scenario.json' else 'stop')
        checks.append({**scenario,'scenario':str(path),'scenario_sha256':sha(path)})
    assert len(decisions)==12 and len(receipts)==12
    report={'status':'passed','scope':'three independently restorable Compute executors over real TCP in one process; raw21 and RowOp28; no public Worker admission',
            'full_goal_complete':False,'distributed_change_stages_enabled':False,'accepted_at':datetime.datetime.now(datetime.UTC).isoformat(),
            'test_binary':str(binary),'test_binary_sha256':binary_sha,'rust_test_cases':5,'evidence_root':str(root),'checks':checks,
            'decisions_sha256':decisions,'release_receipts_sha256':receipts,'state_sha256':states,'log':str(log),'log_sha256':sha(log),
            'source_sha256':{str(p.relative_to(ROOT)):sha(p) for p in sorted((ROOT/'crates').rglob('*.rs'))},'script_sha256':sha(Path(__file__))}
    (OUT/'mixed-stages-acceptance.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({'status':'passed','scenarios':len(checks),'global_decisions':len(decisions),'release_receipts':len(receipts),'state_artifacts':len(states),'evidence_root':str(root)}),flush=True)


if __name__=='__main__':main()
