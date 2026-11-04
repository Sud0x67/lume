#!/usr/bin/env python3
"""Real Source/global partitioned SQL journal process kill/recovery component.
Stage orchestration is local and serial; this does not claim Worker deployment.
"""
import collections
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time
from owner_exchange_acceptance import ROOT, OUT, sha, read, physical

PHASES=['inflight','prepared','decided','committed','final']
A=[(1,10),(1,20),(2,7),(None,0)]
B=[(1,3),(3,4),(None,9)]

def wait(fn, timeout=120):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        value=fn()
        if value:return value
        time.sleep(.02)
    raise AssertionError(('observation timeout; inspect the live process before any restart',fn))

def decision(path):
    e=read(path);assert e['version']==1 and e['profile']=='sql_keyed_change_stages_manifest'
    assert hashlib.sha256(e['payload'].encode()).hexdigest()==e['sha256']
    d=json.loads(e['payload']);assert d['version']==1 and d['profile']=='sql_keyed_change_stages'
    return d

def output(d):
    values=[p['state']['stage']['output'] for p in d['prepared'] if 'stage' in p['state'] and p['state']['stage']['output'] is not None]
    assert len(values)==1;return values[0]

def sources(d):return [p['state']['source']['cut'] for p in d['prepared'] if 'source' in p['state']]

def expected(a,b):
    grouped=collections.Counter()
    for k,v in a:grouped[k]+=v
    joined=[];matched=set()
    for k,total in grouped.items():
        found=False
        for i,(bk,_) in enumerate(b):
            if k is not None and k==bk:joined.append((k,total));matched.add(i);found=True
        if not found:joined.append((k,total))
    joined.extend((k,None) for i,(k,_) in enumerate(b) if i not in matched)
    rows=collections.defaultdict(list)
    for k,total in joined:rows[k].append(total)
    return collections.Counter({(k,len(vs),sum(v for v in vs if v is not None) if any(v is not None for v in vs) else None):1 for k,vs in rows.items()})

def states(d):
    refs={}
    for p in d['prepared']:
        body=p['state']
        if 'stage' in body:
            s=body['stage'];refs[s['router']['ledger']['path']]=s['router']['ledger']['sha256']
        if 'owner' in body:
            s=body['owner']['state']
            for g in s['groups']:
                assert g['owner']==s['owner']==g['key_group']*s['parallelism']//8
                assert g['routed']==g['state']['flows']['inputs']
                r=g['state']['ledger'];refs[r['path']]=r['sha256']
                for op in g['state']['operators'].values():
                    r=next(iter(op.values()))['state'];refs[r['path']]=r['sha256']
    for p,h in refs.items():assert sha(p)==h
    return refs

def invoke(driver,case,request,name):
    r=case/f'{name}-request.json';r.write_text(json.dumps(request)+'\n');log=(case/f'{name}.log').open('w')
    args=[str(driver),'--exact','owned_keyed_sql_process_fixture','--ignored','--nocapture']
    env={**os.environ,'LUME_KEYED_SQL_PROCESS_ROOT':str(case),'LUME_KEYED_SQL_PROCESS_REQUEST':str(r)}
    return subprocess.Popen(args,cwd=ROOT,env=env,stdout=log,stderr=log),log

def main():
    build=subprocess.run([str(Path.home()/'.cargo/bin/cargo'),'test','--locked','-p','lume-engine','--test','keyed_sql','--no-run','--message-format=json'],cwd=ROOT,capture_output=True,text=True,check=True)
    (OUT/'keyed-sql-driver-build.log').write_text(build.stdout+build.stderr)
    meta=[json.loads(s) for s in build.stdout.splitlines() if s.startswith('{')]
    exe=Path(next(m['executable'] for m in meta if m.get('reason')=='compiler-artifact' and m['target']['name']=='keyed_sql' and m.get('executable')))
    root=Path(tempfile.mkdtemp(prefix='keyed-sql-',dir=OUT)).resolve();driver=root/'keyed-sql-driver';driver.write_bytes(exe.read_bytes());driver.chmod(0o700);binary=sha(driver)
    checks=[];all_states={};decisions={};fixtures={}
    for backend in ['memory','disk']:
        for phase in PHASES:
            case=root/f'{backend}-{phase}';case.mkdir();process,log=invoke(driver,case,{'parallelism':3,'backend':backend,'phase':phase,'restore':None},'first')
            def held():
                if process.poll() is not None:raise AssertionError((process.returncode,case,(case/'first.log').read_text()))
                return read(case/'gate.json') if (case/'gate.json').exists() else None
            gate=wait(held);assert gate['pid']==process.pid and gate['phase']==phase
            fd=os.pidfd_open(process.pid)
            try:
                proc=Path(f'/proc/{process.pid}');assert sha(proc/'exe')==binary
                cmd=(proc/'cmdline').read_bytes().rstrip(b'\0').decode().split('\0');assert cmd==process.args
                proof={'pid':process.pid,'exe_sha256':binary,'cmdline':cmd,'start_ticks':int((proc/'stat').read_text().split(') ',1)[1].split()[19])}
                signal.pidfd_send_signal(fd,signal.SIGKILL);process.wait(timeout=10)
            finally:os.close(fd)
            log.close()
            paths=sorted((case/'lineage').glob('keyed-sql-[0-9]*.json'));selected=paths[-1];old=decision(selected);assert old['round']['epoch']==(1 if phase in ['inflight','prepared'] else 2 if phase!='final' else 3)
            if phase!='final':assert not (case/'lineage'/f"keyed-sql-release-{old['round']['epoch']+ (1 if phase in ['inflight','prepared'] else 0):020}.json").exists()
            immutable=states(old);all_states.update(immutable)
            for n in ['a','b']:fixtures[str(case/f'{n}.json')]=sha(case/f'{n}.json')
            input_hashes={k:h for k,h in fixtures.items() if str(case) in k}
            # Uncommitted work directories are disposable; checkpoints must be
            # the only authority on reopen.
            discarded=[]
            for working in (case/'lineage').glob('working-*'):
                import shutil
                shutil.rmtree(working);discarded.append(str(working))
            if phase=='final':
                for n in ['a','b']:(case/f'{n}.json').unlink()
            resumed,resumed_log=invoke(driver,case,{'parallelism':5,'phase':None,'restore':str(selected)},'resumed');wait(lambda:resumed.poll() is not None);resumed_log.close();assert resumed.returncode==0,(case,(case/'resumed.log').read_text())
            result=read(case/'result.json');final=decision(result['selected']);assert not result['public_parallel_sql_delivered']
            assert final['round']['kind']=='final' and sum(s['delivered'] for s in sources(final))==7 and all(s['ended'] for s in sources(final))
            actual=physical(b''.join(Path(f['path']).read_bytes() for f in output(final)['files']));assert actual==expected(A,B),(case,actual)
            before=[(f['path'],sha(f['path'])) for f in output(final)['files']]
            for n in ['a','b']:
                p=case/f'{n}.json'
                if p.exists():p.unlink()
            replay,replay_log=invoke(driver,case,{'parallelism':7,'phase':None,'restore':result['selected']},'terminal');wait(lambda:replay.poll() is not None);replay_log.close();assert replay.returncode==0,(case/'terminal.log').read_text();terminal=read(case/'result.json');assert terminal['selected']==result['selected'] and terminal['rows']==result['rows'] and terminal['parallelism']==7
            assert [(f['path'],sha(f['path'])) for f in output(final)['files']]==before
            rounds=[]
            for path in sorted((case/'lineage').glob('keyed-sql-[0-9]*.json')):
                d=decision(path);ss=sources(d);actual=physical(b''.join(Path(f['path']).read_bytes() for f in output(d)['files']));assert actual==expected(A[:ss[0]['delivered']],B[:ss[1]['delivered']])
                all_states.update(states(d));decisions[str(path)]=sha(path);rounds.append({'epoch':d['round']['epoch'],'rows':[s['delivered'] for s in ss],'parallelism':d['round']['parallelism']})
            for p,h in immutable.items():assert sha(p)==h
            checks.append({'case':case.name,'phase':phase,'killed':proof,'gate':gate,'selected':str(selected),'selected_sha256':sha(selected),'rounds':rounds,'discarded_working':discarded,'original_inputs_sha256':input_hashes,'result':result,'terminal_result':terminal})
            print('keyed SQL process passed:',case.name,flush=True)
    report={'status':'passed','scope':'production partitioned SQL global decisions, real file Source offsets, local serial stage/Owner orchestration and real process kill/recovery; no public Worker deployment','full_goal_complete':False,'public_parallel_sql_delivered':False,'evidence_root':str(root),'driver_path':str(driver),'driver_sha256':binary,'checks':checks,'state_artifacts_sha256':all_states,'decisions_sha256':decisions,'original_inputs':{'a':A,'b':B},'script_sha256':sha(__file__)}
    (OUT/'keyed-sql-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps({'status':'passed','cases':len(checks),'decisions':len(decisions),'states':len(all_states),'root':str(root)}),flush=True)

if __name__=='__main__':main()
