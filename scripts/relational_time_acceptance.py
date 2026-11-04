#!/usr/bin/env python3
"""Window state, per-Source watermarks, version rejection and real recovery."""
import collections
import contextlib
import datetime
import hashlib
import json
import pathlib
import signal
import subprocess
import tempfile
import threading

from concurrent_relational_acceptance import ROOT, fixture, wait
from explain_acceptance import start, call
from disposal_acceptance import saved, rpc
from stream_union_acceptance import sha, hashes, inputs, stop_coordinator
from multi_source_network_acceptance import configured

BIN=ROOT/'target/debug/lume'
OLD=ROOT/'test-results/lume-pre-rel-time'
BASE=1735689600000


def ms(value):
    return int(datetime.datetime.fromisoformat(value).replace(tzinfo=datetime.timezone.utc).timestamp()*1000)


def sql(out,backend='disk'):
    sources=''.join(f"CREATE TABLE {name}(id BIGINT,ts TIMESTAMP(3),WATERMARK FOR ts AS ts-INTERVAL '0.125' SECOND) WITH ('connector'='datagen','number-of-rows'='120','rows-per-second'='{rate}');" for name,rate in [('a',80),('b',40)])
    return f"SET 'lume.state.backend'='{backend}';SET 'lume.memory.limit'='4194304';SET 'execution.checkpointing.interval'='200 ms';"+sources+f"CREATE TABLE o(ws TIMESTAMP(3),we TIMESTAMP(3),src INT,c BIGINT,total BIGINT) WITH ('connector'='filesystem','path'='{out}','format'='json');INSERT INTO o WITH c AS (SELECT id,ts,1 AS src FROM a WHERE id%2=0 UNION ALL SELECT id,ts,2 AS src FROM b WHERE id%3=0) SELECT window_start,window_end,src,COUNT(*),SUM(id) FROM TABLE(TUMBLE(TABLE c,DESCRIPTOR(ts),INTERVAL '10' SECOND)) GROUP BY window_start,window_end,src"


def physical(out,kind="tumble",cut=None,watermark=None):
    want=collections.defaultdict(list)
    for src,divisor in [(1,2),(2,3)]:
        for n in range(1,121 if cut is None else cut["inputs"][src-1]["state"]["offset"]+1):
            if n%divisor==0:
                event=(n-1)*1000
                if kind=='hop': windows=[(start,start+10000) for start in range(event//2000*2000-8000,event//2000*2000+1,2000)]
                elif kind=='cumulate':
                    begin=event//10000*10000
                    windows=[(begin,end) for end in range(event//2000*2000+2000,begin+10001,2000)]
                else: windows=[(event//10000*10000,event//10000*10000+10000)]
                for begin,end in windows:
                    if cut is None or watermark is not None and BASE+end-1<=watermark:want[(begin,end,src)].append(n)
    expected=collections.Counter((BASE+begin,BASE+end,src,len(ns),sum(ns)) for (begin,end,src),ns in want.items())
    actual=collections.Counter((ms(r['ws']),ms(r['we']),int(r['src']),int(r['c']),int(r['total'])) for f in out.glob('part-*.json') for line in f.read_text().splitlines() if (r:=json.loads(line)))
    assert actual==expected,(actual-expected,expected-actual)
    if cut is None:assert sum(actual.values())=={'tumble':24,'hop':127,'cumulate':116}[kind]
    return {'physical_windows':sum(actual.values()),'files_sha256':hashes(out)}


def payload(point):
    p=json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload'])
    assert p['version']==10 and p['plan']['wire_version']==7
    assert p['state']['watermark']==p['state']['metrics']['watermark']
    cut=p['stream_cut']
    if p['state']['watermark'] is not None:
        active=[i for i in cut['inputs'] if not i['ended']]
        if active: assert all(i['watermark'] is not None and i['watermark']>=p['state']['watermark'] for i in active)
    return p


def malformed(f,point):
    original=payload(point)
    workers=f.workers();checks=[]
    for name,mutate in [
        ('cpf9-relabel',lambda p:p.__setitem__('version',9)),
        ('missing-cut',lambda p:p.pop('stream_cut')),
        ('plan6-relabel',lambda p:p['plan'].__setitem__('wire_version',6)),
        ('metrics-watermark',lambda p:p['state']['metrics'].__setitem__('watermark',0)),
        ('advanced-global-watermark',lambda p:(p['state'].__setitem__('watermark',BASE+9999999),p['state']['metrics'].__setitem__('watermark',BASE+9999999))),
        ('advanced-leaf-watermark',lambda p:p['stream_cut']['inputs'][0].__setitem__('watermark',BASE+9999999)),
        ('nullable-window-field',lambda p:p['plan']['kernel']['input_schema'][-1].__setitem__('nullable',True)),
    ]:
        bad=json.loads(json.dumps(original));mutate(bad);raw=json.dumps(bad);path=f.root/('bad-'+name+'.json')
        path.write_text(json.dumps({'version':1,'sha256':hashlib.sha256(raw.encode()).hexdigest(),'payload':raw}))
        error=rpc(f.servers[0].upstream,'/rpc/v22/recovery/descriptor',{'worker_instance':workers[0]['instance_id'],'location':str(path)},400)
        assert error['code']=='Validation',error
        checks.append({'case':name,'error':error})
    return checks


def main():
    binary,checks=sha(BIN),[]
    with tempfile.TemporaryDirectory(prefix='lume-rel-time-') as temp:
        root=pathlib.Path(temp)
        modes=[(mode,'tumble','disk') for mode in ['local','whole','pipeline','durable','durable-pipeline']]+[('pipeline','hop','memory'),('pipeline','cumulate','disk')]
        for mode,kind,backend in modes:
            with fixture(root,mode+'-'+kind,workers=3,rpc_version=22) as f:
                configured(f,mode)
                out=f.root/'out';text=sql(out,backend)
                if kind!='tumble':text=text.replace("TUMBLE(TABLE c,DESCRIPTOR(ts),INTERVAL '10' SECOND)",kind.upper()+"(TABLE c,DESCRIPTOR(ts),INTERVAL '2' SECOND,INTERVAL '10' SECOND)")
                job=f.submit(text);running=inputs(f,job,20)
                point=saved(f,job,'stop');stopped=wait(lambda:f.job(job,'stopped'))
                p=payload(point)
                assert p['state']['metrics']['input_rows']>0
                assert any(not c['ended'] for c in p['stream_cut']['inputs'])
                # Restoring the new contract with the actual accepted old
                # program must fail before opening or modifying output.
                before=hashes(out)
                old=subprocess.run([str(OLD),'job','restore','--from',point['location']],cwd=ROOT,capture_output=True,text=True,timeout=15)
                assert old.returncode!=0 and 'version' in old.stderr,old.stderr
                assert hashes(out)==before
                invalid=malformed(f,point) if mode=='pipeline' and kind=='tumble' else []
                restored=f.api('/jobs/restore',{'location':point['location']},202)['job_ids'][0]
                done=wait(lambda:f.job(restored),35)
                assert done['metrics']['input_rows']=='100' and done['metrics']['late_rows']=='0',done['metrics']
                if 'pipeline' in mode:
                    assert len({p['process_id'] for p in done['placements']})==3,done['placements']
                final=max(done['checkpoints'],key=lambda p:int(p['id']));payload(final)
                frozen=hashes(out)
                replay=f.api('/jobs/restore',{'location':final['location']},202)['job_ids'][0]
                wait(lambda:f.job(replay),20)
                assert hashes(out)==frozen
                checks.append({'case':'window-'+kind+'-stop-restore-'+mode+'-'+backend,'cut':p['stream_cut'],'watermark':p['state']['watermark'],'done':done,'malformed':invalid,'old_stderr':old.stderr,'physical':physical(out,kind),**f.record()})
                print(mode,kind,backend,'window state and minimum Source watermark survive CPF10 Stop/restore',flush=True)

        for mode in ['local','whole']:
            for shared in [False,True]:
                with fixture(root,'batch-'+mode+str(shared),workers=3,rpc_version=22) as f:
                    start(f,mode)
                    source=f.root/'events.json';source.write_text(''.join(json.dumps({'n':n,'raw_ts':f'2025-01-01 00:00:{sec:02}.000'})+'\n' for n,sec in [(1,1),(2,5),(3,11)]))
                    table=f"CREATE TABLE a(n BIGINT,raw_ts STRING,ts AS CAST(raw_ts AS TIMESTAMP(3)),WATERMARK FOR ts AS ts) WITH ('connector'='filesystem','path'='{source}','format'='json');"
                    query="WITH c AS (SELECT n,ts FROM a), d AS (SELECT n,ts FROM c UNION ALL SELECT n,ts FROM c)" if shared else "WITH d AS (SELECT n,ts FROM a UNION ALL SELECT n,ts FROM a)"
                    text="SET 'execution.runtime-mode'='batch';"+table+query+" SELECT window_start,window_end,COUNT(*) AS c,SUM(n) AS s FROM TABLE(TUMBLE(TABLE d,DESCRIPTOR(ts),INTERVAL '10' SECOND)) GROUP BY window_start,window_end"
                    job=f.submit(text);done=wait(lambda:f.job(job),20)
                    assert sorted([r[2:] for r in done['rows']])==[['2','6'],['4','6']],done['rows']
                    point=max(done['checkpoints'],key=lambda p:int(p['id']));p=json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload'])
                    assert p['version']==11 and p['plan']['wire_version']==7 and p['terminal']
                    assert p['relation_cut']['input_rows']==(3 if shared else 6),p['relation_cut']
                    source.unlink()
                    restored=f.api('/jobs/restore',{'location':point['location']},202)['job_ids'][0]
                    replay=wait(lambda:f.job(restored),20)
                    assert replay['rows']==done['rows'],replay
                    old=subprocess.run([str(OLD),'job','restore','--from',point['location']],cwd=ROOT,capture_output=True,text=True,timeout=15)
                    assert old.returncode!=0 and 'version' in old.stderr,old.stderr
                    checks.append({'case':f'cpf11-batch-{mode}-shared-{shared}','done':done,'replayed':replay,'input_rows':p['relation_cut']['input_rows'],'old_stderr':old.stderr,**f.record()})
                    print(mode,'CPF11 batch shared='+str(shared),'terminal replay after deleting all input passed',flush=True)

        state,held,release,lock={'armed':False},threading.Event(),threading.Event(),threading.Lock()
        def hook(deployment,reply,f,server):
            for frame in reply.get('receipt',reply).get('events',[]):
                e=frame['event'];p=e.get('payload',{})
                with lock:
                    hit=state['armed'] and e['type']=='decided' and p.get('kind')=='savepoint' and int(p.get('source_offset',0))>0
                    if hit:state['armed'],state['point']=False,p
                if hit:held.set();release.wait(20);return False
            return True
        with fixture(root,'coordinator',workers=3,rpc_version=22,on_exchange=hook) as f,contextlib.ExitStack() as releases:
            releases.callback(release.set);args=configured(f,'durable-pipeline',restart=True)
            out=f.root/'out';job=f.submit(sql(out));inputs(f,job,20);state['armed']=True
            f.api('/jobs/'+job+'/actions',{'action':'savepoint'},202);assert held.wait(20)
            p=payload(state['point']);created=f.api('/jobs/'+job)['created_at']
            stop_coordinator(f,True);release.set();f.coordinator,f.endpoint=f.start(*args)
            done=wait(lambda:f.job(job),45)
            assert done['created_at']==created and done['restart_count']==1 and done['metrics']['late_rows']=='0',done
            checks.append({'case':'window-decision-coordinator-sigkill','cut':p['stream_cut'],'done':done,'physical':physical(out),**f.record()})
            print('Coordinator SIGKILL at unreported CPF10: root windows and Source watermarks restored',flush=True)

        for action in ['stop','cancel']:
            held,release,lock=threading.Event(),threading.Event(),threading.Lock();state={'armed':False}
            def terminal_hook(deployment,reply,f,server):
                for frame in reply.get('receipt',reply).get('events',[]):
                    e=frame['event'];point=e.get('payload',{})
                    with lock:
                        hit=state['armed'] and e['type']=='decided' and point.get('kind')==('stop' if action=='stop' else 'savepoint')
                        if hit:state['armed'],state['point']=False,point
                    if hit:held.set();release.wait(20);return False
                return True
            with fixture(root,'terminal-'+action,workers=3,rpc_version=22,on_exchange=terminal_hook) as f,contextlib.ExitStack() as releases:
                releases.callback(release.set);args=configured(f,'durable-pipeline',restart=True)
                out=f.root/'out';job=f.submit(sql(out).replace("'200 ms'","'60 s'"));inputs(f,job,20);state['armed']=True
                op=f.api('/jobs/'+job+'/actions',{'action':'stop' if action=='stop' else 'savepoint'},202);assert held.wait(20)
                p=payload(state['point'])
                if action=='cancel':op=f.api('/jobs/'+job+'/actions',{'action':'cancel'},202)
                stop_coordinator(f,True);release.set();before=len(f.requests)
                f.coordinator,f.endpoint=f.start(*args)
                def terminal():
                    j=f.api('/jobs/'+job);assert j['state']!='failed',j['error']
                    return j if j['state']==('stopped' if action=='stop' else 'cancelled') else None
                done=wait(terminal,30)
                new=f.requests[before:];assert len(new)==1 and new[0]['deployment']['stage'] is None,new
                assert len(done['placements'])==1 and done['placements'][0]['role']=='compute' and done['placements'][0]['task_id'] is None
                original=f.api('/operations/'+op['id']);assert original['state']=='succeeded',original
                checks.append({'case':'window-'+action+'-decided-reconcile-only','done':done,'operation':original,'physical':physical(out,cut=p['stream_cut'],watermark=p['state']['watermark']),**f.record()})
                print(action,'CPF10 terminal reconciliation deploys no Source graph and publishes only the closed-window prefix',flush=True)

        for mode in ['whole','pipeline']:
            with fixture(root,'old-'+mode,workers=3,rpc_version=22,worker_binary=OLD) as f:
                start(f,mode)
                text=sql(f.root/'unused-out')
                error=call(f.endpoint,'/sql/explain',{'sql':text},422)
                assert error['code']=='UnsupportedFeature' and f.api('/jobs')['items']==[] and not f.requests,error
                checks.append({'case':'old-v21-rejection-'+mode,'error':error,**f.record()})
                print(mode,'actual historical Worker rejects Plan7 before admission',flush=True)
    assert sha(BIN)==binary
    (ROOT/'test-results/rel-time-acceptance.json').write_text(json.dumps({'status':'passed','binary_sha256':binary,'historical_sha256':sha(OLD),'checks':checks},ensure_ascii=False,indent=2)+'\n')
    print(len(checks),'relational time process scenarios passed',flush=True)


if __name__=='__main__':main()
