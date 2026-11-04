#!/usr/bin/env python3
"""Real incremental Join state, complete Source cuts and terminal replay."""
import collections,contextlib,hashlib,json,pathlib,subprocess,tempfile,threading
from concurrent_relational_acceptance import ROOT,fixture,wait
from explain_acceptance import start,call
from disposal_acceptance import saved,rpc
from flink_relational_time_acceptance import sha
from multi_source_network_acceptance import configured
from stream_union_acceptance import inputs,stop_coordinator
BIN=ROOT/'target/debug/lume';OLD=ROOT/'test-results/lume-pre-stream-join'


def sql(out,backend='disk',rows=120):
    return f"SET 'lume.state.backend'='{backend}';SET 'lume.memory.limit'='4194304';SET 'execution.checkpointing.interval'='200 ms';"+''.join(f"CREATE TABLE {name}(id BIGINT,k AS id%8) WITH ('connector'='datagen','number-of-rows'='{rows}','rows-per-second'='{rate}');" for name,rate in [('a',80),('b',40)])+f"CREATE TABLE o(a BIGINT,b BIGINT) WITH ('connector'='filesystem','path'='{out}','format'='json');INSERT INTO o SELECT a.id,b.id FROM a JOIN b ON a.k=b.k"


def physical(out,left=120,right=120):
    expected=collections.Counter((a,b) for a in range(1,left+1) for b in range(1,right+1) if a%8==b%8)
    actual=collections.Counter((int(r['a']),int(r['b'])) for p in out.glob('part-*.json') for line in p.read_text().splitlines() if (r:=json.loads(line)))
    assert actual==expected,(actual-expected,expected-actual)
    return {'rows':sum(actual.values()),'files_sha256':{str(p):sha(p) for p in out.glob('part-*.json')}}


def payload(point):
    p=json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload'])
    assert p['version']==12 and p['plan']['wire_version']==8 and p['join_state']['version']==1
    assert p['state']['source']['offset']==p['join_state']['produced']
    assert p['state']['metrics']['input_rows']==p['stream_cut']['input_rows']
    return p



def malformed(f,point):
    original=payload(point);worker=f.workers()[0];before=f.workers();checks=[]
    variants=[
        ('cpf9-relabel',lambda p:p.__setitem__('version',9),400),
        ('missing-state',lambda p:p.pop('join_state'),400),
        ('missing-vector',lambda p:p.pop('stream_cut'),400),
        ('plan6-relabel',lambda p:p['plan'].__setitem__('wire_version',6),422),
        ('output-cursor',lambda p:p['state']['source'].__setitem__('offset',p['state']['source']['offset']+1),400),
        ('raw-metrics',lambda p:p['state']['metrics'].__setitem__('input_rows',p['state']['metrics']['input_rows']+1),400),
        ('wrong-node',lambda p:p['join_state']['counts'][0].__setitem__(0,1),400),
        ('wrong-output',lambda p:p['join_state']['outputs'].__setitem__(0,1),400),
        ('state-version',lambda p:p['join_state']['state'].__setitem__('version',2),400),
        ('state-size',lambda p:p['join_state']['state'].__setitem__('bytes',p['join_state']['state']['bytes']+1),400),
        ('raw-identity-delivery',lambda p:(p['stream_cut']['inputs'][0].__setitem__('delivered',p['stream_cut']['inputs'][0]['delivered']-1),p['stream_cut'].__setitem__('rows',p['stream_cut']['rows']-1)),400),
    ]
    for name,mutate,status in variants:
        value=json.loads(json.dumps(original));mutate(value);raw=json.dumps(value)
        path=f.root/('bad-'+name+'.json');path.write_text(json.dumps({'version':1,'sha256':hashlib.sha256(raw.encode()).hexdigest(),'payload':raw}))
        error=rpc(f.servers[0].upstream,'/rpc/v24/recovery/descriptor',{'worker_instance':worker['instance_id'],'location':str(path)},status)
        assert error['code'] in ['Validation','UnsupportedFeature'],error
        assert f.workers()==before
        checks.append({'case':name,'error':error})
    return checks


def faults(root):
    checks=[]
    for role in ['source','compute']:
        with fixture(root,'crash-'+role,workers=3,slots=4,rpc_version=24) as f:
            configured(f,'durable-pipeline',restart=True);out=f.root/'out';job=f.submit(sql(out));inputs(f,job,36)
            current=wait(lambda:(lambda j:j if len(j['checkpoints'])>=2 else None)(f.api('/jobs/'+job)))
            placement=next(p for p in current['placements'] if p['role']==role)
            victim=next(s.worker for s in f.servers if s.worker.pid==placement['process_id'])
            victim.kill();victim.wait(timeout=5)
            done=wait(lambda:f.job(job),50);assert done['restart_count']==1,done
            checks.append({'case':role+'-sigkill','done':done,'physical':physical(out),**f.record(allow_stopped=True)})
            print(role,'SIGKILL restores CPF12 state and exactly1800 pairs',flush=True)
    for action in ['savepoint','stop','cancel']:
        held,release,lock=threading.Event(),threading.Event(),threading.Lock();state={'armed':False}
        def hook(deployment,reply,f,server):
            for frame in reply.get('receipt',reply).get('events',[]):
                event=frame['event'];point=event.get('payload',{})
                with lock:
                    hit=state['armed'] and event['type']=='decided' and point.get('kind')==('stop' if action=='stop' else 'savepoint')
                    if hit:state['armed'],state['point']=False,point
                if hit:held.set();release.wait(20);return False
            return True
        with fixture(root,'coordinator-'+action,workers=3,rpc_version=24,on_exchange=hook) as f,contextlib.ExitStack() as releases:
            releases.callback(release.set);args=configured(f,'durable-pipeline',restart=True)
            out=f.root/'out';job=f.submit(sql(out).replace("'200 ms'","'60 s'"));inputs(f,job,24);state['armed']=True
            op=f.api('/jobs/'+job+'/actions',{'action':'stop' if action=='stop' else 'savepoint'},202);assert held.wait(20)
            p=payload(state['point']);created=f.api('/jobs/'+job)['created_at']
            if action=='cancel':op=f.api('/jobs/'+job+'/actions',{'action':'cancel'},202)
            stop_coordinator(f,True);release.set();before=len(f.requests)
            f.coordinator,f.endpoint=f.start(*args)
            if action=='savepoint':
                done=wait(lambda:f.job(job),50);assert done['created_at']==created and done['restart_count']==1,done
                proof=physical(out)
            else:
                done=wait(lambda:f.job(job,'stopped' if action=='stop' else 'cancelled'),30)
                deployed=f.requests[before:];assert len(deployed)==1 and deployed[0]['deployment']['stage'] is None,deployed
                assert len(done['placements'])==1 and done['placements'][0]['task_id'] is None
                operation=f.api('/operations/'+op['id']);assert operation['state']=='succeeded',operation
                proof=physical(out,*[i['state']['offset'] for i in p['stream_cut']['inputs']])
            checks.append({'case':'coordinator-'+action+'-decided','cut':p,'done':done,'physical':proof,**f.record()})
            print('Coordinator',action,'CPF12 decision recovery passed',flush=True)
    return checks


def main():
    binary=sha(BIN);checks=[]
    with tempfile.TemporaryDirectory(prefix='lume-stream-join-') as tmp:
        root=pathlib.Path(tmp)
        for mode,backend in [('local','memory'),('whole','disk'),('pipeline','disk'),('durable','memory'),('durable-pipeline','disk')]:
            with fixture(root,mode,workers=3,slots=4,rpc_version=24) as f:
                start(f,mode);out=f.root/'out';job=f.submit(sql(out,backend))
                def active():
                    j=f.api('/jobs/'+job);assert j['state']!='failed',j.get('error')
                    return j if int(j['metrics']['input_rows'])>=24 and len(j['checkpoints'])>=1 else None
                wait(active,30);point=saved(f,job,'stop');wait(lambda:f.job(job,'stopped'))
                p=payload(point);assert p['join_state']['state']['entries']>0
                rejected=malformed(f,point) if mode=='local' else []
                if mode=='local':
                    previous=physical(out,*[i['state']['offset'] for i in p['stream_cut']['inputs']])
                    old=subprocess.run([str(OLD),'job','restore','--from',point['location']],cwd=ROOT,capture_output=True,text=True,timeout=15)
                    assert old.returncode!=0 and 'version' in old.stderr,(old.stdout,old.stderr)
                    assert physical(out,*[i['state']['offset'] for i in p['stream_cut']['inputs']])==previous
                cut=p['stream_cut'];stopped=physical(out,*[i['state']['offset'] for i in cut['inputs']])
                assert stopped['rows']==p['join_state']['produced']
                restored=f.api('/jobs/restore',{'location':point['location']},202)['job_ids'][0]
                done=wait(lambda:f.job(restored),45);final=payload(done['checkpoints'][-1])
                assert done['metrics']['input_rows']=='240' and done['metrics']['output_rows']=='1800',done
                assert final['join_state']['produced']==1800
                proof=physical(out);assert proof['rows']==1800
                assert done['joins'] and all(j['phase']=='finished' and j['algorithm']=='incremental_hash' for j in done['joins']),done['joins']
                for _ in range(2):
                    replay=f.api('/jobs/restore',{'location':done['checkpoints'][-1]['location']},202)['job_ids'][0]
                    replayed=wait(lambda:f.job(replay),20);assert replayed['output_files']==done['output_files']
                    assert physical(out)==proof
                checks.append({'case':mode+'-'+backend,'stopped':p,'done':done,'physical':proof,'rejected':rejected,**f.record()})
                print(mode,backend,'Join Stop/restore and repeated Final publish exactly1800 pairs',flush=True)
        for backend in ['memory','disk']:
            with fixture(root,'large-'+backend,workers=1,slots=1,rpc_version=24) as f:
                start(f,'whole');out=f.root/'out';rows=40000
                text=sql(out,backend,rows).replace("SET 'execution.checkpointing.interval'='200 ms';",'').replace('k AS id%8','k AS id').replace("'rows-per-second'='80'","'rows-per-second'='1000000000'").replace("'rows-per-second'='40'","'rows-per-second'='1000000000'")
                job=f.submit(text)
                if backend=='memory':
                    done=wait(lambda:f.job(job,'failed'),50)
                    assert done['error']['code']=='ResourceExhausted',done['error']
                    assert not list(out.glob('part-*.json')) and done['checkpoints']==[]
                    proof={'no_committed_output':True}
                else:
                    done=wait(lambda:f.job(job),90);p=payload(done['checkpoints'][-1])
                    assert p['join_state']['state']['logical_bytes']>4*1024*1024,p['join_state']['state']
                    assert done['metrics']['input_rows']==str(rows*2) and done['metrics']['output_rows']==str(rows)
                    actual=[(int(r['a']),int(r['b'])) for path in out.glob('part-*.json') for line in path.read_text().splitlines() if (r:=json.loads(line))]
                    assert len(actual)==rows and set(actual)=={(n,n) for n in range(1,rows+1)}
                    proof={'logical_bytes':p['join_state']['state']['logical_bytes'],'physical_rows':len(actual),'memory_budget':4*1024*1024}
                checks.append({'case':'large-state-'+backend,'done':done,'proof':proof,**f.record()})
                print(backend,'large Join state budget checked',flush=True)
        checks.extend(faults(root))
        with fixture(root,'historical-scalar-query',worker_binary=OLD,rpc_version=24) as f:
            start(f,'whole');jobs=[]
            for text in ["SELECT 2147483647+1 AS n", "SELECT COUNT(*) AS n FROM (VALUES (CAST('-0.0' AS DOUBLE))) a(k) JOIN (VALUES (CAST('0.0' AS DOUBLE))) b(k) USING(k)"]:
                job=f.submit("SET 'execution.runtime-mode'='batch';"+text);done=wait(lambda:f.job(job),25);jobs.append(done)
            assert jobs[0]['rows']==[['-2147483648']] and jobs[1]['rows']==[['1']],jobs
            checks.append({'case':'historical-worker-portable-query-arithmetic','jobs':jobs,**f.record()})
        for mode in ['whole','pipeline']:
            with fixture(root,'old-'+mode,worker_binary=OLD,rpc_version=24) as f:
                start(f,mode);before=f.workers();sid=f.api('/sql/sessions',{})['id']
                result=call(f.endpoint,'/sql/sessions/'+sid+'/statements',{'sql':sql(f.root/'out')},422)
                assert result['job_ids']==[] and f.api('/jobs')['items']==[] and f.workers()==before,result
                checks.append({'case':'actual-worker23-rejects-'+mode,'error':result,**f.record()})
    assert sha(BIN)==binary
    (ROOT/'test-results/stream-join-acceptance.json').write_text(json.dumps({'status':'passed','binary_sha256':binary,'historical_binary_sha256':sha(OLD),'checks':checks},indent=2)+'\n')


if __name__=='__main__':main()
