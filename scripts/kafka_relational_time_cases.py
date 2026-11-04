"""Two Kafka Sources: minimum watermark, partial lateness and CPF10 commit."""
import collections
import contextlib
import datetime
import json
import pathlib
import threading

from concurrent_relational_acceptance import fixture,wait
from disposal_acceptance import saved
from multi_source_network_acceptance import configured
from stream_union_acceptance import stop_coordinator

BASE=1735689600000
def ms(value):
    return int(datetime.datetime.fromisoformat(value).replace(tzinfo=datetime.timezone.utc).timestamp()*1000)


def run(root,brokers,topic,produce):
    evidence=[]
    for mode in ['whole','pipeline','durable-pipeline','forged-watermark-pipeline']:
        state,held,release,lock={'armed':False},threading.Event(),threading.Event(),threading.Lock()
        def hook(deployment,reply,f,server):
            for frame in reply.get('receipt',reply).get('events',[]):
                e=frame['event'];p=e.get('payload',{})
                with lock:
                    hit=state['armed'] and e['type']=='decided' and p.get('kind')=='savepoint' and int(p.get('source_offset',0))==24
                    if hit:state['armed'],state['point']=False,p
                if hit:held.set();release.wait(20);return False
            return True
        forged={'injected':False}
        def corrupt(request,raw,f,server):
            if mode!='forged-watermark-pipeline':return raw
            length=int.from_bytes(raw[:4],'little');header=json.loads(raw[4:4+length]);packet=header['packet']
            if packet['kind']=='data' and packet['batch_last'] and not forged['injected']:
                packet['watermark']=BASE+500000;forged['injected']=True
                encoded=json.dumps(header,separators=(',',':')).encode()
                return len(encoded).to_bytes(4,'little')+encoded+raw[4+length:]
            return raw
        with fixture(root,'kafka-rel-time-'+mode,workers=3,slots=4,rpc_version=22,on_exchange=hook,on_pull=corrupt) as f,contextlib.ExitStack() as releases:
            releases.callback(release.set)
            args=configured(f,'pipeline' if mode=='forged-watermark-pipeline' else mode,restart=mode=='durable-pipeline')
            a,b,out,markers=['rt-'+mode+'-'+s for s in ['a','b','out','markers']]
            for t in [a,b,out]:topic(t)
            topic(markers,partitions=1,compact=True)
            for t in [a,b]:produce(t,2,1,10)
            sources=''.join(f"CREATE TABLE {table}(id BIGINT,ts TIMESTAMP(3),WATERMARK FOR ts AS ts) WITH ('connector'='kafka','topic'='{t}','properties.bootstrap.servers'='{brokers}','scan.startup.mode'='earliest-offset','format'='json');" for table,t in [('a',a),('b',b)])
            sink=f"CREATE TABLE o(src INT,id BIGINT,ws TIMESTAMP(3),we TIMESTAMP(3),n BIGINT,mean BIGINT) WITH ('connector'='kafka','topic'='{out}','properties.bootstrap.servers'='{brokers}','format'='json','sink.delivery-guarantee'='exactly-once','sink.transactional-id-prefix'='rt-{mode}','lume.kafka.commit-marker-topic'='{markers}');"
            query="INSERT INTO o WITH c AS (SELECT id,ts,1 AS src FROM a UNION ALL SELECT id,ts,2 AS src FROM b) SELECT src,id,window_start,window_end,COUNT(*),AVG(id) FROM TABLE(CUMULATE(TABLE c,DESCRIPTOR(ts),INTERVAL '2' SECOND,INTERVAL '10' SECOND)) WHERE id<=40 GROUP BY src,id,window_start,window_end"
            job=f.submit("SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='4194304';SET 'execution.checkpointing.interval'='60 s';"+sources+sink+query)
            def seen(rows,watermark=None,late=None):
                j=f.api('/jobs/'+job)
                assert j['state']!='failed',j.get('error')
                return j if j['metrics']['input_rows']==str(rows) and (watermark is None or j['metrics']['watermark']==watermark) and (late is None or j['metrics']['late_rows']==str(late)) else None
            if mode=='forged-watermark-pipeline':
                failed=wait(lambda:f.job(job,'failed'),30)
                assert forged['injected'] and 'Source watermark exceeds observed event time' in failed['error']['message'],failed['error']
                assert failed['checkpoints']==[],failed['checkpoints']
                read=f"SET 'execution.runtime-mode'='batch';CREATE TABLE r(src INT,id BIGINT,ws TIMESTAMP(3),we TIMESTAMP(3),n BIGINT,mean BIGINT) WITH ('connector'='kafka','topic'='{out}','properties.bootstrap.servers'='{brokers}','scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset','properties.isolation.level'='read_committed','format'='json');SELECT * FROM r"
                reader=f.submit(read);assert wait(lambda:f.job(reader),40)['rows']==[]
                f.record();evidence.append('real Worker22 hash-valid/bound Kafka frame with a future Source watermark is rejected before any checkpoint or committed business output')
                print('Kafka forged Source watermark rejected without committed windows',flush=True)
                continue
            wait(lambda:seen(20,BASE+9000),45)
            for partition in [0,1]:produce(a,2,74,1,partition=partition)
            # Source A is at 14s, Source B stays at 9s. Union must not advance
            # from the faster Source, even though it has already delivered data.
            wait(lambda:seen(22,BASE+9000),40)
            cut=saved(f,job)
            p=json.loads(json.loads(pathlib.Path(cut['location']).read_text())['payload'])
            assert p['version']==10 and p['state']['watermark']==BASE+9000
            assert [c['watermark'] for c in p['stream_cut']['inputs']]==[BASE+14000,BASE+9000],p['stream_cut']
            for partition in [0,1]:produce(b,2,74,1,partition=partition)
            wait(lambda:seen(24,BASE+14000),40)
            if mode=='durable-pipeline':
                state['armed']=True
                op=f.api('/jobs/'+job+'/actions',{'action':'savepoint'},202)
                assert held.wait(20)
                decided=json.loads(json.loads(pathlib.Path(state['point']['location']).read_text())['payload'])
                assert decided['prepared_sink']['kind']=='kafka' and decided['version']==10
                stop_coordinator(f,True);release.set()
                produce(a,2,13,1,partition=0)
                f.coordinator,f.endpoint=f.start(*args)
                recovered=wait(lambda:seen(25,BASE+14000,1),45)
                assert recovered['restart_count']==1,recovered
                assert f.api('/operations/'+op['id'])['state'] in ['succeeded','recovery_required']
            else:
                cut=saved(f,job,'stop');wait(lambda:f.job(job,'stopped'))
                produce(a,2,13,1,partition=0)
                job=f.api('/jobs/restore',{'location':cut['location']},202)['job_ids'][0]
                wait(lambda:seen(25,BASE+14000,1),40)
            # id13 belongs to four cumulative endpoints: 14 is already closed,
            # while 16/18/20 remain open and must survive the restored state.
            for t in [a,b]:
                for partition in [0,1]:produce(t,2,80,1,partition=partition)
            wait(lambda:seen(29,BASE+20000,1),40)
            cut=saved(f,job,'stop');wait(lambda:f.job(job,'stopped'))
            job=f.api('/jobs/restore',{'location':cut['location']},202)['job_ids'][0]
            wait(lambda:seen(29,BASE+20000,1),40)
            saved(f,job,'stop');wait(lambda:f.job(job,'stopped'))
            read=f"SET 'execution.runtime-mode'='batch';CREATE TABLE r(src INT,id BIGINT,ws TIMESTAMP(3),we TIMESTAMP(3),n BIGINT,mean BIGINT) WITH ('connector'='kafka','topic'='{out}','properties.bootstrap.servers'='{brokers}','scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset','properties.isolation.level'='read_committed','format'='json');SELECT * FROM r"
            read_job=f.submit(read);done=wait(lambda:f.job(read_job),40)
            actual=collections.Counter((int(r[0]),int(r[1]),ms(r[2]),ms(r[3]),int(r[4]),int(r[5])) for r in done['rows'])
            expected=collections.Counter()
            for src in [1,2]:
                for n in range(1,11):
                    begin=n//10*10000
                    for end in range((n//2+1)*2000,begin+10001,2000):expected[(src,n,BASE+begin,BASE+end,1,n)]+=1
            for end in [16000,18000,20000]:expected[(1,13,BASE+10000,BASE+end,1,13)]+=1
            assert actual==expected,(mode,actual-expected,expected-actual)
            assert sum(actual.values())==63
            f.record()
            evidence.append(f'real Worker22 relational CUMULATE ({mode}): two Source/four partition watermarks align at minimum 9s while one Source reaches 14s; CPF10 restores 14s and late id13 drops only endpoint14, enters16/18/20; read_committed exactly63 windows without duplicate commits'+('; actual Coordinator SIGKILL at unreported decision includes a late message appended while down' if mode=='durable-pipeline' else ''))
            print('Kafka relational time',mode,'63 exact windows; minimum watermark and restored partial lateness passed',flush=True)
    return evidence
