"""Regular incremental Join over two Kafka Sources and one transactional Sink."""
import collections,contextlib,threading
from concurrent_relational_acceptance import fixture,wait
from disposal_acceptance import saved
from multi_source_network_acceptance import configured
from stream_union_acceptance import stop_coordinator
from stream_join_acceptance import payload


def run(root,brokers,topic,produce):
    evidence=[]
    for mode in ['whole','pipeline','durable-pipeline']:
        state={'armed':False};held,release,lock=threading.Event(),threading.Event(),threading.Lock()
        def hook(deployment,reply,f,server):
            for frame in reply.get('receipt',reply).get('events',[]):
                event=frame['event'];point=event.get('payload',{})
                with lock:
                    hit=state['armed'] and event['type']=='decided' and point.get('kind')=='savepoint' and int(point['source_offset'])==48
                    if hit:state['armed'],state['point']=False,point
                if hit:held.set();release.wait(20);return False
            return True
        with fixture(root,'kafka-stream-join-'+mode,workers=3,slots=4,rpc_version=24,on_exchange=hook) as f,contextlib.ExitStack() as releases:
            releases.callback(release.set);args=configured(f,mode,restart=mode=='durable-pipeline')
            a,b,out,markers=['sj-'+mode+'-'+s for s in ['a','b','out','markers']]
            for name in [a,b,out]:topic(name)
            topic(markers,partitions=1,compact=True)
            for name in [a,b]:produce(name,2,1,10)
            sources=''.join(f"CREATE TABLE {table}(id BIGINT,k AS id%4) WITH ('connector'='kafka','topic'='{name}','properties.bootstrap.servers'='{brokers}','scan.startup.mode'='earliest-offset','properties.isolation.level'='read_committed','format'='json');" for name,table in [(a,'a'),(b,'b')])
            sink=f"CREATE TABLE o(a BIGINT,b BIGINT) WITH ('connector'='kafka','topic'='{out}','properties.bootstrap.servers'='{brokers}','format'='json','sink.delivery-guarantee'='exactly-once','sink.transactional-id-prefix'='sj-{mode}','lume.kafka.commit-marker-topic'='{markers}');"
            sql="SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='4194304';SET 'execution.checkpointing.interval'='60 s';"+sources+sink+'INSERT INTO o SELECT a.id,b.id FROM a JOIN b ON a.k=b.k'
            job=f.submit(sql)
            def reached(job,rows,pairs):
                j=f.api('/jobs/'+job);assert j['state']!='failed',j.get('error')
                return j if j['metrics']['input_rows']==str(rows) and j['metrics']['output_rows']==str(pairs) else None
            wait(lambda:reached(job,20,26),40)
            point=saved(f,job,'stop');wait(lambda:f.job(job,'stopped'));p=payload(point)
            assert p['join_state']['produced']==26 and p['stream_cut']['input_rows']==20
            restored=f.api('/jobs/restore',{'location':point['location']},202)['job_ids'][0]
            for name in [a,b]:produce(name,2,11,14)
            wait(lambda:reached(restored,48,144),40)
            total=24
            if mode=='durable-pipeline':
                state['armed']=True;f.api('/jobs/'+restored+'/actions',{'action':'savepoint'},202);assert held.wait(20)
                decided=payload(state['point']);assert decided['join_state']['produced']==144 and decided['stream_cut']['input_rows']==48;stop_coordinator(f,True)
                for name in [a,b]:produce(name,2,25,4)
                release.set();f.coordinator,f.endpoint=f.start(*args)
                wait(lambda:reached(restored,56,196),45);total=28
                assert f.api('/jobs/'+restored)['restart_count']==1
            point=saved(f,restored,'stop');wait(lambda:f.job(restored,'stopped'));p=payload(point)
            assert p['stream_cut']['input_rows']==total*2 and p['join_state']['produced']==total*total//4
            assert len(p['stream_cut']['inputs'])==2 and all(len(i['state']['kafka']['partitions'])==2 for i in p['stream_cut']['inputs'])
            for _ in range(2):
                replay=f.api('/jobs/restore',{'location':point['location']},202)['job_ids'][0]
                wait(lambda:reached(replay,total*2,total*total//4),35)
                point=saved(f,replay,'stop');wait(lambda:f.job(replay,'stopped'))
            read=f"SET 'execution.runtime-mode'='batch';CREATE TABLE r(a BIGINT,b BIGINT) WITH ('connector'='kafka','topic'='{out}','properties.bootstrap.servers'='{brokers}','scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset','properties.isolation.level'='read_committed','format'='json');SELECT * FROM r"
            read_job=f.submit(read);done=wait(lambda:f.job(read_job),35)
            actual=collections.Counter(tuple(map(int,r)) for r in done['rows'])
            expected=collections.Counter((x,y) for x in range(1,total+1) for y in range(1,total+1) if x%4==y%4)
            assert actual==expected,(mode,actual-expected,expected-actual)
            f.record()
            evidence.append(f'Worker24 incremental Join ({mode}): two Source/four partition cuts and CPF12 disk state retain duplicate-key multiplicity; Stop at 20 raw/26 derived rows, restore and append; repeated restored Stop commits no duplicate output; read_committed exactly{total*total//4} matching pairs'+('; Coordinator SIGKILL at unreported decision accepts records appended while down' if mode=='durable-pipeline' else ''))
            print('Kafka incremental Join',mode,'exactly'+str(total*total//4),'pairs passed',flush=True)
    return evidence
