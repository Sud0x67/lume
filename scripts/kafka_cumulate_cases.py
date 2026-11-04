"""Real Kafka partition watermarks, CUMULATE state and transactional publication."""
import collections,contextlib,datetime,json,pathlib,signal,threading
from concurrent_relational_acceptance import fixture,wait
from explain_acceptance import start
from disposal_acceptance import saved

def ms(s):return int(datetime.datetime.fromisoformat(s).replace(tzinfo=datetime.timezone.utc).timestamp()*1000)
def run(root,brokers,topic,produce,*,fractional=False):
 evidence=[]
 for mode in (['whole','pipeline','durable-pipeline'] if fractional else ['whole','pipeline','durable-pipeline','partial-late-pipeline','raw-late-pipeline']):
  gate=threading.Event();release=threading.Event();lock=threading.Lock();state={'armed':False}
  def hook(deployment,reply,f,server):
   for frame in reply.get('receipt',reply).get('events',[]):
    event=frame['event'];point=event.get('payload',{})
    with lock:
     hit=state['armed'] and event['type']=='decided' and point.get('kind')=='savepoint' and int(point.get('source_offset',0))>0
     if hit:state['armed']=False;state['point']=point
    if hit:gate.set();release.wait(20);return False
   return True
  with fixture(root,('kafka-interval-' if fractional else 'kafka-cumulate-')+mode,rpc_version=19,on_exchange=hook) as f,contextlib.ExitStack() as releases:
   releases.callback(release.set);args=start(f,'pipeline' if mode in ['partial-late-pipeline','raw-late-pipeline'] else mode)
   if mode=='durable-pipeline':
    f.coordinator.send_signal(signal.SIGINT);f.coordinator.wait(timeout=15);args+=['--restart-attempts','3','--restart-delay-ms','10'];f.coordinator,f.endpoint=f.start(*args)
   prefix='iv' if fractional else 'cw';wm="ts-INTERVAL '0:00.125999' MINUTE TO SECOND" if fractional else 'ts';source,output,markers=[prefix+'-'+mode+'-'+s for s in ['input','output','markers']];topic(source);topic(output);topic(markers,partitions=1,compact=True)
   initial=10 if mode in ['partial-late-pipeline','raw-late-pipeline'] else 20;produce(source,2,1,initial)
   ddl=f"CREATE TABLE s(id BIGINT,ts TIMESTAMP(3),WATERMARK FOR ts AS {wm}) WITH ('connector'='kafka','topic'='{source}','properties.bootstrap.servers'='{brokers}','scan.startup.mode'='earliest-offset','format'='json');CREATE TABLE o(id BIGINT,ws TIMESTAMP(3),we TIMESTAMP(3),n BIGINT,mean BIGINT) WITH ('connector'='kafka','topic'='{output}','properties.bootstrap.servers'='{brokers}','format'='json','sink.delivery-guarantee'='exactly-once','sink.transactional-id-prefix'='{prefix}-{mode}','lume.kafka.commit-marker-topic'='{markers}');"
   query="INSERT INTO o SELECT id,window_start,window_end,COUNT(*),AVG(id) FROM TABLE(CUMULATE(TABLE s,DESCRIPTOR(ts),INTERVAL '2' SECOND,INTERVAL '10' SECOND)) WHERE id<=40 GROUP BY id,window_start,window_end"
   if fractional:query=query.replace("INTERVAL '2' SECOND,INTERVAL '10' SECOND","INTERVAL + '0.250' SECOND,INTERVAL '0 00:00:01.000000' DAY TO SECOND,INTERVAL - '0:00.125999' MINUTE TO SECOND")
   if mode=='raw-late-pipeline':query="INSERT INTO o SELECT id,window_start,window_end,CAST(1 AS BIGINT),id FROM TABLE(CUMULATE(TABLE s,DESCRIPTOR(ts),INTERVAL '2' SECOND,INTERVAL '10' SECOND)) WHERE id<=40"
   job=f.submit("SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='4194304';SET 'execution.checkpointing.interval'='60 s';"+ddl+query)
   wait(lambda:(lambda j:j if j['metrics']['input_rows']==str(initial) else None)(f.api('/jobs/'+job)),40)
   if mode in ['partial-late-pipeline','raw-late-pipeline']:
    for partition in [0,1]:produce(source,2,74,1,partition=partition)
    wait(lambda:(lambda j:j if j['metrics']['input_rows']=='12' and j['metrics']['watermark'] is not None and int(j['metrics']['watermark'])>=1735689614000 else None)(f.api('/jobs/'+job)),40)
   if mode=='durable-pipeline':
    state['armed']=True;f.api('/jobs/'+job+'/actions',{'action':'savepoint'},202);assert gate.wait(20)
    snapshot=json.loads(json.loads(pathlib.Path(state['point']['location']).read_text())['payload']);assert snapshot['plan']['wire_version']==5 and snapshot['prepared_sink']['kind']=='kafka'
    assert f.coordinator.poll() is None;f.coordinator.kill();f.coordinator.wait(timeout=15);release.set();f.coordinator,f.endpoint=f.start(*args)
    wait(lambda:(lambda j:j if j['state']=='running' and j['metrics']['input_rows']=='20' and j['restart_count']==1 else None)(f.api('/jobs/'+job)),45)
   else:
    point=saved(f,job,'stop');wait(lambda:f.job(job,'stopped'));job=f.api('/jobs/restore',{'location':point['location']},202)['job_ids'][0]
    wait(lambda:(lambda j:j if j['state']=='running' and j['metrics']['input_rows']==str(12 if mode in ['partial-late-pipeline','raw-late-pipeline'] else 20) else None)(f.api('/jobs/'+job)),40)
   if mode in ['partial-late-pipeline','raw-late-pipeline']:
    produce(source,2,13,1,partition=0)
    wait(lambda:(lambda j:j if j['metrics']['input_rows']=='13' and j['metrics']['late_rows']==('0' if mode=='raw-late-pipeline' else '1') else None)(f.api('/jobs/'+job)),40)
    for partition in [0,1]:produce(source,2,80,1,partition=partition)
    total=15
   else:
    produce(source,2,21,20)
    wait(lambda:(lambda j:j if j['metrics']['input_rows']=='40' else None)(f.api('/jobs/'+job)),40)
    for partition in [0,1]:produce(source,2,50,1,partition=partition)
    total=42
   wait(lambda:(lambda j:j if j['metrics']['input_rows']==str(total) else None)(f.api('/jobs/'+job)),40)
   point=saved(f,job,'stop');wait(lambda:f.job(job,'stopped'))
   # An additional original-cut restore commits no new business records.
   restored=f.api('/jobs/restore',{'location':point['location']},202)['job_ids'][0]
   wait(lambda:(lambda j:j if j['state']=='running' and j['metrics']['input_rows']==str(total) else None)(f.api('/jobs/'+restored)),40);saved(f,restored,'stop');wait(lambda:f.job(restored,'stopped'))
   read=f"SET 'execution.runtime-mode'='batch';CREATE TABLE r(id BIGINT,ws TIMESTAMP(3),we TIMESTAMP(3),n BIGINT,mean BIGINT) WITH ('connector'='kafka','topic'='{output}','properties.bootstrap.servers'='{brokers}','scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset','properties.isolation.level'='read_committed','format'='json');SELECT * FROM r"
   read_job=f.submit(read);result=wait(lambda:f.job(read_job),40)
   actual=collections.Counter((int(r[0]),ms(r[1]),ms(r[2]),int(r[3]),int(r[4])) for r in result['rows']);expected=collections.Counter()
   for n in range(1,11 if mode in ['partial-late-pipeline','raw-late-pipeline'] else 41):
    t=1735689600000+n*1000;begin=t//10000*10000
    if fractional:
     begin=(t+125)//1000*1000-125
     for end in range(begin+250,begin+1001,250):expected[(n,begin,end,1,n)]+=1
    else:
     for end in range((t//2000+1)*2000,begin+10001,2000):expected[(n,begin,end,1,n)]+=1
   if mode in ['partial-late-pipeline','raw-late-pipeline']:
    for end in ([14,16,18,20] if mode=='raw-late-pipeline' else [16,18,20]):expected[(13,1735689610000,1735689600000+end*1000,1,13)]+=1
   assert actual==expected,(mode,actual-expected,expected-actual)
   f.record();evidence.append(f'real v19 {"fractional interval" if fractional else "CUMULATE"} Kafka ({mode}): two partition Watermarks and disk state survive original-cut restore; read_committed has exactly {sum(expected.values())} expected window rows without duplicate commits'+('; a raw TVF forwards all four assigned endpoints even behind the Watermark' if mode=='raw-late-pipeline' else '; a late event drops only its closed endpoint and still enters three open cumulative endpoints' if mode=='partial-late-pipeline' else '; includes incomplete final intervals and preserved integer AVG'))
   print('Kafka '+('fractional interval ' if fractional else 'CUMULATE ')+mode+' passed',flush=True)
 return evidence
