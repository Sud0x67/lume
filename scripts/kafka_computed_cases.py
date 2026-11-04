"""Derived Kafka event time and writable physical columns, using a real broker."""
import json,pathlib
def run(root,brokers,topic,produce,submit,job_when,api):
    topic('computed-input');topic('computed-output');topic('computed-markers',partitions=1,compact=True)
    ddl=f"CREATE TABLE events(et AS CAST(ts AS TIMESTAMP(3)),v AS amount*2,ts STRING,amount DECIMAL(18,2),id BIGINT,WATERMARK FOR et AS et) WITH ('connector'='kafka','topic'='computed-input','properties.bootstrap.servers'='{brokers}','format'='json','scan.startup.mode'='earliest-offset');"
    sql="SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='4194304';SET 'execution.checkpointing.interval'='100 ms';"+ddl+"SELECT window_start,window_end,COUNT(*),SUM(v) FROM TABLE(TUMBLE(TABLE events,DESCRIPTOR(et),INTERVAL '10' SECOND)) GROUP BY window_start,window_end"
    id=submit(sql);job_when(id,lambda j:j['state']=='running')
    produce('computed-input',2,20,1,partition=0)
    j=job_when(id,lambda j:j['metrics']['input_rows']=='1');assert j['metrics']['watermark'] is None and not j['rows'],j
    produce('computed-input',2,1,1,partition=1)
    j=job_when(id,lambda j:j['metrics']['input_rows']=='2');assert not j['rows'] and j['metrics']['late_rows']=='0',j
    api('/jobs/'+id+'/actions',{'action':'stop'},202);stopped=job_when(id,lambda j:j['state']=='stopped')
    id=api('/jobs/restore',{'location':stopped['checkpoints'][-1]['location']},202)['job_ids'][0];job_when(id,lambda j:j['state']=='running')
    produce('computed-input',2,20,1,partition=1)
    j=job_when(id,lambda j:j['metrics']['input_rows']=='3' and len(j['rows'])==1)
    assert j['rows'][0][2:]==['1','0.20'] and j['metrics']['late_rows']=='0',j
    api('/jobs/'+id+'/actions',{'action':'stop'},202);stopped=job_when(id,lambda j:j['state']=='stopped')
    snapshot=json.loads(json.loads(pathlib.Path(stopped['checkpoints'][-1]['location']).read_text())['payload'])
    assert snapshot['version']==4 and len({p['max_event'] for p in snapshot['state']['source']['kafka']['partitions']})==1,snapshot
    assert all(p['max_event'] is not None for p in snapshot['state']['source']['kafka']['partitions'])
    evidence=['real Kafka computed event time is evaluated before partition Watermarks; slow partition gates the window, v4 Stop/Restore preserves both derived progress and pending decimal state, and the old event closes exactly once with SUM=0.20']
    bounded=ddl.replace("'earliest-offset'","'earliest-offset','scan.bounded.mode'='latest-offset'")
    sink=f"CREATE TABLE output(id BIGINT,audit AS id+1) WITH ('connector'='kafka','topic'='computed-output','properties.bootstrap.servers'='{brokers}','format'='json','sink.delivery-guarantee'='exactly-once','sink.transactional-id-prefix'='lume-computed','lume.kafka.commit-marker-topic'='computed-markers');"
    j=job_when(submit("SET 'execution.runtime-mode'='batch';"+bounded+sink+'INSERT INTO output SELECT id FROM events'),lambda j:j['state']=='succeeded')
    replay=api('/jobs/restore',{'location':j['checkpoints'][-1]['location']},202)['job_ids'][0];job_when(replay,lambda j:j['state']=='succeeded')
    read=f"SET 'execution.runtime-mode'='batch';CREATE TABLE result(id BIGINT,audit BIGINT) WITH ('connector'='kafka','topic'='computed-output','properties.bootstrap.servers'='{brokers}','format'='json','scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset','properties.isolation.level'='read_committed');SELECT id,audit FROM result ORDER BY id"
    physical=job_when(submit(read),lambda j:j['state']=='succeeded');assert physical['rows']==[['1',None],['20',None],['20',None]],physical
    evidence.append('transactional Kafka Sink writes only physical columns of a computed-column table; Final replay retains exactly the three original committed records (including the intentional repeated id) and no audit field')
    return evidence
