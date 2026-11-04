"""Live Kafka savepoint disposal preserves committed output and new writer ownership."""
import json
import pathlib
import threading
from concurrent_relational_acceptance import fixture,wait
from explain_acceptance import start
from disposal_acceptance import saved,dispose


def run(root,brokers,topic,produce):
    evidence=[]
    for mode in ['whole','pipeline','lost-reply']:
        lost=threading.Event()
        def maintenance(phase,body,reply,f,server):
            if mode=='lost-reply' and phase=='after' and not lost.is_set() and reply.get('version')==18:
                lost.set();return False
        with fixture(root,'kafka-disposal-'+mode,rpc_version=18,on_maintenance=maintenance) as f:
            start(f,'pipeline' if mode=='pipeline' else 'whole')
            source,output,markers=[f'disposal-{mode}-{p}' for p in ['input','output','markers']]
            topic(source);topic(output);topic(markers,partitions=1,compact=True)
            produce(source,2,1,20)
            source_sql=f"CREATE TABLE s(id BIGINT) WITH ('connector'='kafka','topic'='{source}','properties.bootstrap.servers'='{brokers}','scan.startup.mode'='earliest-offset','format'='json');"
            sink_sql=f"CREATE TABLE o(id BIGINT) WITH ('connector'='kafka','topic'='{output}','properties.bootstrap.servers'='{brokers}','format'='json','sink.delivery-guarantee'='exactly-once','sink.transactional-id-prefix'='disposal-{mode}','lume.kafka.commit-marker-topic'='{markers}');"
            job=f.submit("SET 'execution.checkpointing.interval'='60 s';"+source_sql+sink_sql+'INSERT INTO o SELECT id FROM s')
            wait(lambda:(lambda j:j if j['metrics']['input_rows']=='20' else None)(f.api('/jobs/'+job)),40)
            first=saved(f,job);second=saved(f,job)
            payload=json.loads(json.loads(pathlib.Path(first['location']).read_text())['payload'])
            assert payload['prepared_sink']['kind']=='kafka',payload
            journal=pathlib.Path(payload['prepared_sink']['handle']['journal'])
            assert journal.is_file()
            if mode=='lost-reply':
                rejected=dispose(f,first,'kafka-release',500);assert rejected['code']=='Io' and lost.is_set()
            receipt=dispose(f,first,'kafka-release');assert receipt==dispose(f,first,'kafka-release')
            assert not journal.exists() and not pathlib.Path(first['location']).exists() and int(receipt['reclaimed_files'])>=2
            produce(source,2,21,20)
            wait(lambda:(lambda j:j if j['metrics']['input_rows']=='40' else None)(f.api('/jobs/'+job)),40)
            stopped=saved(f,job,'stop')
            wait(lambda:(lambda j:j if j['state']=='stopped' else None)(f.api('/jobs/'+job)))
            restored=f.api('/jobs/restore',{'location':stopped['location']},202)['job_ids'][0]
            wait(lambda:(lambda j:j if j['state']=='running' and j['metrics']['input_rows']=='40' else None)(f.api('/jobs/'+restored)),40)
            # Release an older point immediately after restoration, before any
            # new checkpoint can refresh the new writer's maintenance handle.
            after_restore=dispose(f,second,'new-writer-release')
            assert after_restore['state']=='disposed' and not pathlib.Path(second['location']).exists()
            f.api('/jobs/'+restored+'/actions',{'action':'cancel'},202);wait(lambda:f.job(restored,'cancelled'))
            read=f"SET 'execution.runtime-mode'='batch';CREATE TABLE r(id BIGINT) WITH ('connector'='kafka','topic'='{output}','properties.bootstrap.servers'='{brokers}','scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset','properties.isolation.level'='read_committed','format'='json');SELECT id FROM r ORDER BY id"
            read_job=f.submit(read);result=wait(lambda:f.job(read_job),40)
            assert result['rows']==[[str(n)] for n in range(1,41)],result
            f.record()
            evidence.append(f'real v18 Kafka manual disposal ({mode}): release committed old journal under the live writer lease; stable receipt after lost reply; latest source offsets restore on the new writer, release another older point before a new checkpoint, and read_committed contains ids 1..40 exactly once')
            print('Kafka savepoint disposal '+mode+' passed',flush=True)
    return evidence
