"""Plan7 batch stages: fixed Kafka offsets, CUMULATE and one final transaction."""
import collections
import contextlib
import json
import pathlib
import shutil
import threading
from concurrent_relational_acceptance import fixture,wait
from shared_cte_acceptance import stage,coordinator
from kafka_relational_time_cases import ms,BASE


def run(root,brokers,topic,produce):
    evidence=[]
    for mode in ['rematerialize','decision','committed']:
        injected=threading.Event();target={}
        a,b,out,markers=['brt-'+mode+'-'+s for s in ['a','b','out','markers']]
        for name in [a,b,out]:topic(name)
        topic(markers,partitions=1,compact=True)
        for name in [a,b]:produce(name,2,1,20)
        def deploy(request,f,server):
            if mode!='rematerialize' or injected.is_set() or stage(request)!=target.get('final'):return
            injected.set();folder=pathlib.Path(request['base']['checkpoint_root'])/request['base']['job_id']/'relations'
            for path in folder.glob('stage-*/sealed.json'):
                artifact=json.loads(json.loads(path.read_text())['payload']);assert artifact['version']==7
                data=artifact['data'];files=[data['table']] if 'table' in data else data.get('hash',[])
                for file in files:(path.parent/file['file']).write_bytes(b'corrupt')
            produce(a,2,21,10)
        def exchange(request,reply,f,server):
            if mode=='rematerialize' or injected.is_set() or stage(request)!=target.get('final'):return True
            kind='decided' if mode=='decision' else 'committed'
            if not any(e['event']['type']==kind for e in reply.get('receipt',reply).get('events',[])):return True
            injected.set();server.worker.kill();server.worker.wait(timeout=5)
            shutil.rmtree(pathlib.Path(request['base']['checkpoint_root'])/request['base']['job_id']/'relations')
            return False
        with fixture(root,'kafka-batch-rel-time-'+mode,workers=2,slots=1,rpc_version=23,on_deploy=deploy,on_exchange=exchange) as f:
            # Zero-budget final reconciliation is independent of graph retries.
            import signal
            f.coordinator.send_signal(signal.SIGINT);f.coordinator.wait(timeout=10)
            f.coordinator,f.endpoint=f.start(*coordinator(f,2 if mode=='rematerialize' else 0))
            sources=''.join(f"CREATE TABLE {table}(id BIGINT,ts TIMESTAMP(3)) WITH ('connector'='kafka','topic'='{name}','properties.bootstrap.servers'='{brokers}','scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset','properties.isolation.level'='read_committed','format'='json');" for name,table in [(a,'a'),(b,'b')])
            sink=f"CREATE TABLE o(ws TIMESTAMP(3),we TIMESTAMP(3),n BIGINT,total BIGINT) WITH ('connector'='kafka','topic'='{out}','properties.bootstrap.servers'='{brokers}','format'='json','sink.delivery-guarantee'='exactly-once','sink.transactional-id-prefix'='brt-{mode}','lume.kafka.commit-marker-topic'='{markers}');"
            query="INSERT INTO o WITH c AS (SELECT id,ts FROM a UNION ALL SELECT id,ts FROM b) SELECT DISTINCT window_start,window_end,COUNT(*),SUM(id) FROM TABLE(CUMULATE(TABLE c,DESCRIPTOR(ts),INTERVAL '2' SECOND,INTERVAL '10' SECOND)) GROUP BY window_start,window_end"
            sql="SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';SET 'lume.memory.limit'='4194304';"+sources+sink+query
            explanation=f.api('/sql/explain',{'sql':sql})['plans'][0]
            target['final']=int(next(n['id'] for n in explanation['nodes'] if n['label']=='Finalize').split('-')[-1])
            job=f.submit(sql);done=wait(lambda:f.job(job),90)
            assert injected.is_set() and done['metrics']['input_rows']=='40' and done['metrics']['output_rows']=='15',done
            if mode!='rematerialize':assert done['batch_recovery']['retries']==0
            point=done['checkpoints'][-1];payload=json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload'])
            assert payload['version']==11 and payload['plan']['wire_version']==7
            cut=payload['relation_cut'];assert cut['input_rows']==40 and len(cut['inputs'])==2
            assert all(sum(int(p['next_offset']) for p in leaf['state']['kafka']['partitions'])==20 for leaf in cut['inputs']),cut
            produce(b,2,21,10)
            folder=f.root/'state/checkpoints'/job/'relations'
            if folder.exists():shutil.rmtree(folder)
            for _ in range(2):
                restored_id=f.api('/jobs/restore',{'location':point['location']},202)['job_ids'][0]
                replay=wait(lambda:f.job(restored_id),45)
                assert replay['rows']==done['rows'] and replay['metrics']['input_rows']=='40'
            read=f"SET 'execution.runtime-mode'='batch';CREATE TABLE r(ws TIMESTAMP(3),we TIMESTAMP(3),n BIGINT,total BIGINT) WITH ('connector'='kafka','topic'='{out}','properties.bootstrap.servers'='{brokers}','scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset','properties.isolation.level'='read_committed','format'='json');SELECT * FROM r"
            read_job=f.submit(read);result=wait(lambda:f.job(read_job),40)
            actual=collections.Counter((ms(r[0]),ms(r[1]),int(r[2]),int(r[3])) for r in result['rows'])
            groups=collections.defaultdict(list)
            for _ in range(2):
                for n in range(1,21):
                    start=n//10*10
                    for end in range(n//2*2+2,start+11,2):groups[(start,end)].append(n)
            want=collections.Counter((BASE+s*1000,BASE+e*1000,len(ns),sum(ns)) for (s,e),ns in groups.items())
            assert actual==want and sum(actual.values())==15,(mode,actual,want)
            f.record(allow_stopped=mode!='rematerialize')
            evidence.append(f'Worker23 batch relational CUMULATE ({mode}): two Sources/four partitions retain original 40-row bounds; profile7, journal11 and CPF11; '+('corrupt artifacts rematerialize without later messages' if mode=='rematerialize' else f'Worker SIGKILL at {mode} with zero retry budget reconciles final commit')+'; terminal replay twice after removing all private artifacts; read_committed exactly15 windows without duplicate commits')
            print('Kafka batch relational time',mode,'exactly15 committed windows passed',flush=True)
    return evidence
