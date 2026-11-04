#!/usr/bin/env python3
"""Real isolated Kafka, raw33 Workers, partition cuts and durable keyed SQL."""
import base64
import collections
import json
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import tempfile
import time
import uuid
from keyed_worker_acceptance import Fleet,ROOT,OUT,ObservationExpired,wait,decision,sha,request,QUERY
from durable_keyed_acceptance import coordinator
from change_task_acceptance import physical
from kafka_acceptance import IMAGE


class Broker:
    def __init__(self,root):
        self.root=root;self.cid=None;self.name='lume-keyed-kafka-'+uuid.uuid4().hex[:12];self.records=[];self.serial=0
    def command(self,args):
        index=self.serial;self.serial+=1;log=self.root/f'broker-command-{index}.log'
        with log.open('w') as output:
            p=subprocess.Popen(args,stdout=output,stderr=subprocess.STDOUT,text=True)
            try:p.wait(timeout=35)
            except subprocess.TimeoutExpired:raise ObservationExpired(f'broker command still live pid={p.pid} argv={args}')
        assert p.returncode==0,(args,log.read_text())
        return log.read_text().strip()
    def start(self):
        with socket.socket() as sock:sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
        self.address=f'127.0.0.1:{port}'
        env={'CLUSTER_ID':base64.urlsafe_b64encode(uuid.uuid4().bytes).decode().rstrip('='),'KAFKA_NODE_ID':'1','KAFKA_PROCESS_ROLES':'broker,controller',
             'KAFKA_LISTENERS':'INTERNAL://:9092,EXTERNAL://:9094,CONTROLLER://:9093','KAFKA_ADVERTISED_LISTENERS':f'INTERNAL://localhost:9092,EXTERNAL://{self.address}',
             'KAFKA_LISTENER_SECURITY_PROTOCOL_MAP':'INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT','KAFKA_INTER_BROKER_LISTENER_NAME':'INTERNAL',
             'KAFKA_CONTROLLER_LISTENER_NAMES':'CONTROLLER','KAFKA_CONTROLLER_QUORUM_VOTERS':'1@localhost:9093','KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR':'1',
             'KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR':'1','KAFKA_TRANSACTION_STATE_LOG_MIN_ISR':'1','KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS':'0',
             'KAFKA_AUTO_CREATE_TOPICS_ENABLE':'false','KAFKA_HEAP_OPTS':'-Xms256m -Xmx512m'}
        args=['docker','run','--pull','never','--rm','-d','--name',self.name,'--label','lume.acceptance='+self.name,'--memory','1g','--cpus','2','-p',f'127.0.0.1:{port}:9094']
        for k,v in env.items():args+=['-e',f'{k}={v}']
        self.cid=self.command([*args,IMAGE]).splitlines()[-1]
        info=json.loads(self.command(['docker','inspect',self.cid]))[0]
        assert info['Id']==self.cid and info['Config']['Labels']['lume.acceptance']==self.name and info['Config']['Image']==IMAGE
        self.info=info;(self.root/'broker.json').write_text(json.dumps(info,indent=2))
        def ready():
            p=subprocess.run(['docker','exec',self.cid,'/opt/kafka/bin/kafka-topics.sh','--bootstrap-server','localhost:9092','--list'],capture_output=True,text=True)
            return p.returncode==0
        wait(ready,90)
    def topic(self,name,partitions,alter=False):
        self.command(['docker','exec',self.cid,'/opt/kafka/bin/kafka-topics.sh','--bootstrap-server','localhost:9092',*(['--alter'] if alter else ['--create','--replication-factor','1']),'--topic',name,'--partitions',str(partitions)])
    def produce(self,topic,partitions,start,rows,mode='normal',fixed='all'):
        path=self.root/f'produced-{len(self.records)}.json'
        self.command([str(self.root/'kafka-fixture'),self.address,topic,str(partitions),str(start),str(rows),mode,str(fixed),str(path)])
        result=json.loads(path.read_text());assert len(result['records'])==rows
        self.records.append(result);(self.root/'producer-ledger.json').write_text(json.dumps(self.records,indent=2))
        return result
    def close(self):
        if self.cid:
            info=json.loads(subprocess.check_output(['docker','inspect',self.cid],text=True))[0]
            assert info['Id']==self.cid and info['Config']['Labels']['lume.acceptance']==self.name and info['Config']['Image']==IMAGE
            subprocess.run(['docker','rm','-f',self.cid],check=True,capture_output=True)
            (self.root/'broker-retired.json').write_text(json.dumps({'id':self.cid,'label':self.name,'removed':True}))


def text(broker,a,b,bounded=False,start='earliest-offset',p=3):
    settings=f"SET 'parallelism.default'='{p}';SET 'lume.memory.limit'='201326592';SET 'lume.state.backend'='disk';SET 'lume.state.cache.bytes'='65536';"
    ddl=''.join(f"CREATE TABLE {table}(id BIGINT,k AS id%4,v AS CAST(1 AS BIGINT)) WITH('connector'='kafka','topic'='{topic}','properties.bootstrap.servers'='{broker.address}','format'='json','scan.startup.mode'='{start}','properties.isolation.level'='read_committed','scan.topic-partition-discovery.interval'='50 ms'{",'scan.bounded.mode'='latest-offset'" if bounded is True or isinstance(bounded,set) and topic in bounded else ''});" for table,topic in [('a',a),('b',b)])
    return settings+ddl+QUERY


def source_cuts(d):return [p['state']['source']['cut'] for p in d['prepared'] if 'source' in p['state']]


def selected_ids(d,ledger):
    location=Path(d['location']) if 'location' in d else None
    assert location is not None
    zero=decision(location.parent/'keyed-sql-00000000000000000001.json')
    results=[]
    for cut,initial in zip(source_cuts(d),source_cuts(zero)):
        state=cut['state']['kafka'];assert state and state['cluster_id']
        starts={p['partition']:p['next_offset'] for p in initial['state']['kafka']['partitions']}
        ends={p['partition']:p['next_offset'] for p in state['partitions']}
        ids=[r['id'] for batch in ledger if batch['topic']==state['topic'] for r in batch['records'] if r['visible'] and r['partition'] in ends and starts.get(r['partition'],0)<=r['offset']<ends[r['partition']]]
        assert len(ids)==cut['delivered']==cut['state']['offset'],(state,ids,cut['delivered'])
        results.append(ids)
    return results


def expected(left,right):
    a=collections.Counter(i%4 for i in left);b=collections.Counter(i%4 for i in right)
    return collections.Counter({(k,b[k] if b[k] else 1,a[k]*b[k] if a[k] and b[k] else a[k] if a[k] else None):1 for k in a.keys()|b.keys()})


def verify_job(job,ledger):
    location=job['checkpoints'][-1]['location'];d=decision(location);d['location']=location
    ids=selected_ids(d,ledger);want=expected(*ids)
    actual,count=physical(job['output_files']);assert actual==want,(actual,want)
    assert collections.Counter(tuple(None if v is None else int(v) for v in row) for row in job['rows'])==want
    assert int(job['metrics']['input_rows'])==sum(map(len,ids))
    output=next(p['state']['stage']['output'] for p in d['prepared'] if 'stage' in p['state'] and p['state']['stage']['output'])
    assert count==int(job['metrics']['output_rows'])==output['flow']['count']
    assert len(job['checkpoints'][-1]['source_partitions'])==sum(len(s['state']['kafka']['partitions']) for s in source_cuts(d))
    actual_positions={(p['source'],p['partition']):(int(p['next_offset']),None if p['stop_offset'] is None else int(p['stop_offset'])) for p in job['checkpoints'][-1]['source_partitions']}
    expected_positions={(s['path']+':'+s['state']['kafka']['topic'],p['partition']):(p['next_offset'],p['stop_offset']) for s in source_cuts(d) for p in s['state']['kafka']['partitions']}
    assert actual_positions==expected_positions
    return d


def main():
    root=Path(tempfile.mkdtemp(prefix='keyed-kafka-',dir=OUT));print('acceptance_root',root,flush=True)
    fixture=root/'kafka-fixture';shutil.copyfile(ROOT/'target/debug/examples/kafka_fixture',fixture);fixture.chmod(0o700)
    broker=Broker(root);f=None;checks=[]
    try:
        broker.start();f=Fleet(root)
        coor,api=coordinator(f,root/'data')
        assert all(request(u+'/rpc/v32/info')['kafka_partition_cuts']==2 for u in f.urls)
        for topic in ['bounded_a','bounded_b']:
            broker.topic(topic,3);broker.produce(topic,3,1 if topic.endswith('a') else 21,6)
            broker.produce(topic,3,100,3,'abort');broker.produce(topic,3,7 if topic.endswith('a') else 27,3,'commit')
        job=api.submit(text(broker,'bounded_a','bounded_b',bounded=True))
        done=wait(lambda:api.job(job,'succeeded'),120);d=verify_job(done,broker.records)
        assert done['metrics']['input_rows']=='18' and all(s['ended'] for s in source_cuts(d))
        assert any(sum(p['next_offset'] for p in s['state']['kafka']['partitions'])>s['delivered'] for s in source_cuts(d))
        checks.append({'case':'bounded-read-committed-with-aborted-and-control-offset-gaps','job':done});f.idle();print('passed',checks[-1]['case'],flush=True)

        for topic,start in [('live_a',1),('live_b',21)]:broker.topic(topic,2);broker.produce(topic,2,start,8)
        job=api.submit(text(broker,'live_a','live_b'))
        wait(lambda:api.job(job) if int(api.job(job)['metrics']['input_rows'])==16 else None,90)
        api.snapshot(job,'savepoint');before=api.job(job)
        old=decision(before['checkpoints'][-1]['location']);old_cut=source_cuts(old)[0]['state']['kafka']['partitions'][0]['next_offset']
        broker.produce('live_a',2,300,2,'abort',0)
        def offset_only():
            api.snapshot(job,'savepoint');view=api.job(job);d=decision(view['checkpoints'][-1]['location'])
            assert view['metrics']['input_rows']=='16'
            return view if source_cuts(d)[0]['state']['kafka']['partitions'][0]['next_offset']>old_cut else None
        idle_point=wait(offset_only,90)
        api.snapshot(job,'stop');stopped=wait(lambda:api.job(job,'stopped'),90);verify_job(stopped,broker.records);f.idle()
        for topic,start in [('live_a',9),('live_b',29)]:
            broker.topic(topic,3,alter=True);broker.produce(topic,3,start,4,fixed=2);broker.produce(topic,3,start+4,1,fixed=0)
        restore=api('/jobs/restore',{'location':stopped['checkpoints'][-1]['location'],'parallelism':5},202);api.operation(restore['id']);resumed=restore['job_id']
        wait(lambda:api.job(resumed) if int(api.job(resumed)['metrics']['input_rows'])==26 else None,90)
        api.snapshot(resumed,'stop');after=wait(lambda:api.job(resumed,'stopped'),90);d=verify_job(after,broker.records)
        assert d['round']['parallelism']==5 and all(len(s['state']['kafka']['partitions'])==3 for s in source_cuts(d))
        checks.append({'case':'idle-offset-progress-stop-p3-to-p5-and-new-partition-discovery','before':stopped,'offset_only':idle_point,'after':after});f.idle();print('passed',checks[-1]['case'],flush=True)

        restore=api('/jobs/restore',{'location':after['checkpoints'][-1]['location']},202);api.operation(restore['id']);active=restore['job_id']
        for topic,start in [('live_a',14),('live_b',34)]:broker.produce(topic,3,start,2)
        wait(lambda:api.job(active) if int(api.job(active)['metrics']['input_rows'])==30 else None,90);api.snapshot(active,'savepoint')
        origin=api.job(active);url=api.url;f.signal(coor,signal.SIGKILL);coor.wait(timeout=10)
        coor,api=coordinator(f,root/'data',address=url.split('://',1)[1])
        wait(lambda:api.job(active) if api.job(active)['state']=='running' and api.job(active)['restart_count']==1 else None,90)
        victim=f.workers[3];f.signal(victim,signal.SIGKILL);victim.wait(timeout=10)
        replacement,_=f.start('worker','--rpc-address',f.urls[3].split('://',1)[1],'--slots','8','--memory-bytes','2147483648');f.workers[3]=replacement
        for topic,start in [('live_a',16),('live_b',36)]:broker.produce(topic,3,start,2,fixed=1)
        wait(lambda:api.job(active) if api.job(active)['state']=='running' and api.job(active)['restart_count']==2 and int(api.job(active)['metrics']['input_rows'])==34 else None,120)
        api.snapshot(active,'stop');recovered=wait(lambda:api.job(active,'stopped'),90);verify_job(recovered,broker.records)
        checks.append({'case':'same-job-coordinator-and-worker-recovery-with-exact-partition-positions','before':origin,'after':recovered});f.idle();print('passed',checks[-1]['case'],flush=True)

        for topic,start in [('latest_a',1),('latest_b',21)]:broker.topic(topic,2);broker.produce(topic,2,start,6)
        job=api.submit(text(broker,'latest_a','latest_b',start='latest-offset'));wait(lambda:api.job(job,'running'),90)
        api.snapshot(job,'stop');zero=wait(lambda:api.job(job,'stopped'),90);verify_job(zero,broker.records);assert zero['metrics']['input_rows']=='0';f.idle()
        for topic,start in [('latest_a',7),('latest_b',27)]:broker.produce(topic,2,start,2)
        restore=api('/jobs/restore',{'location':zero['checkpoints'][-1]['location']},202);api.operation(restore['id'])
        wait(lambda:api.job(restore['job_id']) if int(api.job(restore['job_id'])['metrics']['input_rows'])==4 else None,90)
        api.snapshot(restore['job_id'],'stop');latest=wait(lambda:api.job(restore['job_id'],'stopped'),90);verify_job(latest,broker.records)
        checks.append({'case':'latest-start-genesis-survives-stop-and-restore','before':zero,'after':latest});print('passed',checks[-1]['case'],flush=True)
        f.idle()
        for topic,start in [('partial_a',1),('partial_b',21)]:broker.topic(topic,2);broker.produce(topic,2,start,6)
        job=api.submit(text(broker,'partial_a','partial_b',bounded={'partial_a'}))
        wait(lambda:api.job(job) if int(api.job(job)['metrics']['input_rows'])==12 else None,90)
        def partial_eof():
            api.snapshot(job,'savepoint');view=api.job(job)
            return view if source_cuts(decision(view['checkpoints'][-1]['location']))[0]['ended'] else None
        wait(partial_eof,90)
        api.snapshot(job,'stop');partial=wait(lambda:api.job(job,'stopped'),90);verify_job(partial,broker.records);f.idle()
        for topic,start in [('partial_a',7),('partial_b',27)]:broker.produce(topic,2,start,4)
        restore=api('/jobs/restore',{'location':partial['checkpoints'][-1]['location'],'parallelism':5},202);api.operation(restore['id'])
        wait(lambda:api.job(restore['job_id']) if int(api.job(restore['job_id'])['metrics']['input_rows'])==16 else None,90)
        api.snapshot(restore['job_id'],'stop');partial_after=wait(lambda:api.job(restore['job_id'],'stopped'),90);d=verify_job(partial_after,broker.records)
        assert [s['ended'] for s in source_cuts(d)]==[True,False]
        assert source_cuts(d)[0]['state']==source_cuts(decision(partial['checkpoints'][-1]['location']))[0]['state']
        checks.append({'case':'partial-eof-restores-fixed-bounded-selection-with-live-peer','before':partial,'after':partial_after});print('passed',checks[-1]['case'],flush=True)
        f.idle()
        from keyed_kafka_witness import run as witness_audit
        witnesses=witness_audit(root,api,f.urls,recovered['checkpoints'][-1]['location'])
        summary={'status':'passed','root':str(root),'binary_sha256':f.digest,'producer_sha256':sha(fixture),'cases':[c['case'] for c in checks],
                 'idle':f.idle(),'same_job_recovery_delivered':True,'raw_protocol':33,'global_cut_version':2,'witness_cases':len(witnesses['cases']),'full_goal_complete':False}
        (root/'summary.json').write_text(json.dumps(summary,indent=2));print(json.dumps(summary),flush=True)
    except ObservationExpired as error:
        print('LIVE diagnostic hold; inspect same fleet/Broker; create STOP after diagnosis',root,str(error),flush=True)
        while not (root/'STOP').exists():time.sleep(1)
        raise
    finally:
        (root/'checks.json').write_text(json.dumps(checks,indent=2))
        if f:f.close()
        broker.close()

if __name__=='__main__':main()
