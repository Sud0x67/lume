#!/usr/bin/env python3
"""Actual CUMULATE runtime, durable recovery and version/legacy boundaries."""
import collections,contextlib,datetime,hashlib,json,pathlib,signal,subprocess,tempfile,threading,urllib.parse
from concurrent_relational_acceptance import ROOT,fixture,wait
from explain_acceptance import start,call
from disposal_acceptance import saved,rpc
BIN=ROOT/'target/debug/lume';OLD=ROOT/'test-results/lume-pre-cumulate'
def sha(p):return hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest()
def hashes(out):return {p.name:sha(p) for p in out.glob('part-*.json')}
def sql(out,batch=False,parallel=1,shared=False):
 prefix=f"SET 'execution.runtime-mode'='{'batch' if batch else 'streaming'}';SET 'parallelism.default'='{parallel}';SET 'lume.state.backend'='disk';SET 'lume.memory.limit'='4194304';CREATE TABLE s(id BIGINT,ts TIMESTAMP(3),WATERMARK FOR ts AS ts-INTERVAL '0' SECOND) WITH ('connector'='datagen','number-of-rows'='120','rows-per-second'='40');CREATE TABLE o(id BIGINT,ws TIMESTAMP(3),we TIMESTAMP(3),n BIGINT,mean BIGINT) WITH ('connector'='filesystem','path'='{out}','format'='json');"
 query="SELECT id,window_start AS ws,window_end AS we,COUNT(*) AS n,AVG(id) AS mean FROM TABLE(CUMULATE(TABLE s,DESCRIPTOR(ts),INTERVAL '2' SECOND,INTERVAL '10' SECOND)) GROUP BY id,window_start,window_end"
 return prefix+('INSERT INTO o WITH c AS ('+query+') SELECT * FROM c UNION ALL SELECT * FROM c' if shared else 'INSERT INTO o '+query)
def inputs(f,job,n):return wait(lambda:(lambda j:j if int(j['metrics']['input_rows'])>=n else None)(f.api('/jobs/'+job)))
def millis(s):return int(datetime.datetime.fromisoformat(s).replace(tzinfo=datetime.timezone.utc).timestamp()*1000)
def physical(out,multiplier=1):
 actual=collections.Counter((int(r['id']),millis(r['ws']),millis(r['we']),int(r['n']),int(r['mean'])) for p in out.glob('part-*.json') for line in p.read_text().splitlines() if (r:=json.loads(line)))
 expected=collections.Counter()
 for n in range(1,121):
  t=1735689600000+(n-1)*1000;start=t//10000*10000
  for end in range((t//2000+1)*2000,start+10001,2000):expected[(n,start,end,1,n)]+=multiplier
 assert actual==expected,(len(actual),sum(actual.values()),len(expected),sum(expected.values()),actual-expected,expected-actual)
 return {'unique_windows':len(actual),'physical_rows':sum(actual.values()),'sha256':hashes(out)}
def legacy_rejection(point,out):
 before=hashes(out);result=subprocess.run([str(OLD),'job','restore','--from',point],cwd=ROOT,capture_output=True,text=True,timeout=15)
 assert result.returncode!=0 and ('unknown plan wire version' in result.stderr or 'unknown field' in result.stderr),(result.stdout,result.stderr)
 assert hashes(out)==before
 return {'sha256':sha(OLD),'stderr':result.stderr}
def stop_coordinator(f,kill=False):
 assert f.coordinator.poll() is None;f.coordinator.send_signal(signal.SIGKILL if kill else signal.SIGINT);f.coordinator.wait(timeout=15)
def basic(root):
 checks=[]
 for mode in ['local','whole','pipeline','durable','durable-pipeline']:
  with fixture(root,mode,rpc_version=19) as f:
   args=start(f,mode);out=f.root/'out';job=f.submit(sql(out));inputs(f,job,12);point=saved(f,job,'stop');wait(lambda:f.job(job,'stopped'));before=hashes(out)
   payload=json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload']);assert payload['plan']['wire_version']==5 and payload['version']==4
   old=legacy_rejection(point['location'],out)
   old_journal=None
   if 'durable' in mode:
    stop_coordinator(f)
    attempt=subprocess.run([str(OLD),*args],cwd=ROOT,capture_output=True,text=True,timeout=15)
    assert attempt.returncode!=0 and ('unknown field' in attempt.stderr or 'unknown plan wire version' in attempt.stderr),(attempt.stdout,attempt.stderr)
    old_journal=attempt.stderr;f.coordinator,f.endpoint=f.start(*args);assert f.api('/jobs/'+job)['state']=='stopped'
   restored=f.api('/jobs/restore',{'location':point['location']},202)['job_ids'][0];done=wait(lambda:f.job(restored),35)
   assert all(sha(out/n)==h for n,h in before.items());evidence=physical(out);assert done['metrics']['input_rows']=='120'
   if mode=='whole':
    req=f.requests[0]['deployment'];base=f.servers[0].upstream
    # Match the owner selected by the actual deployment instance.
    server=next(s for s,info in zip(f.servers,f.workers()) if info['instance_id']==req['base']['worker_instance'])
    bad=json.loads(json.dumps(req));bad['version']=18;assert rpc(server.upstream,'/rpc/v19/tasks/deploy',bad,400)['code']=='Validation'
    bad=json.loads(json.dumps(req));bad['base']['worker_instance']='not-owner';assert rpc(server.upstream,'/rpc/v19/tasks/deploy',bad,409)['code']=='Conflict'
    bad=json.loads(json.dumps(req));bad['base']['plan']['window']['step_ms']=0;assert rpc(server.upstream,'/rpc/v19/tasks/deploy',bad,400)['code']=='Validation'
   checks.append({'case':'stop-restore-'+mode,'point':point,'job':done,'physical':evidence,'old_reader':old,'old_journal_rejected':old_journal,**f.record()})
   print(mode+' CUMULATE Stop/restore 360 exact physical windows passed',flush=True)
 return checks

def worker_failures(root):
 checks=[]
 for mode in ['whole','pipeline']:
  with fixture(root,'worker-'+mode,rpc_version=19) as f:
   start(f,mode);out=f.root/'out';job=f.submit(sql(out));inputs(f,job,12);point=saved(f,job);view=f.api('/jobs/'+job)
   role='whole' if mode=='whole' else 'compute';pid=next(p['process_id'] for p in view['placements'] if p['role']==role);server=next(s for s in f.servers if s.worker.pid==pid);assert server.worker.poll() is None;server.worker.kill();server.worker.wait(timeout=10);wait(lambda:f.job(job,'failed'),20)
   old_instance=next(r['deployment']['base']['worker_instance'] for r in f.requests if r['deployment']['base']['attempt_id']==next(p['attempt_id'] for p in view['placements'] if p['role']==role))
   worker,address=f.start('worker','--rpc-address',urllib.parse.urlparse(server.upstream).netloc,worker=True);server.worker=worker;new_instance=f.workers()[f.servers.index(server)]['instance_id'];assert new_instance!=old_instance
   stop_coordinator(f);start(f,mode)
   restored=f.api('/jobs/restore',{'location':point['location']},202)['job_ids'][0];done=wait(lambda:f.job(restored),35);assert next(p['process_id'] for p in done['placements'] if p['role']==role)==worker.pid
   checks.append({'case':'worker-sigkill-'+mode,'killed_pid':pid,'old_instance':old_instance,'new_instance':new_instance,'replacement_pid':worker.pid,'restored':done,'physical':physical(out),**f.record()});print(mode+' actual Worker SIGKILL and graph restoration passed',flush=True)
 return checks

def coordinator_failures(root):
 checks=[]
 for mode in ['durable','durable-pipeline']:
  state={'armed':False};gate=threading.Event();release=threading.Event();lock=threading.Lock()
  def hook(deployment,reply,f,server):
   for frame in reply.get('receipt',reply).get('events',[]):
    event=frame['event'];p=event.get('payload',{})
    with lock:
     hit=state['armed'] and event['type']=='decided' and p.get('kind')=='savepoint' and int(p.get('source_offset',0))>0
     if hit:state['armed']=False;state['point']=p
    if hit:gate.set();release.wait(20);return False
   return True
  with fixture(root,'coordinator-'+mode,rpc_version=19,on_exchange=hook) as f, contextlib.ExitStack() as releases:
   releases.callback(release.set);args=start(f,mode);stop_coordinator(f);args+=['--restart-attempts','3','--restart-delay-ms','10'];f.coordinator,f.endpoint=f.start(*args)
   out=f.root/'out';job=f.submit(sql(out));inputs(f,job,12);created=f.api('/jobs/'+job)['created_at'];state['armed']=True;op=f.api('/jobs/'+job+'/actions',{'action':'savepoint'},202);assert gate.wait(20)
   point=state['point'];payload=json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload']);prepared=payload['prepared_sink']['handle'];assert pathlib.Path(prepared['pending']).exists() and not pathlib.Path(prepared['published']).exists()
   stop_coordinator(f,True);release.set();f.coordinator,f.endpoint=f.start(*args)
   done=wait(lambda:f.job(job),40);assert done['created_at']==created and done['metrics']['input_rows']=='120' and done['restart_count']==1
   original=f.api('/operations/'+op['id']);assert original['state'] in ['succeeded','recovery_required'],original
   checks.append({'case':'coordinator-unreported-decision-'+mode,'cut':point,'original_operation':original,'same_job':done,'physical':physical(out),**f.record()});print(mode+' actual Coordinator SIGKILL before decided reply and same-Job recovery passed',flush=True)
 return checks

def batch_recovery(root):
 checks=[]
 for layout,parallel,shared in [('blocking',1,False),('fanout',4,False),('shared',4,True)]:
  gate=threading.Event();release=threading.Event();state={'armed':True};lock=threading.Lock()
  def hook(body,f,server):
   if body.get('batch'):
    batch=body['batch'];compute=('legacy' in batch and isinstance(batch['legacy']['stage'],dict) and batch['legacy']['stage'].get('role')=='consume') or 'partitioned' in batch
   else:compute=isinstance(body.get('action'),dict) and 'execute' in body['action']
   with lock:
    hit=state['armed'] and compute
    if hit:state['armed']=False
   if hit:gate.set();release.wait(20)
  with fixture(root,'batch-'+layout,rpc_version=16 if shared else 19,on_deploy=hook) as f,contextlib.ExitStack() as releases:
   releases.callback(release.set);args=start(f,layout);out=f.root/'out';job=f.submit(sql(out,batch=True,parallel=parallel,shared=shared));assert gate.wait(20),layout
   created=f.api('/jobs/'+job)['created_at'];stop_coordinator(f,True);release.set();f.coordinator,f.endpoint=f.start(*args);done=wait(lambda:f.job(job),45)
   assert done['created_at']==created and done['state']=='succeeded';evidence=physical(out,2 if shared else 1);before=hashes(out);point=max((f.root/'state/checkpoints'/job).glob('checkpoint-*.json'))
   replay=f.api('/jobs/restore',{'location':str(point)},202)['job_ids'][0];wait(lambda:f.job(replay));assert hashes(out)==before
   checks.append({'case':'batch-coordinator-'+layout,'same_job':done,'physical':evidence,'terminal_replay_unchanged':True,**f.record()});print(layout+' actual batch Coordinator SIGKILL and terminal replay passed',flush=True)
 return checks

def legacy(root):
 checks=[]
 with fixture(root,'old-worker',rpc_version=19,workers=1,worker_binary=OLD) as f:
  start(f,'whole');receipt=call(f.endpoint,'/sql/explain',{'sql':"CREATE TABLE s(ts TIMESTAMP(3),WATERMARK FOR ts AS ts) WITH ('connector'='filesystem','path'='/not/opened/cumulative.json','format'='json');SELECT * FROM TABLE(CUMULATE(TABLE s,DESCRIPTOR(ts),INTERVAL '2' SECOND,INTERVAL '10' SECOND))"},422);assert receipt['code']=='UnsupportedFeature' and f.api('/jobs')['items']==[]
  job=f.submit("SET 'execution.runtime-mode'='batch';SELECT AVG(n) AS avg_n FROM (VALUES(CAST('9223372036854775807' AS BIGINT)),(CAST('9223372036854775805' AS BIGINT))) t(n)");done=wait(lambda:f.job(job));assert done['rows']==[['-2']] and done['schema'][0]['type']=='BIGINT'
  checks.append({'case':'actual-old-worker-rejects-cumulate-but-executes-new-exact-average','old_sha256':sha(OLD),'capability_rejection':receipt,'new_avg':done,**f.record()})
 with fixture(root,'historical-average',rpc_version=19) as f:
  stop_coordinator(f);f.coordinator,f.endpoint=f.start('start','--local','--data-dir',str(f.root/'state'),'--web-address','127.0.0.1:0',binary=OLD)
  job=f.submit("CREATE TABLE s(n BIGINT) WITH ('connector'='datagen','number-of-rows'='120','rows-per-second'='40');SELECT AVG(n) AS avg_n FROM s");inputs(f,job,12);point=saved(f,job,'stop');old=f.api('/jobs/'+job);assert old['schema'][0]['type']=='DOUBLE';stop_coordinator(f)
  f.coordinator,f.endpoint=f.start('start','--local','--data-dir',str(f.root/'state'),'--web-address','127.0.0.1:0');restored=f.api('/jobs/restore',{'location':point['location']},202)['job_ids'][0];done=wait(lambda:f.job(restored));assert done['schema'][0]['type']=='DOUBLE' and done['rows']==[[60.5]]
  checks.append({'case':'actual-old-average-checkpoint-retains-double-after-upgrade','old_job':old,'restored':done,**f.record()})
 return checks

def main():
 binary=sha(BIN)
 with tempfile.TemporaryDirectory(prefix='lume-cumulate-') as temp:
  root=pathlib.Path(temp);checks=basic(root)+worker_failures(root)+coordinator_failures(root)+batch_recovery(root)+legacy(root)
 assert sha(BIN)==binary
 (ROOT/'test-results/cumulate-acceptance.json').write_text(json.dumps({'status':'passed','scope':'CUMULATE runtime, whole/v3 durable recovery, blocking/parallel/shared batch restart, explicit plan version and historical AVG contracts; not full Flink SQL','binary_sha256':binary,'checks':checks},indent=2)+'\n');print(len(checks),'native CUMULATE scenarios passed',flush=True)
if __name__=='__main__':main()
