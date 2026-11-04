#!/usr/bin/env python3
"""Actual v9 partition workers, bounded waves, immutable reuse and final commit."""
import collections,decimal,http.server,json,os,pathlib,select,signal,subprocess,tempfile,threading,time,urllib.error,urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1];BIN=str(ROOT/'target/debug/lume');ROWS=65536

def call(url,path,body=None,status=200):
 try:
  with urllib.request.urlopen(urllib.request.Request(url+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'}),timeout=15) as r:code,value=r.status,json.load(r)
 except urllib.error.HTTPError as e:code,value=e.code,json.load(e)
 assert code==status,(path,code,value);return value

def wait(poll,message,seconds=100):
 end=time.monotonic()+seconds
 while time.monotonic()<end:
  value=poll()
  if value:return value
  time.sleep(.025)
 raise AssertionError(message)

def main(automatic=False):
 requested=4 if automatic else 2
 with tempfile.TemporaryDirectory(prefix='lume-parallel-batch-') as directory:
  root=pathlib.Path(directory);processes=[];servers=[];checks=[]
  def start(*args,worker=False):
   log=(root/f'p-{len(processes)}.log').open('w');p=subprocess.Popen([BIN,*args],cwd=ROOT,stdout=subprocess.PIPE,stderr=log,text=True);log.close();processes.append(p)
   assert select.select([p.stdout],[],[],20)[0],args;line=p.stdout.readline().strip();prefix='Lume Worker ' if worker else 'Lume Console ';assert line.startswith(prefix),(line,args);return p,line[len(prefix):]
  def stop(p,kill=False):
   if p.poll() is None:p.send_signal(signal.SIGKILL if kill else signal.SIGINT);p.wait(timeout=15)
  class Proxy(http.server.BaseHTTPRequestHandler):
   def log_message(self,*_):pass
   def do_GET(self):self.forward()
   def do_POST(self):self.forward()
   def forward(self):
    c=self.server.case;data=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None;body=json.loads(data) if data else None
    if self.path in ('/rpc/v9/info','/rpc/v10/info') and c['mode']=='capability':
     raw=b'{"code":"UnsupportedFeature","message":"v9 unavailable"}';self.send_response(404);self.end_headers();self.wfile.write(raw);return
    if self.path in ('/rpc/v8/tasks/deploy','/rpc/v9/tasks/deploy','/rpc/v10/tasks/deploy'):
     if self.path=='/rpc/v10/tasks/deploy':
      outer=body['stage'];body={**body,'stage':{'role':'produce' if outer['kind']=='produce' else 'restore_final' if outer['kind']=='restore_final' else 'consume'}}
      if outer['kind']=='compute':body['spec']=outer['spec']
      if outer['kind']=='produce':body['hash']=outer['hash']
     c['deployments'].append(body)
     spec=body.get('spec',{});stage=spec.get('stage',{});mode=c['mode']
     gated=c['armed'] and ((mode in ('coordinator','corrupt','source-missing','cancel') and stage.get('kind')=='finalize') or (mode=='worker' and stage.get('kind')=='partition' and stage['partition']==1))
     if gated:
      c['armed']=False;c['target']=self.server;c['gate'].set();c['release'].wait(45)
      if mode in ('coordinator','corrupt','source-missing','cancel'):self.connection.close();return
    try:
     with urllib.request.urlopen(urllib.request.Request(self.server.upstream+self.path,data=data,headers={'Content-Type':'application/json'}),timeout=15) as r:code,raw=r.status,r.read()
    except urllib.error.HTTPError as e:code,raw=e.code,e.read()
    except (urllib.error.URLError,OSError) as e:code,raw=502,json.dumps({'code':'Io','message':str(e)}).encode()
    if code==200 and c['armed'] and c['mode']=='lost-report' and self.path in ('/rpc/v9/tasks/deploy','/rpc/v10/tasks/deploy') and body.get('spec') and body['spec']['stage'].get('partition')==0:
     c['armed']=False;c['lost_attempt']=body['base']['attempt_id'];c['target']=self.server;c['gate'].set();c['release'].wait(45);self.connection.close();return
    if code==200 and c['armed'] and c['mode']=='final' and self.path.endswith('/exchange'):
     receipt=json.loads(raw)
     if any(f['event']['type']=='decided' and f['event'].get('payload',{}).get('kind')=='final' for f in receipt.get('receipt',receipt).get('events',[])):
      c['armed']=False;c['target']=self.server;c['gate'].set();c['release'].wait(45);self.connection.close();return
    try:self.send_response(code);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw)
    except OSError:pass
  def scenario(mode):
   work=root/mode;work.mkdir();source=work/'input.json';output=work/'output';state=work/'state'
   with source.open('w') as f:
    for n in range(ROWS):f.write(json.dumps({'id':n,'bucket':n%32,'amount':'0.10','pad':'🦀'*24},ensure_ascii=False)+'\n')
   c={'mode':mode,'armed':True,'deployments':[],'gate':threading.Event(),'release':threading.Event(),'max_active':0,'monitor_done':threading.Event()};workers=[];origins=[]
   for _ in range(1 if mode=='single-slot' else 2):
    worker,upstream=start('worker','--rpc-address','127.0.0.1:0','--slots','1','--memory-bytes','33554432',worker=True);workers.append(worker)
    server=http.server.ThreadingHTTPServer(('127.0.0.1',0),Proxy);server.daemon_threads=True;server.case=c;server.upstream=upstream;server.worker=worker;servers.append(server);threading.Thread(target=server.serve_forever,daemon=True).start();origins.append(f'http://127.0.0.1:{server.server_address[1]}')
   def coordinator(reboot=False):
    args=['start','--batch-stages','--batch-partitions','3' if reboot else '4','--batch-hash-key','pad' if reboot else 'bucket','--batch-parallelism','1' if reboot else '2','--batch-retries','99' if reboot else '2','--web-address','127.0.0.1:0','--data-dir',str(state)]
    if automatic and not reboot:args=['start','--batch-stages','--batch-retries','2','--web-address','127.0.0.1:0','--data-dir',str(state)]
    for url in origins:args+=['--worker',url]
    return start(*args)
   if mode=='capability':
    if automatic:
     process,url=coordinator();session=call(url,'/api/v1/sql/sessions',{})['id'];receipt=call(url,'/api/v1/sql/sessions/'+session+'/statements',{'sql':"SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';SET 'lume.memory.limit'='4194304';SELECT k FROM (VALUES (1),(2)) AS t(k)"},422)
     assert receipt['code']=='UnsupportedFeature',receipt;assert call(url,'/api/v1/jobs')['items']==[];assert not list(state.rglob('batch-graph.json'));stop(process)
     for worker in workers:stop(worker)
     checks.append({'case':mode,'state':'rejected-before-admission','sql_parallelism':4});print(mode,'passed',flush=True);return
    args=['start','--batch-stages','--batch-partitions','4','--batch-hash-key','bucket','--batch-parallelism','2','--web-address','127.0.0.1:0','--data-dir',str(state)]
    for origin in origins:args+=['--worker',origin]
    rejected=subprocess.run([BIN,*args],cwd=ROOT,capture_output=True,text=True,timeout=20);assert rejected.returncode!=0 and 'v9' in rejected.stderr,rejected.stderr
    assert not list(state.rglob('batch-graph.json'));checks.append({'case':mode,'state':'rejected-before-admission'});
    for worker in workers:stop(worker)
    print(mode,'passed',flush=True);return
   process,url=coordinator();api=lambda path,body=None,status=200:call(url,'/api/v1'+path,body,status)
   def monitor():
    while not c['monitor_done'].is_set():
     total=0
     for server in servers:
      if server.case is c and server.worker.poll() is None:
       try:total+=call(server.upstream,'/rpc/v1/info')['active_tasks']
       except (OSError,AssertionError):pass
     c['max_active']=max(c['max_active'],total);time.sleep(.005)
   sampler=threading.Thread(target=monitor,daemon=True);sampler.start()
   session=api('/sql/sessions',{})['id'];sql=f"SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='4194304';SET 'lume.state.backend'='disk';SET 'lume.state.cache.bytes'='1048576';CREATE TABLE events(id BIGINT,bucket BIGINT,amount DECIMAL(18,2),pad STRING) WITH ('connector'='filesystem','format'='json','path'='{source}');CREATE TABLE output(id BIGINT,bucket BIGINT,total DECIMAL(38,2)) WITH ('connector'='filesystem','format'='json','path'='{output}');INSERT INTO output SELECT id,bucket,SUM(amount) FROM events GROUP BY id,bucket ORDER BY id LIMIT 99"
   if automatic:sql=sql.replace("SET 'execution.runtime-mode'='batch';","SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';")
   receipt=api('/sql/sessions/'+session+'/statements',{'sql':sql},202);assert not receipt.get('code'),receipt;job=receipt['job_ids'][0];journal=state/'checkpoints'/job/'batch-graph.json'
   def registry():return json.loads(journal.read_text())
   if mode in ('coordinator','corrupt','source-missing','cancel','worker','final','lost-report'):
    assert c['gate'].wait(80),(mode,api('/jobs/'+job))
    saved=registry();assert saved['version']==(4 if automatic else 3) and saved['fanout']['parallelism']==requested,saved
    if mode in ('coordinator','corrupt','source-missing','cancel'):
     assert len(saved['fanout']['accepted'])==4;saved_attempts=dict(saved['fanout']['accepted'])
     if mode=='corrupt':
      attempt=saved_attempts['1'];file=state/'checkpoints'/job/'shuffle/shards'/attempt/'data-result.lshuf';raw=bytearray(file.read_bytes());raw[-1]^=1;file.write_bytes(raw)
     if mode=='source-missing':
      producer=saved['graph']['producer'];(state/'checkpoints'/job/'shuffle'/f'data-{producer}-p1.lshuf').unlink()
     if mode=='cancel':op=api('/jobs/'+job+'/actions',{'action':'cancel'},202);c['release'].set()
     else:stop(process,True);c['release'].set();process,url=coordinator(True)
    elif mode=='lost-report':
     manifest=state/'checkpoints'/job/'shuffle/shards'/c['lost_attempt']/'result.json'
     wait(lambda:manifest.exists(),'unreported shard did not seal')
     assert not any(r['attempt']==c['lost_attempt'] and r['phase']=='completed' for r in registry()['fanout']['runs'])
     stop(process,True);c['release'].set();process,url=coordinator(True)
    elif mode=='worker':
     wait(lambda:registry()['fanout']['accepted'].get('0'),'healthy partition did not complete');stop(c['target'].worker,True);c['release'].set()
    elif mode=='final':
     source.unlink();stop(c['target'].worker,True);c['release'].set()
   result=wait(lambda:(lambda v:v if v['state'] in ('failed','cancelled','succeeded') else None)(api('/jobs/'+job)),f'{mode}: no terminal state',150)
   c['monitor_done'].set();sampler.join(timeout=5)
   assert result['state']==('cancelled' if mode=='cancel' else 'succeeded'),result
   physical=[json.loads(line,parse_float=decimal.Decimal) for file in output.glob('*.json') for line in file.read_text().splitlines()]
   saved=registry();
   if automatic:assert saved['hash']['keys']==[0,1] and saved['graph']['config']['parallelism']==4,saved
   fanout=saved['fanout'];runs=fanout['runs'];counts=collections.Counter(r['partition'] for r in runs);sources={v['base']['attempt_id'] for v in c['deployments'] if v.get('stage',{}).get('role')=='produce'}
   if mode!='cancel':
    assert [int(r['id']) for r in physical]==list(range(99)),physical[:5]
    assert all(int(r['bucket'])==int(r['id'])%32 and decimal.Decimal(r['total'])==decimal.Decimal('0.10') for r in physical)
    assert result['metrics']['input_rows']==str(ROWS),result['metrics'];assert result['batch_fanout']['partitions']==4 and result['batch_fanout']['parallelism']==requested
    dag=result['batch_dag'];assert dag['version']==1 and len(dag['stages'])==6 and len(dag['edges'])==8,dag
    stages={s['id']:s for s in dag['stages']};assert stages[0]['kind']=='source' and stages[5]['kind']=='finalize'
    for edge in dag['edges']:assert stages[edge['producer']]['output_schema']==stages[edge['consumer']]['input_schemas'][edge['input_port']],edge
    assert len(fanout['accepted'])==4 and all(t['phase']=='completed' for t in result['batch_fanout']['tasks'])
    assert not list((state/'checkpoints'/job/'shuffle').rglob('data-*.lshuf')),'retired data not cleaned'
   else:assert not physical
   if mode=='success':assert c['max_active']>=2,c['max_active'];assert len({r['pid'] for r in runs})>=2
   if mode=='single-slot':assert c['max_active']==1 and set(counts.values())=={1}
   if mode in ('coordinator','corrupt'):
    assert len(sources)==1 and result['batch_recovery']['retry_limit']==2 and result['batch_recovery']['coordinator_recoveries']==1
    for index,attempt in saved_attempts.items():
     if mode=='corrupt' and index=='1':assert fanout['accepted'][index]!=attempt
     else:assert fanout['accepted'][index]==attempt,(mode,index)
   if mode=='lost-report':assert fanout['accepted']['0']==c['lost_attempt'] and set(counts.values())=={1},counts
   if mode=='corrupt':assert counts=={0:1,1:2,2:1,3:1},counts
   if mode=='source-missing':assert len(sources)==2 and set(counts.values())=={2},(len(sources),counts)
   if mode=='worker':assert counts[0]==1 and counts[1]>=2,counts
   if mode=='cancel':assert api('/operations/'+op['id'])['state']=='succeeded'
   if mode=='success':
    subprocess.run(['npm','exec','--','playwright','test','parallel-batch.spec.ts','--output',str(work/'browser')],cwd=ROOT/'web/lume-console',env={**os.environ,'LUME_TEST_URL':url,'LUME_PARALLEL_JOB':job,'LUME_TEST_PARALLELISM':str(requested),'LUME_TEST_SCREENSHOT':'console-automatic-batch.png' if automatic else 'console-parallel-batch.png'},check=True,timeout=60)
   checks.append({'case':mode,'state':result['state'],'partitions':4,'parallelism':requested,'max_active_tasks':c['max_active'],'partition_attempts':dict(counts),'source_attempts':len(sources),'single_external_output':len(physical)==99 if mode!='cancel' else not physical})
   stop(process)
   for server in servers:
    if server.case is c and server.worker.poll() is None:
     info=call(server.upstream,'/rpc/v1/info');assert info['active_tasks']==info['reserved_bytes']==0,info;stop(server.worker)
   print(mode,'passed',flush=True)
  def example():
   worker,origin=start('worker','--rpc-address','127.0.0.1:0','--slots','1','--memory-bytes','16777216',worker=True)
   process,url=start('start','--batch-stages','--batch-partitions','4','--batch-hash-key','bucket','--batch-parallelism','2','--worker',origin,'--web-address','127.0.0.1:0','--data-dir',str(root/'example-state'))
   if automatic:
    stop(process);process,url=start('start','--batch-stages','--worker',origin,'--web-address','127.0.0.1:0','--data-dir',str(root/'auto-example-state'))
   cli=subprocess.run([BIN,'sql','--endpoint',url,'--file',str(ROOT/('examples/parallel-sql.sql' if automatic else 'examples/hash-partitions.sql'))],cwd=ROOT,capture_output=True,text=True,timeout=20);assert cli.returncode==0,(cli.stdout,cli.stderr)
   job=json.loads(cli.stdout)['job_ids'][0]
   result=wait(lambda:(lambda v:v if v['state'] in ('failed','succeeded') else None)(call(url,'/api/v1/jobs/'+job)),'documented parallel CLI example did not finish')
   assert result['state']=='succeeded',result
   assert len(result['rows'])==8 and sum(int(r[1]) for r in result['rows'])==8192
   for index,row in enumerate(result['rows']):assert int(row[0])==index and int(row[1])==1024 and decimal.Decimal(row[2])==decimal.Decimal('102.40'),row
   assert result['batch_fanout']['parallelism']==requested and len(result['batch_fanout']['tasks'])==4
   checks.append({'case':'documented-cli-example','state':'succeeded','partitions':4,'parallelism':requested,'single_slot':True,'input_rows':8192,'unique_groups':8});stop(process);stop(worker);print('documented-cli-example passed',flush=True)
  def sql_cases():
   worker,origin=start('worker','--rpc-address','127.0.0.1:0','--slots','1','--memory-bytes','16777216',worker=True)
   state=root/'sql-state';process,url=start('start','--batch-stages','--worker',origin,'--web-address','127.0.0.1:0','--data-dir',str(state))
   api=lambda path,body=None,status=200:call(url,'/api/v1'+path,body,status)
   prefix="SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';SET 'lume.memory.limit'='4194304';CREATE TABLE t(id BIGINT,k BIGINT,amount DECIMAL(18,2),b AS k%3) WITH ('connector'='datagen','number-of-rows'='20','rows-per-second'='100000','fields.k.start'='1','fields.k.end'='20');"
   def submit(sql,status=202):
    session=api('/sql/sessions',{})['id'];return api('/sql/sessions/'+session+'/statements',{'sql':sql},status)
   def finished(job):return wait(lambda:(lambda v:v if v['state'] in ('failed','succeeded') else None)(api('/jobs/'+job)),'SQL case did not finish')
   for label,query,expected_keys,mode in [('global','SELECT COUNT(*),SUM(id),AVG(id),COUNT(DISTINCT b) FROM t',[0],'filtered_input'),('computed-group','SELECT b,COUNT(*) AS n FROM t GROUP BY b ORDER BY b',[3],'complete_rows'),('expression-group','SELECT k%3 AS b,COUNT(*) AS n FROM t GROUP BY k%3 ORDER BY b',[0],'filtered_input'),('distinct-limit','SELECT DISTINCT b FROM t ORDER BY b LIMIT 2',[0],'complete_rows')]:
    result=finished(submit(prefix+query)['job_ids'][0]);assert result['state']=='succeeded',result;assert result['metrics']['input_rows']=='20'
    saved=json.loads((state/'checkpoints'/result['id']/'batch-graph.json').read_text())
    if label=='distinct-limit':
     assert result['batch_fanout'] is None and result['batch_dag'] is None,result
     reducers=[s for s in result['relational_stages'] if s['label']=='Partition Distinct'];assert len(reducers)==4 and all(s['phase']=='completed' for s in reducers),result
     assert saved['version']==10;saved=json.loads(saved['payload']);assert saved['parallel_distinct'] is True and saved['config']['parallelism']==4,saved
     expected_keys='all_projected_columns';mode='whole_row_distinct'
    else:
     assert result['batch_fanout']['parallelism']==4 and result['batch_fanout']['mode']==mode
     assert saved['hash']['keys']==expected_keys,saved['hash']
    if label=='global':
     assert result['schema'][2]['type']=='BIGINT',result['schema']
     assert result['rows']==[['20','210','10','3']],result['rows']
    elif label in ('computed-group','expression-group'):assert result['rows']==[['0','6'],['1','7'],['2','7']],result['rows']
    else:assert result['rows']==[['0'],['1']],result['rows']
    final=result['checkpoints'][-1]['location'];replayed=finished(api('/jobs/restore',{'location':final},202)['job_ids'][0]);assert replayed['state']=='succeeded' and replayed['rows']==result['rows'];assert replayed['batch_fanout'] is None and replayed['batch_dag'] is None,replayed
    cli=subprocess.run([BIN,'job','restore','--from',final],cwd=ROOT,capture_output=True,text=True,timeout=20);assert cli.returncode==0,(cli.stdout,cli.stderr)
    checks.append({'case':'sql-'+label,'keys':expected_keys,'mode':mode,'final_restore_has_no_fictitious_partition_tasks':True})
   before=len(api('/jobs')['items'])
   for label,sql in [('scalar',"SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';SELECT 1"),('streaming',prefix.replace("'batch'","'streaming'")+"SELECT id FROM t"),('too-many',prefix.replace("'4'","'33'")+"SELECT id FROM t"),('unbounded',prefix.replace(",'number-of-rows'='20'",'')+"SELECT id FROM t")]:
    receipt=submit(sql,400 if label=='unbounded' else 422);assert receipt['code'] in ('UnsupportedFeature','Validation'),receipt;assert len(api('/jobs')['items'])==before;checks.append({'case':'reject-'+label,'state':'rejected-before-admission'})
   stop(process)
   for layout,flags in [('local',['--local']),('whole',['--worker',origin]),('pipeline',['--pipeline','--worker',origin])]:
    if layout=='pipeline':
     other,second=start('worker','--rpc-address','127.0.0.1:0',worker=True);flags+=['--worker',second]
    process,url=start('start',*flags,'--web-address','127.0.0.1:0','--data-dir',str(root/('reject-'+layout)))
    receipt=submit(prefix+'SELECT id FROM t',422);assert receipt['code']=='UnsupportedFeature',receipt;assert api('/jobs')['items']==[];stop(process)
    if layout=='pipeline':stop(other)
    checks.append({'case':'reject-layout-'+layout,'state':'rejected-before-admission'})
   stop(worker)
  try:
   selected=os.environ.get('LUME_PARALLEL_CASES')
   for mode in selected.split(',') if selected else ('success','single-slot','coordinator','lost-report','corrupt','source-missing','worker','final','cancel','capability','documented-cli-example'):
    if mode=='sql-cases':sql_cases()
    elif mode=='documented-cli-example':example()
    else:scenario(mode)
   if automatic and not selected:sql_cases()
   report={'status':'passed','scope':'v9 partition computation and global finalization, actual active Worker overlap, one-slot waves, durable accepted-result reuse, per-partition corruption, fixed-source rematerialization, Worker/Coordinator SIGKILL, Final replay without Source, cancellation and capability fencing','checks':checks};report['scope']=('SQL-driven bounded batch DAG, Worker v10/graph4/CPF5 for legacy fanout and v17/graph10/CPF6 for root DISTINCT; automatic keys, actual Worker overlap, one-slot waves, immutable result reuse, Coordinator/Worker faults, Final replay and admission rejection' if automatic else report['scope']);(ROOT/(('test-results/automatic-batch-focused.json' if selected else 'test-results/automatic-batch-acceptance.json') if automatic else ('test-results/parallel-batch-focused.json' if selected else 'test-results/parallel-batch-acceptance.json'))).write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
  finally:
   for server in servers:server.case['release'].set();server.shutdown();server.server_close()
   for p in reversed(processes):stop(p)
if __name__=='__main__':main()
