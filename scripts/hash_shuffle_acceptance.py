#!/usr/bin/env python3
"""Real v8 hash partition sets, bounded Worker stages, rematerialization and recovery.
Current topology is one Source and one complete-set Compute, not parallel reducers.
"""
import collections,decimal,http.server,json,os,pathlib,select,signal,subprocess,tempfile,threading,time,urllib.error,urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1];BIN=str(ROOT/'target/debug/lume');ROWS=8192
def main():
 with tempfile.TemporaryDirectory(prefix='lume-hash-shuffle-') as directory:
  root=pathlib.Path(directory);processes=[];servers=[];checks=[]
  def start(*args,worker=False):
   log=(root/f'process-{len(processes)}.log').open('w');p=subprocess.Popen([BIN,*args],cwd=ROOT,stdout=subprocess.PIPE,stderr=log,text=True);log.close();processes.append(p);assert select.select([p.stdout],[],[],20)[0],args;line=p.stdout.readline().strip();prefix='Lume Worker ' if worker else 'Lume Console ';assert line.startswith(prefix),(line,args);return p,line[len(prefix):]
  def stop(p,kill=False):
   if p.poll() is None:p.send_signal(signal.SIGKILL if kill else signal.SIGINT);p.wait(timeout=15)
  def call(url,path,body=None,status=200):
   try:
    with urllib.request.urlopen(urllib.request.Request(url+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'}),timeout=15) as r:code,v=r.status,json.load(r)
   except urllib.error.HTTPError as e:code,v=e.code,json.load(e)
   assert code==status,(path,code,v);return v
  def wait(poll,message,seconds=55):
   end=time.monotonic()+seconds
   while time.monotonic()<end:
    value=poll()
    if value:return value
    time.sleep(.02)
   raise AssertionError(message)
  class Proxy(http.server.BaseHTTPRequestHandler):
   def log_message(self,*_):pass
   def do_GET(self):self.forward()
   def do_POST(self):self.forward()
   def forward(self):
    case=self.server.case
    if case['mode']=='capability' and self.path=='/rpc/v8/info':
     raw=b'{"code":"UnsupportedFeature","message":"no v8 endpoint"}';self.send_response(404);self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw);return
    data=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None;body=json.loads(data) if data else None
    if self.path=='/rpc/v8/tasks/deploy':
     case['deployments'].append(body);stage=body['stage']['role']
     if stage=='consume' and case['armed'] and case['mode']!='final':
      case['armed']=False;case['consume']=body;case['gate'].set();case['release'].wait(25)
      if case['drop']:self.connection.close();return
    try:
     with urllib.request.urlopen(urllib.request.Request(self.server.upstream+self.path,data=data,headers={'Content-Type':'application/json'}),timeout=15) as r:code,raw=r.status,r.read()
    except urllib.error.HTTPError as e:code,raw=e.code,e.read()
    except (urllib.error.URLError,OSError) as e:code,raw=502,json.dumps({'code':'Io','message':str(e)}).encode()
    if code==200 and case['armed'] and case['mode']=='final' and self.path.endswith('/exchange'):
     receipt=json.loads(raw)
     for frame in receipt.get('receipt',receipt).get('events',[]):
      event=frame['event'];payload=event.get('payload',{})
      if event['type']=='decided' and isinstance(payload,dict) and payload.get('kind')=='final':
       case['armed']=False;case['gate'].set();case['release'].wait(25);self.connection.close();return
    try:self.send_response(code);self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw)
    except OSError:pass
  def scenario(mode):
   work=root/mode;work.mkdir();inputs=work/'input';inputs.mkdir();source=inputs/'original.json';output=work/'output';state=work/'state'
   expected=collections.Counter()
   with source.open('w') as f:
    for n in range(ROWS):
     k=None if n%17==0 else n%32;expected[None if k is None else k+1]+=1;f.write(json.dumps({'id':n,'k':k,'pad':'流🦀'*90,'amount':'0.10'},ensure_ascii=False)+'\n')
   worker,upstream=start('worker','--rpc-address','127.0.0.1:0','--slots','1','--memory-bytes','16777216',worker=True)
   case={'mode':mode,'armed':True,'drop':False,'gate':threading.Event(),'release':threading.Event(),'deployments':[]};server=http.server.ThreadingHTTPServer(('127.0.0.1',0),Proxy);server.case=case;server.upstream=upstream;servers.append(server);threading.Thread(target=server.serve_forever,daemon=True).start();origin=f'http://127.0.0.1:{server.server_address[1]}'
   def coordinator(reboot=False):return start('start','--batch-stages','--batch-partitions','3' if reboot else '4','--batch-hash-key','pad' if reboot else 'bucket','--batch-retries','99' if reboot else '2','--worker',origin,'--web-address','127.0.0.1:0','--data-dir',str(state))
   if mode=='capability':
    rejected=subprocess.run([BIN,'start','--batch-stages','--batch-partitions','4','--batch-hash-key','bucket','--worker',origin,'--web-address','127.0.0.1:0','--data-dir',str(state)],capture_output=True,text=True,timeout=20)
    assert rejected.returncode!=0 and 'v8 Worker' in rejected.stderr,rejected.stderr
    info=call(upstream,'/rpc/v1/info');assert info['admitted_tasks']==info['active_tasks']==info['reserved_bytes']==0,info
    assert not list(state.rglob('batch-graph.json'));stop(worker);checks.append({'case':mode,'state':'rejected-before-admission','old_worker_capability_contract':True});print(mode,'passed',flush=True);return
   process,url=coordinator();api=lambda path,body=None,status=200:call(url,'/api/v1'+path,body,status)
   session=api('/sql/sessions',{})['id'];sql=f"SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='4194304';SET 'lume.state.backend'='disk';SET 'lume.state.cache.bytes'='1048576';CREATE TABLE events(id BIGINT,k BIGINT,pad STRING,amount DECIMAL(18,2),bucket AS k+1) WITH ('connector'='filesystem','format'='json','path'='{inputs}');CREATE TABLE output(bucket BIGINT,n BIGINT,total DECIMAL(38,2)) WITH ('connector'='filesystem','format'='json','path'='{output}');INSERT INTO output SELECT bucket,COUNT(*),SUM(amount) FROM events GROUP BY bucket ORDER BY bucket"
   receipt=api('/sql/sessions/'+session+'/statements',{'sql':sql},202);assert not receipt.get('code'),receipt;job=receipt['job_ids'][0]
   assert case['gate'].wait(25),(mode,api('/jobs/'+job));view=api('/jobs/'+job);journal=state/'checkpoints'/job/'batch-graph.json';saved=json.loads(journal.read_text());assert saved['version']==3 and saved['hash']=={'version':1,'partitions':4,'keys':[4]},saved['hash']
   if mode!='final':
    consume=case['consume'];producer=consume['stage']['producer'];shuffle=state/'checkpoints'/job/'shuffle';manifest=shuffle/f'set-{producer}.json';sealed=json.loads(json.loads(manifest.read_text())['payload']);assert sealed['version']==2 and len(sealed['files'])==4 and sum(p['rows'] for p in sealed['files'])==ROWS
    assert sum(p['bytes'] for p in sealed['files'])>4194304,sealed['files'];assert all(v['hash']['partitions']==4 for v in case['deployments'])
    info=call(upstream,'/rpc/v1/info');assert info['active_tasks']==info['reserved_bytes']==0,info
    (inputs/'later.json').write_text('{"id":999999,"k":999999,"pad":"must not enter this batch","amount":"999.99"}\n')
    if mode in ('missing','source-missing'): (shuffle/sealed['files'][1]['file']).unlink()
    if mode=='corrupt':
     part=max(sealed['files'],key=lambda p:p['rows']);path=shuffle/part['file'];data=bytearray(path.read_bytes());data[-1]^=1;path.write_bytes(data)
    if mode=='source-missing':source.unlink()
    if mode=='coordinator':
     case['drop']=True;stop(process,True);case['release'].set();process,url=coordinator(True)
    elif mode=='cancel':
     op=api('/jobs/'+job+'/actions',{'action':'cancel'},202);case['drop']=True;case['release'].set()
    else:case['release'].set()
   else:
    stop(worker,True);worker,_=start('worker','--rpc-address',upstream.removeprefix('http://'),'--slots','1','--memory-bytes','16777216',worker=True);case['release'].set()
   def terminal():
    v=api('/jobs/'+job);return v if v['state'] in ('failed','succeeded','cancelled') else None
   result=wait(terminal,f'{mode} did not finish');wanted='cancelled' if mode=='cancel' else 'failed' if mode=='source-missing' else 'succeeded';assert result['state']==wanted,result
   physical=[json.loads(line,parse_float=decimal.Decimal) for p in output.glob('*.json') for line in p.read_text().splitlines()]
   if wanted=='succeeded':
    assert len(physical)==len(expected),(len(physical),physical)
    found={}
    for row in physical:
     bucket=None if row['bucket'] is None else int(row['bucket']);assert bucket not in found;found[bucket]=int(row['n']);assert decimal.Decimal(str(row['total']))==decimal.Decimal('0.10')*int(row['n']),row
    assert found==dict(expected),(found,expected);assert result['metrics']['input_rows']==str(ROWS),result
    assert result['hash_shuffle']['partition_count']==4 and result['hash_shuffle']['consumer_tasks']==1,result
   else:assert not physical,physical
   if mode in ('missing','corrupt'):assert len({v['base']['attempt_id'] for v in case['deployments'] if v['stage']['role']=='produce'})==2,case['deployments']
   if mode=='coordinator':
    assert len({v['base']['attempt_id'] for v in case['deployments'] if v['stage']['role']=='produce'})==1;assert result['batch_recovery']['retry_limit']==2 and result['batch_recovery']['coordinator_recoveries']==1;assert all(v['hash']=={'version':1,'partitions':4,'keys':[4]} for v in case['deployments'])
   if mode=='cancel':assert api('/operations/'+op['id'])['state']=='succeeded'
   if mode=='success':
    subprocess.run(['npm','exec','--','playwright','test','hash-shuffle.spec.ts','--output',str(work/'browser')],cwd=ROOT/'web/lume-console',env={**os.environ,'LUME_TEST_URL':url,'LUME_HASH_JOB':job},check=True,timeout=60)
   checks.append({'case':mode,'state':result['state'],'partitions':4,'compute_consumers':1,'input_rows':ROWS,'unique_output_groups':len(physical),'single_slot':True});stop(process);stop(worker);print(mode,'passed',flush=True)
  def example():
   worker,origin=start('worker','--rpc-address','127.0.0.1:0','--slots','1','--memory-bytes','16777216',worker=True)
   process,url=start('start','--batch-stages','--batch-partitions','4','--batch-hash-key','bucket','--worker',origin,'--web-address','127.0.0.1:0','--data-dir',str(root/'example-state'))
   cli=subprocess.run([BIN,'sql','--endpoint',url,'--file',str(ROOT/'examples/hash-partitions.sql')],capture_output=True,text=True,timeout=20);assert cli.returncode==0,(cli.stdout,cli.stderr)
   receipt=json.loads(cli.stdout);job=receipt['job_ids'][0]
   def ready():
    value=call(url,'/api/v1/jobs/'+job)
    if value['state']=='failed':raise AssertionError(value)
    return value if value['state']=='succeeded' else None
   result=wait(ready,'documented example did not complete');assert result['rows']==[[str(n),'1024','102.40'] for n in range(8)],result
   assert result['hash_shuffle']['partition_count']==4
   checks.append({'case':'documented-cli-example','state':'succeeded','partitions':4,'compute_consumers':1,'input_rows':8192,'unique_output_groups':8})
   stop(process);stop(worker);print('documented example passed',flush=True)
  try:
   for mode in ('success','missing','corrupt','coordinator','final','cancel','source-missing','capability'):scenario(mode)
   example()
   report={'status':'passed','scope':'versioned stable hash partition sets and complete-set single Compute consumption; actual v8 Workers, single-slot reuse, rematerialization and Coordinator/Worker SIGKILL; not parallel reducers or multi-input checkpoints','checks':checks};(ROOT/'test-results/hash-shuffle-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
  except BaseException:
   for path in list(root.glob('process-*.log'))[-8:]:
    if path.stat().st_size:print(path.name,path.read_text())
   raise
  finally:
   for p in reversed(processes):
    try:stop(p)
    except subprocess.TimeoutExpired:p.kill();p.wait(timeout=5)
   for server in servers:server.shutdown();server.server_close()
if __name__=='__main__':main()
