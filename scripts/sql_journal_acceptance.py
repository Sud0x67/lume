#!/usr/bin/env python3
"""Persistent SQL sessions, script receipts and exact-key replay under SIGKILL.
The syscall interposer stops the real Coordinator after sync; it never edits a
journal or fabricates progress. All Workers and API requests are real.
"""
import concurrent.futures,http.server,json,os,pathlib,select,signal,subprocess,tempfile,threading,time,urllib.error,urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1];BIN=str(ROOT/'target/debug/lume')
HOOK=r'''
#define _GNU_SOURCE
#include <dlfcn.h>
#include <unistd.h>
#include <fcntl.h>
#include <signal.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
static int armed=0;
int rename(const char *from,const char *to){
 int (*real)(const char*,const char*)=dlsym(RTLD_NEXT,"rename");int result=real(from,to);
 if(result==0 && getenv("LUME_SQL_CUT")){
  if(strstr(to,"sql-registry.json") && strcmp(getenv("LUME_SQL_CUT"),"transaction-cut")==0){
   char data[1048576];int fd=open(to,O_RDONLY);ssize_t size=fd<0?-1:read(fd,data,sizeof(data)-1);if(fd>=0)close(fd);
   if(size>0){data[size]=0;if(strstr(data,"\"published\":false")&&strstr(data,"\"executions\":[{"))armed=1;}
  }
  if(strstr(to,"durable-job.json") && strcmp(getenv("LUME_SQL_CUT"),"first-job-cut")==0)armed=1;
 }
 return result;
}
int fsync(int fd){
 int (*real)(int)=dlsym(RTLD_NEXT,"fsync");int result=real(fd);
 if(result==0 && armed){
  char descriptor[80],path[4096];snprintf(descriptor,sizeof(descriptor),"/proc/self/fd/%d",fd);ssize_t size=readlink(descriptor,path,sizeof(path)-1);
  if(size>0){path[size]=0;if(strcmp(path,getenv("LUME_SQL_SYNC_DIRECTORY"))==0){
   armed=0;int marker=open(getenv("LUME_SQL_MARKER"),O_WRONLY|O_CREAT|O_TRUNC,0600);if(marker>=0){write(marker,"synced",6);close(marker);}raise(SIGSTOP);
  }}
 }
 return result;
}
'''
def main():
 with tempfile.TemporaryDirectory(prefix='lume-sql-journal-') as directory:
  root=pathlib.Path(directory);processes=[];servers=[];checks=[]
  hook=root/'cut.c';hook.write_text(HOOK);library=root/'cut.so';subprocess.run(['cc','-shared','-fPIC','-o',str(library),str(hook),'-ldl'],check=True,capture_output=True)
  def start(*args,worker=False,cwd=ROOT,environment=None):
   log=(root/f'process-{len(processes)}.log').open('w');p=subprocess.Popen([BIN,*args],cwd=cwd,env={**os.environ,**(environment or {})},stdout=subprocess.PIPE,stderr=log,text=True);log.close();processes.append(p)
   assert select.select([p.stdout],[],[],20)[0],('startup timeout',args);line=p.stdout.readline().strip();prefix='Lume Worker ' if worker else 'Lume Console ';assert line.startswith(prefix),(line,args);return p,line[len(prefix):]
  def stop(p,kill=False):
   if p.poll() is None:p.send_signal(signal.SIGKILL if kill else signal.SIGINT);p.wait(timeout=15)
  def call(url,path,body=None,key=None,instance=None,status=200):
   headers={'Content-Type':'application/json'}
   if key:headers['Idempotency-Key']=key
   if instance:headers['Lume-Instance-Id']=instance
   try:
    with urllib.request.urlopen(urllib.request.Request(url+path,data=None if body is None else json.dumps(body).encode(),headers=headers),timeout=30) as r:code,value=r.status,json.load(r)
   except urllib.error.HTTPError as e:code,value=e.code,json.load(e)
   assert code==status,(path,code,value);return value
  def wait(poll,message,seconds=50):
   end=time.monotonic()+seconds
   while time.monotonic()<end:
    v=poll()
    if v:return v
    time.sleep(.02)
   raise AssertionError(message)
  def scenario(layout,mode):
   work=root/f'{layout}-{mode}';work.mkdir();state=work/'state';elsewhere=work/'elsewhere';elsewhere.mkdir();marker=work/'cut';workers=[];origins=[]
   for _ in range(2 if layout=='pipeline' else 1):
    p,url=start('worker','--rpc-address','127.0.0.1:0','--slots','2',worker=True);workers.append(p);origins.append(url)
   def coordinator(reboot=False):
    args=['start','--durable-jobs','--restart-attempts','2','--restart-delay-ms','20','--web-address','127.0.0.1:0','--data-dir',str(work/'elsewhere/../state') if mode=='first-job-cut' and not reboot else str(state)]
    if layout=='pipeline':args+=['--pipeline']
    for origin in origins:args+=['--worker',origin]
    environment={}
    if not reboot and mode.endswith('-cut'):environment={'LD_PRELOAD':str(library),'LUME_SQL_CUT':mode,'LUME_SQL_SYNC_DIRECTORY':str(state if mode=='transaction-cut' else state/'checkpoints'),'LUME_SQL_MARKER':str(marker)}
    return start(*args,cwd=elsewhere if reboot else ROOT,environment=environment)
   process,url=coordinator();api=lambda path,body=None,key=None,instance=None,status=200:call(url,'/api/v1'+path,body,key,instance,status)
   old=api('/cluster')['instance_id'];assert api('/cluster')['capabilities']['durable_sql'];session=api('/sql/sessions',{})['id'];endpoint='/sql/sessions/'+session+'/statements';registry=state/'checkpoints/sql-registry.json'
   def submit(sql,key,instance=None,status=202):return api(endpoint,{'sql':sql},key,instance,status)
   def complete(id):
    value=api('/jobs/'+id)
    if value['state']=='failed':raise AssertionError(value)
    return value if value['state']=='succeeded' else None
   if mode=='metadata':
    source=work/'events.json';source.write_text(''.join(json.dumps({'id':n})+'\n' for n in range(20)));relative=os.path.relpath(source,ROOT)
    sql=f"SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='4194304';SET 'table.local-time-zone'='Asia/Shanghai';CREATE TABLE events(id BIGINT, plus AS id+1) WITH ('connector'='filesystem','format'='json','path'='{relative}');SHOW TABLES"
    receipt=submit(sql,'setup',old);assert receipt['job_ids']==[] and receipt['results'][-1]['rows']==[['events']],receipt
    stop(process,True);process,url=coordinator(True);now=api('/cluster')['instance_id'];info=api('/sql/sessions/'+session);assert info['mode']=='batch' and info['tables'][0]['schema'][1]['computed']
    query='SELECT SUM(plus) AS total FROM events'
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:copies=list(pool.map(lambda _:submit(query,'query',now),range(16)))
    assert len({v['id'] for v in copies})==1 and len({tuple(v['job_ids']) for v in copies})==1
    job=copies[0]['job_ids'][0];result=wait(lambda:complete(job),'query from resumed Catalog did not finish');assert result['rows']==[['210']],result
    submit('DROP TABLE events; RESET','drop',now);assert api('/sql/sessions/'+session)['tables']==[]
    sql_file=work/'setup.sql';sql_file.write_text(sql)
    cli=subprocess.run([BIN,'sql','--endpoint',url,'--session',session,'--file',str(sql_file),'--request-key','setup','--instance-id',old],capture_output=True,text=True,timeout=20);assert cli.returncode==0 and json.loads(cli.stdout)['id']==receipt['id'],(cli.stdout,cli.stderr)
    replay=submit(sql,'setup',old);assert replay['id']==receipt['id'] and api('/sql/sessions/'+session)['tables']==[],replay
    submit(query,'never-admitted',old,409);submit('SELECT 2','setup',now,409)
    stop(process,True);source.unlink();process,url=coordinator(True)
    assert api('/sql/sessions/'+session)['mode']=='streaming' and not api('/sql/sessions/'+session)['tables'];assert complete(job)['rows']==[['210']]
    assert api('/operations/'+copies[0]['id'])['state']=='succeeded';assert api('/operations/'+receipt['id']+'/results')['results'][-1]['rows']==[['events']]
   elif mode=='partial':
    sql="SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='4194304';CREATE TABLE retained(v BIGINT) WITH ('connector'='datagen','number-of-rows'='1'); SELECT 1 AS first;SELECT 2 AS second;SELECT missing"
    receipt=submit(sql,'partial',old,400);assert len(receipt['job_ids'])==2 and receipt['code']=='Validation',receipt
    for id in receipt['job_ids']:wait(lambda:complete(id),'accepted script prefix did not complete')
    stop(process,True);process,url=coordinator(True);replay=submit(sql,'partial',old,400)
    assert replay['id']==receipt['id'] and replay['job_ids']==receipt['job_ids'] and replay['message']==receipt['message']
    assert len(api('/jobs')['items'])==2 and api('/sql/sessions/'+session)['tables'][0]['name']=='retained';assert api('/operations/'+receipt['id'])['state']=='failed'
   elif mode.endswith('-cut'):
    sql="SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='4194304';SELECT 1 AS first;SELECT 2 AS second"
    errors=[]
    def request():
     try:submit(sql,'cut',old)
     except Exception as e:errors.append(type(e).__name__)
    thread=threading.Thread(target=request);thread.start();wait(marker.exists,'Coordinator did not reach synced cut')
    assert pathlib.Path(f'/proc/{process.pid}/status').read_text().split('State:')[1].lstrip().startswith('T')
    saved=json.loads(registry.read_text())['registry']['entries'][-1];assert not saved['published'] and len(saved['jobs'])==2,saved
    files=list((state/'checkpoints').glob('*/durable-job.json'));assert len(files)==(0 if mode=='transaction-cut' else 1),files
    for origin in origins:
     info=call(origin,'/rpc/v1/info');assert info['admitted_tasks']==info['active_tasks']==0,info
    stop(process,True);thread.join(5);assert not thread.is_alive() and errors,errors;process,url=coordinator(True)
    for id in saved['jobs']:wait(lambda:complete(id),'pending SQL publication did not recover')
    replay=submit(sql,'cut',old);assert replay['id']==saved['id'] and replay['job_ids']==saved['jobs'];assert len(api('/jobs')['items'])==2
    assert json.loads(registry.read_text())['registry']['entries'][-1]['published'];assert api('/sql/sessions/'+session)['mode']=='batch'
   elif mode=='lost-reply':
    gate=threading.Event();release=threading.Event();captured={}
    class Lost(http.server.BaseHTTPRequestHandler):
     def log_message(self,*_):pass
     def do_POST(self):
      body=self.rfile.read(int(self.headers['Content-Length']));headers={k:v for k,v in self.headers.items() if k.lower() in ('content-type','idempotency-key','lume-instance-id')}
      with urllib.request.urlopen(urllib.request.Request(url+self.path,data=body,headers=headers),timeout=15) as r:captured['receipt']=json.load(r)
      gate.set();release.wait(20);self.connection.close()
    server=http.server.ThreadingHTTPServer(('127.0.0.1',0),Lost);servers.append(server);threading.Thread(target=server.serve_forever,daemon=True).start();errors=[]
    sql="SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='4194304';SELECT CAST(0.12 AS DECIMAL(10,2)) AS precise"
    def request():
     try:call(f'http://127.0.0.1:{server.server_address[1]}','/api/v1'+endpoint,{'sql':sql},'lost',old,202)
     except Exception as e:errors.append(type(e).__name__)
    thread=threading.Thread(target=request);thread.start();assert gate.wait(20);original=captured['receipt'];stop(process,True);release.set();thread.join(5);assert errors;process,url=coordinator(True)
    replay=submit(sql,'lost',old);assert replay['id']==original['id'] and replay['job_ids']==original['job_ids'] and replay['request_instance_id']==old,replay
    result=wait(lambda:complete(replay['job_ids'][0]),'lost-response query did not complete');assert result['rows']==[['0.12']],result
    assert len(api('/jobs')['items'])==1;submit(sql,'unknown-old-key',old,409)
   elif mode=='corruption':
    receipt=submit("SET 'execution.runtime-mode'='batch';SET 'lume.memory.limit'='4194304';SELECT 1",'finished',old);job=receipt['job_ids'][0];wait(lambda:complete(job),'initial query did not finish');stop(process,True)
    path=state/'checkpoints'/job/'durable-job.json';original=path.read_bytes();path.unlink()
    args=['start','--durable-jobs','--web-address','127.0.0.1:0','--data-dir',str(state)]
    if layout=='pipeline':args+=['--pipeline']
    for origin in origins:args+=['--worker',origin]
    failed=subprocess.run([BIN,*args],cwd=ROOT,capture_output=True,text=True,timeout=20);assert failed.returncode!=0 and 'lost its durable job' in failed.stderr,failed.stderr;path.write_bytes(original)
    data=registry.read_bytes();modified=json.loads(data);modified['registry']['entries'][0]['sql']='SELECT 999';registry.write_text(json.dumps(modified));failed=subprocess.run([BIN,*args],cwd=ROOT,capture_output=True,text=True,timeout=20);assert failed.returncode!=0 and 'checksum' in failed.stderr,failed.stderr;registry.write_bytes(data)
    process,url=coordinator(True);assert complete(job)
   stop(process)
   for worker in workers:stop(worker)
   checks.append({'layout':layout,'case':mode,'real_processes':True,'original_session_and_receipt':True});print(layout,mode,'passed',flush=True)
  try:
   for layout in ('whole','pipeline'):
    for mode in ('metadata','partial','transaction-cut','first-job-cut','lost-reply','corruption'):scenario(layout,mode)
   report={'status':'passed','scope':'opt-in durable SQL sessions, frozen script receipts/jobs and exact original-instance SQL keys; actual synced filesystem boundaries and Coordinator SIGKILL; shared local storage, no HA','checks':checks};(ROOT/'test-results/sql-journal-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
  except BaseException:
   for p in root.glob('process-*.log'):
    if p.stat().st_size:print(p.name,p.read_text())
   raise
  finally:
   for p in reversed(processes):
    try:stop(p)
    except subprocess.TimeoutExpired:p.kill();p.wait(timeout=5)
   for server in servers:server.shutdown();server.server_close()
if __name__=='__main__':main()
