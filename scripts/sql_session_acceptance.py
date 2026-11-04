#!/usr/bin/env python3
"""Native SQL session close/expiry with real jobs, restarts and syscall cuts."""
import concurrent.futures,hashlib,json,os,pathlib,select,signal,subprocess,tempfile,time,urllib.error,urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1];BIN=ROOT/'target/debug/lume'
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
static int closing(const char *path){static char data[2097152];int fd=open(path,O_RDONLY);ssize_t n=fd<0?-1:read(fd,data,sizeof(data)-1);if(fd>=0)close(fd);if(n<0)return 0;data[n]=0;return strstr(data,"\"closed_sessions\":{\"")!=NULL;}
static void cut(){int fd=open(getenv("LUME_SESSION_MARKER"),O_WRONLY|O_CREAT|O_TRUNC,0600);if(fd>=0){write(fd,"cut",3);close(fd);}raise(SIGSTOP);}
int rename(const char *from,const char *to){int(*real)(const char*,const char*)=dlsym(RTLD_NEXT,"rename");int target=getenv("LUME_SESSION_CUT")&&strstr(to,"sql-registry.json")&&closing(from);if(target&&strcmp(getenv("LUME_SESSION_CUT"),"before")==0)cut();int r=real(from,to);if(r==0&&target)armed=1;return r;}
int fsync(int fd){int(*real)(int)=dlsym(RTLD_NEXT,"fsync");int r=real(fd);if(r==0&&armed){char p[80],target[4096];snprintf(p,sizeof(p),"/proc/self/fd/%d",fd);ssize_t n=readlink(p,target,sizeof(target)-1);if(n>0){target[n]=0;if(strcmp(target,getenv("LUME_SESSION_DIRECTORY"))==0){armed=0;cut();}}}return r;}
'''
def wait(poll,seconds=25):
 until=time.monotonic()+seconds
 while time.monotonic()<until:
  value=poll()
  if value:return value
  time.sleep(.025)
 raise AssertionError('condition not observed')
def call(url,path,body=None,method=None,status=200,key=None,instance=None):
 headers={'Content-Type':'application/json'}
 if key:headers['Idempotency-Key']=key
 if instance:headers['Lume-Instance-Id']=instance
 req=urllib.request.Request(url+'/api/v1'+path,data=None if body is None else json.dumps(body).encode(),headers=headers,method=method)
 try:
  with urllib.request.urlopen(req,timeout=12) as r:code,value=r.status,json.load(r)
 except urllib.error.HTTPError as e:code,value=e.code,json.load(e)
 assert code==status,(path,code,value);return value
class Owned:
 def __init__(self,root,layout):
  self.root,self.layout=root,layout;root.mkdir();self.processes=[];self.workers=[];self.state=root/'state'
  for _ in range(2 if layout=='pipeline' else 0 if layout=='local' else 1):
   p,url=self.start(['worker','--rpc-address','127.0.0.1:0'],worker=True);self.workers.append((p,url))
 def args(self,ttl=None):
  args=['start','--web-address','127.0.0.1:0','--data-dir',str(self.state)]
  if self.layout=='local':args+=['--local']
  else:
   args+=['--batch-stages','--batch-retries','2'] if self.layout=='batch' else ['--durable-jobs','--restart-attempts','3','--restart-delay-ms','20']
   if self.layout=='pipeline':args+=['--pipeline']
   for _,url in self.workers:args+=['--worker',url]
  if ttl is not None:args+=['--sql-session-idle-timeout-ms',str(ttl)]
  return args
 def start(self,args,worker=False,binary=BIN,environment=None):
  log=(self.root/f'p{len(self.processes)}.log').open('w');p=subprocess.Popen([str(binary),*args],cwd=ROOT,stdout=subprocess.PIPE,stderr=log,text=True,env={**os.environ,**(environment or {})});log.close();self.processes.append(p)
  assert select.select([p.stdout],[],[],20)[0],args;line=p.stdout.readline().strip();prefix='Lume Worker ' if worker else 'Lume Console ';assert line.startswith(prefix),(line,p.poll(),args);return p,line[len(prefix):]
 def coordinator(self,**kwargs):self.p,self.url=self.start(self.args(kwargs.pop('ttl',None)),**kwargs)
 def api(self,*args,**kwargs):return call(self.url,*args,**kwargs)
 def stop(self,p=None,kill=False):
  p=p or self.p
  if p.poll() is None:p.send_signal(signal.SIGKILL if kill else signal.SIGINT);p.wait(timeout=15)
 def jobs(self):return self.api('/jobs')['items']
 def idle(self):
  values=[json.load(urllib.request.urlopen(url+'/rpc/v1/info',timeout=5)) for _,url in self.workers]
  return values if all(v['active_tasks']==v['reserved_bytes']==v['queued_event_bytes']==0 for v in values) else None
 def cleanup(self):
  for p in reversed(self.processes):
   if p.poll() is None:
    state=pathlib.Path('/proc',str(p.pid),'stat').read_text().rsplit(')',1)[1].split()[0]
    self.stop(p,kill=state=='T')
 def scenario(self):
  session=self.api('/sql/sessions',{})['id'];instance=self.api('/cluster')['instance_id']
  sql="SET 'execution.checkpointing.interval'='100 ms';CREATE TABLE live(k BIGINT) WITH ('connector'='datagen','rows-per-second'='5');SELECT k FROM live;SELECT 7;SELECT missing"
  if self.layout=='batch':sql="SET 'execution.runtime-mode'='batch';"+sql.replace("'rows-per-second'='5'","'rows-per-second'='5','number-of-rows'='200'")
  receipt=self.api('/sql/sessions/'+session+'/statements',{'sql':sql},status=400,key='original',instance=instance)
  assert len(receipt['job_ids'])==2,receipt
  job=receipt['job_ids'][0];wait(lambda:self.api('/jobs/'+job)['state']=='running')
  return session,instance,sql,receipt,job
 def finish(self,job):
  self.api('/jobs/'+job+'/actions',{'action':'cancel'},status=202);wait(lambda:self.api('/jobs/'+job)['state']=='cancelled')
  if self.workers:wait(self.idle)
def main():
 checks=[];legacy=ROOT/'test-results/lume-pre-session-v2'
 with tempfile.TemporaryDirectory(prefix='lume-session-') as directory:
  root=pathlib.Path(directory);(root/'cut.c').write_text(HOOK);library=root/'cut.so';subprocess.run(['cc','-shared','-fPIC','-o',str(library),str(root/'cut.c'),'-ldl'],capture_output=True,check=True)
  for layout in ['local','whole','pipeline','batch']:
   f=Owned(root/f'manual-{layout}',layout)
   try:
    f.coordinator();sid,instance,sql,receipt,job=f.scenario();path='/sql/sessions/'+sid
    assert f.api(path,method='DELETE',status=409,instance='wrong-instance')['code']=='Conflict'
    closed=f.api(path,method='DELETE',instance=instance);assert closed['state']=='closed' and closed['tables']==[] and closed['close_reason']=='manual'
    assert f.api(path,method='DELETE',instance='old-instance')['closed_at']==closed['closed_at']
    assert f.api('/jobs/'+job)['state']=='running';f.api(path+'/statements',{'sql':'SELECT 99'},key='new',status=409)
    retry=f.api(path+'/statements',{'sql':sql},key='original',instance=instance,status=400);assert retry['id']==receipt['id'] and retry['job_ids']==receipt['job_ids']
    f.api(path+'/statements',{'sql':'SELECT 99'},key='original',status=409)
    cli=subprocess.run([str(BIN),'session','status',sid,'--endpoint',f.url],capture_output=True,text=True,check=True);assert json.loads(cli.stdout)['state']=='closed'
    if layout not in ['local','batch']:
     f.stop(kill=True);f.coordinator();restored=f.api(path);assert restored['closed_at']==closed['closed_at'] and restored['tables']==[]
     assert f.api(path+'/statements',{'sql':sql},key='original',instance=instance,status=400)['id']==receipt['id']
     wait(lambda:f.api('/jobs/'+job)['state']=='running')
    fresh=f.api('/sql/sessions',{});assert fresh['id']!=sid and f.api('/sql/sessions/'+fresh['id'])['tables']==[]
    cli=subprocess.run([str(BIN),'session','close',fresh['id'],'--endpoint',f.url],capture_output=True,text=True,check=True);assert json.loads(cli.stdout)['state']=='closed'
    assert len(f.jobs())==2;f.finish(job);checks.append({'case':'manual-'+layout,'closed':closed,'job':job,'receipt':receipt['id'],'jobs_after_close':2,'idle':f.idle() if f.workers else []})
   finally:f.cleanup()
   print('manual',layout,'passed',flush=True)
  for layout in ['whole','pipeline']:
   f=Owned(root/f'expiry-{layout}',layout)
   try:
    f.coordinator(ttl=2000);sid,instance,sql,receipt,job=f.scenario();info=f.api('/sql/sessions/'+sid);assert info['idle_timeout_ms']==2000
    deadline=info['expires_at'];f.stop(kill=True)
    while time.time()*1000<=deadline+100:
     assert all(p.poll() is None for p,_ in f.workers);time.sleep(.025)
    f.coordinator();closed=f.api('/sql/sessions/'+sid);assert closed['state']=='closed' and closed['close_reason']=='idle_timeout' and closed['expires_at']==deadline,closed
    assert f.api('/sql/sessions/'+sid+'/statements',{'sql':sql},key='original',instance=instance,status=400)['id']==receipt['id']
    wait(lambda:f.api('/jobs/'+job)['state']=='running');assert len(f.jobs())==2;f.finish(job)
    checks.append({'case':'expiry-across-restart-'+layout,'closed':closed,'original_deadline':deadline,'idle':f.idle()})
   finally:f.cleanup()
   print('expiry restart',layout,'passed',flush=True)
  for layout in ['whole','pipeline']:
   for mode in ['before','after']:
    f=Owned(root/f'cut-{layout}-{mode}',layout)
    try:
     marker=f.root/'marker';f.coordinator(environment={'LD_PRELOAD':str(library),'LUME_SESSION_CUT':mode,'LUME_SESSION_MARKER':str(marker),'LUME_SESSION_DIRECTORY':str(f.state/'checkpoints')})
     sid,instance,sql,receipt,job=f.scenario();path='/sql/sessions/'+sid
     with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
      pending=pool.submit(f.api,path,method='DELETE',instance=instance)
      wait(marker.exists);wait(lambda:pathlib.Path('/proc',str(f.p.pid),'stat').read_text().rsplit(')',1)[1].split()[0]=='T')
      f.stop(kill=True)
      try:pending.result(timeout=15)
      except (OSError,urllib.error.URLError):pass
      else:raise AssertionError('cut unexpectedly returned an acknowledgement')
     f.coordinator();view=f.api(path);assert view['state']==('open' if mode=='before' else 'closed'),view
     closed=f.api(path,method='DELETE');assert closed['state']=='closed'
     assert f.api(path+'/statements',{'sql':sql},key='original',instance=instance,status=400)['id']==receipt['id'];wait(lambda:f.api('/jobs/'+job)['state']=='running')
     assert len(f.jobs())==2;f.finish(job);checks.append({'case':f'actual-syscall-{layout}-{mode}','state_after_crash':view['state'],'closed':closed,'receipt':receipt['id'],'idle':f.idle()})
    finally:f.cleanup()
    print('cut',layout,mode,'passed',flush=True)
  f=Owned(root/'capacity','local')
  try:
   f.coordinator();ids=[f.api('/sql/sessions',{})['id'] for _ in range(512)];f.api('/sql/sessions',{},status=429);f.api('/sql/sessions/'+ids[0],method='DELETE');assert f.api('/sql/sessions',{})['state']=='open';checks.append({'case':'512-active-capacity-reclaimed'})
  finally:f.cleanup()
  f=Owned(root/'background-expiry','local')
  try:
   f.coordinator(ttl=200);sid=f.api('/sql/sessions',{})['id']
   # No session access drives expiry; inspect retained service activity through /cluster.
   until=time.monotonic()+1.2
   while time.monotonic()<until:assert f.p.poll() is None;f.api('/cluster');time.sleep(.025)
   assert f.api('/cluster')['sql_sessions']['active']==0
   closed=f.api('/sql/sessions/'+sid);assert closed['close_reason']=='idle_timeout';checks.append({'case':'idle-service-background-expiry','closed':closed})
  finally:f.cleanup()
  if legacy.is_file():
   f=Owned(root/'legacy','whole')
   try:
    f.coordinator(binary=legacy);sid=f.api('/sql/sessions',{})['id'];original=f.api('/cluster')['instance_id'];sql="SET 'execution.runtime-mode'='batch';CREATE TABLE legacy_table(k INT) WITH ('connector'='datagen','number-of-rows'='1');SELECT 7"
    receipt=f.api('/sql/sessions/'+sid+'/statements',{'sql':sql},key='legacy',instance=original,status=202);wait(lambda:f.api('/jobs/'+receipt['job_ids'][0])['state']=='succeeded');f.stop()
    registry=f.state/'checkpoints/sql-registry.json';assert json.loads(registry.read_text())['version']==1
    f.coordinator(ttl=200);migrated=f.api('/sql/sessions/'+sid);assert migrated['idle_timeout_ms'] is None and len(migrated['tables'])==1
    closed=f.api('/sql/sessions/'+sid,method='DELETE');assert json.loads(registry.read_text())['version']==2;f.stop()
    old=subprocess.run([str(legacy),*f.args()],cwd=ROOT,capture_output=True,text=True,timeout=15);assert old.returncode!=0 and 'unknown field' in old.stderr and ('leases' in old.stderr or 'closed_sessions' in old.stderr),(old.stdout,old.stderr)
    f.coordinator();assert f.api('/sql/sessions/'+sid)['closed_at']==closed['closed_at'];assert f.api('/sql/sessions/'+sid+'/statements',{'sql':sql},key='legacy',instance=original,status=202)['id']==receipt['id'];wait(f.idle)
    checks.append({'case':'actual-v1-producer-upgrade-and-old-reader-rejection','legacy_binary_sha256':hashlib.sha256(legacy.read_bytes()).hexdigest(),'migrated':migrated,'old_reader_stderr':old.stderr,'closed':closed})
   finally:f.cleanup()
  report={'status':'passed','binary_sha256':hashlib.sha256(BIN.read_bytes()).hexdigest(),'checks':checks};(ROOT/'test-results/sql-session-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print(len(checks),'SQL session scenarios passed',flush=True)
if __name__=='__main__':main()
