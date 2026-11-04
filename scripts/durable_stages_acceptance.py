#!/usr/bin/env python3
"""Real five-Worker native staged jobs, synced journal cuts and owned SIGKILL.
The syscall gate blocks only the writing thread after the real directory fsync;
it never changes a journal, fakes an acknowledgement or advances a Source.
"""
import collections
import concurrent.futures
import contextlib
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from worker_stages_acceptance import Fleet,wait,request,payload,expected,sql,verify,ROOT,OUT
from change_task_acceptance import sha,physical

HOOK=r'''
#define _GNU_SOURCE
#include <dlfcn.h>
#include <unistd.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
static _Thread_local int armed=0;
static _Thread_local char target[4096],cut[4096];
static void observe(const char *to){
 const char *mode=getenv("LUME_STAGE_CUT");if(!mode || armed)return;
 const char *name=strrchr(to,'/');name=name?name+1:to;int hit=0;
 if(strcmp(mode,"first-release")==0)hit=strcmp(name,"change-stage-release-00000000000000000001.json")==0;
 else if(strstr(mode,"-decision") && strncmp(name,"change-stages-",14)==0 && strcmp(name,"change-stages-00000000000000000001.json")!=0){
  char data[1048576];int fd=open(to,O_RDONLY);ssize_t n=fd<0?-1:read(fd,data,sizeof(data)-1);if(fd>=0)close(fd);
  if(n>0){data[n]=0;const char *kind=strncmp(mode,"checkpoint",10)==0?"\\\"kind\\\":\\\"checkpoint\\\"":strncmp(mode,"savepoint",9)==0?"\\\"kind\\\":\\\"savepoint\\\"":"\\\"kind\\\":\\\"stop\\\"";hit=strstr(data,kind)!=NULL;}
 } else if(strcmp(name,"durable-job.json")==0 || strcmp(name,"sql-registry.json")==0){
  char data[1048576];int fd=open(to,O_RDONLY);ssize_t n=fd<0?-1:read(fd,data,sizeof(data)-1);if(fd>=0)close(fd);
  if(n>0){data[n]=0;
   if(strcmp(mode,"sql-transaction")==0)hit=strstr(data,"\"published\":false")&&strstr(data,"\"executions\":[{");
   if(strcmp(mode,"first-job")==0 && strcmp(name,"durable-job.json")==0)hit=strstr(data,"\"phase\":\"admitted\"")&&strstr(data,"\"intents\":[]");
   if(strcmp(mode,"stop-intent")==0 && strcmp(name,"durable-job.json")==0)hit=strstr(data,"\"stop\":{")!=NULL;
   if(strcmp(mode,"cancel-intent")==0 && strcmp(name,"durable-job.json")==0)hit=strstr(data,"\"cancelled\":true")!=NULL;
  }
 }
 if(hit){snprintf(cut,sizeof(cut),"%s",to);snprintf(target,sizeof(target),"%s",to);char *slash=strrchr(target,'/');if(slash){*slash=0;armed=1;}}
}
int rename(const char *from,const char *to){int(*real)(const char*,const char*)=dlsym(RTLD_NEXT,"rename");int r=real(from,to);if(r==0)observe(to);return r;}
int link(const char *from,const char *to){int(*real)(const char*,const char*)=dlsym(RTLD_NEXT,"link");int r=real(from,to);if(r==0)observe(to);return r;}
int linkat(int a,const char *from,int b,const char *to,int flags){int(*real)(int,const char*,int,const char*,int)=dlsym(RTLD_NEXT,"linkat");int r=real(a,from,b,to,flags);if(r==0)observe(to);return r;}
int fsync(int fd){int(*real)(int)=dlsym(RTLD_NEXT,"fsync");int r=real(fd);
 if(r==0 && armed){char descriptor[80],path[4096];snprintf(descriptor,sizeof(descriptor),"/proc/self/fd/%d",fd);ssize_t n=readlink(descriptor,path,sizeof(path)-1);
  if(n>0){path[n]=0;if(strcmp(path,target)==0){armed=0;int marker=open(getenv("LUME_STAGE_MARKER"),O_WRONLY|O_CREAT|O_TRUNC,0600);if(marker>=0){write(marker,cut,strlen(cut));close(marker);}for(;;)usleep(10000);}}
 }return r;
}
'''


def call(base,path,body=None,key=None,instance=None,status=200):
    headers={'Content-Type':'application/json'}
    if key:headers['Idempotency-Key']=key
    if instance:headers['Lume-Instance-Id']=instance
    req=urllib.request.Request(base+'/api/v1'+path,data=None if body is None else json.dumps(body).encode(),headers=headers)
    try:
        with urllib.request.urlopen(req,timeout=30) as r:code,value=r.status,json.load(r)
    except urllib.error.HTTPError as e:code,value=e.code,json.load(e)
    assert code==status,(path,code,value)
    return value


def owned_kill(p,binary):
    assert p.poll() is None
    proc=Path('/proc')/str(p.pid)
    assert sha(proc/'exe')==binary and (proc/'cmdline').read_bytes().split(b'\0')[:-1]==[str(a).encode() for a in p.args]
    p.kill();assert p.wait(timeout=15)==-9
    return {'pid':p.pid,'argv':p.args,'executable_sha256':binary}


class DurableFleet(Fleet):
    def start_env(self,args,environment):
        index=len(self.processes);log=(self.root/f'process-{index}.log').open('w');self.logs.append(log)
        argv=[str(ROOT/'target/debug/lume'),*args];p=subprocess.Popen(argv,cwd=ROOT,env={**os.environ,**environment},stdout=subprocess.PIPE,stderr=log,text=True);self.processes.append(p)
        assert select.select([p.stdout],[],[],25)[0],('startup',p.poll(),argv)
        line=p.stdout.readline().strip();assert line.startswith('Lume Console '),(line,(self.root/f'process-{index}.log').read_text())
        url=line.split('Lume Console ')[1]
        (self.root/f'process-{index}.json').write_text(json.dumps({'pid':p.pid,'argv':argv,'url':url,'environment':environment}))
        return p,url
    def coordinator(self,root,hook=None,mode=None,address='127.0.0.1:0',attempts=3,profile=29):
        args=['start','--change-stages','--change-stages-version',str(profile),'--durable-jobs','--restart-attempts',str(attempts),'--restart-delay-ms','100','--data-dir',str(root),'--web-address',address]
        for url in self.urls:args+=['--worker',url]
        env={'LD_PRELOAD':str(hook),'LUME_STAGE_CUT':mode,'LUME_STAGE_MARKER':str(root/'cut')} if mode else {}
        return self.start_env(args,env)
    def reboot(self,p,url):
        killed=owned_kill(p,self.main_sha);args=p.args[1:].copy();args[args.index('--web-address')+1]=url.split('://')[1]
        newer,endpoint=self.start_env(args,{})
        assert endpoint==url
        return newer,killed


@contextlib.contextmanager
def fleet(root):
    f=DurableFleet(root)
    try:yield f
    finally:f.close()


def job(url,id,state=None):
    value=call(url,'/jobs/'+id)
    if state!='failed':assert value['state']!='failed',value
    return value if state is None or value['state']==state else None


def operation(url,id):
    value=call(url,'/operations/'+id)
    return value if value['state'] not in ['accepted','running'] else None


def saved(url,id,kind):
    reply=call(url,'/jobs/'+id+'/actions',{'action':kind},status=202)
    done=wait(lambda:operation(url,reply['id']),90);assert done['state']=='succeeded',done
    return done


def journals(root,id):
    path=root/'checkpoints'/id/'durable-job.json';e=json.loads(path.read_text())
    import hashlib
    assert e['version']==6 and e['job']['layout']=='change_stages'
    value=json.dumps([6,'raw_sources_multiple_change_computes',e['job'],e['controls']],separators=(',',':'),ensure_ascii=False).encode()
    assert hashlib.sha256(value).hexdigest()==e['sha256']
    p=root/'checkpoints/sql-registry.json';r=json.loads(p.read_text())
    assert r['version']==5 and r['registry']['execution_layout']=='change_stages'
    value=json.dumps([5,'sql_change_stages',r['registry']],separators=(',',':'),ensure_ascii=False).encode();assert hashlib.sha256(value).hexdigest()==r['sha256']
    return {'job_journal':str(path),'sql_registry':str(p),'job':e['job']}


def submitted(url,text,key='script-key'):
    sid=call(url,'/sql/sessions',{})['id'];old=call(url,'/cluster')['instance_id']
    reply=call(url,'/sql/sessions/'+sid+'/statements',{'sql':text},key,old,202)
    assert not reply.get('error') and reply['job_ids'],reply
    return sid,old,reply


def operations(root):
    with fleet(root/'fleet') as f:
        state=root/'coordinator';p,url=f.coordinator(state)
        cap=call(url,'/cluster')['capabilities'];assert all(cap[k] for k in ['durable_jobs','durable_controls','durable_sql'])
        text=sql(32,8);sid,old,reply=submitted(url,text);id=reply['job_ids'][0]
        wait(lambda:job(url,id) if int(job(url,id)['metrics']['input_rows'])>=8 else None)
        manual=saved(url,id,'savepoint');stop=saved(url,id,'stop');stopped=wait(lambda:job(url,id,'stopped'),90);verify(stopped);j=journals(state,id);f.idle()
        assert len(j['job']['placements'])==5
        p,killed=f.reboot(p,url);history=job(url,id);assert history['state']=='stopped' and history['rows']==stopped['rows'] and history['created_at']==stopped['created_at']
        assert call(url,'/operations/'+manual['id'])['state']=='succeeded'
        replay=call(url,'/sql/sessions/'+sid+'/statements',{'sql':text},'script-key',old,202);assert replay['id']==reply['id'] and replay['job_ids']==reply['job_ids'] and len(call(url,'/jobs')['items'])==1
        call(url,'/sql/sessions/'+sid+'/statements',{'sql':text+' '},'script-key',old,409)
        point=stopped['checkpoints'][-1]['location'];new=call(url,'/cluster')['instance_id']
        restored=call(url,'/jobs/restore',{'location':point},'restore-key',new,202);next=restored['job_ids'][0]
        done=wait(lambda:job(url,next,'succeeded'),120);verify(done);assert done['metrics']['input_rows']=='64';f.idle()
        p,killed2=f.reboot(p,url);assert job(url,next)['rows']==done['rows'] and call(url,'/operations/'+restored['id'])['state']=='succeeded'
        final=call(url,'/jobs/restore',{'location':done['checkpoints'][-1]['location']},status=202);terminal=wait(lambda:job(url,final['job_ids'][0],'succeeded'),45)
        assert not terminal['placements'] and terminal['rows']==done['rows'];f.idle()
        return {'case':'operations-and-sql-identity','reply':reply,'manual':manual,'stopped':stopped,'done':done,'replay':terminal,'journal':j,'coordinator_kills':[killed,killed2]}


def cuts(root,hook,modes=None):
    checks=[]
    for mode in modes or ['sql-transaction','first-job','checkpoint-decision','savepoint-decision','stop-decision','stop-intent','cancel-intent','first-release']:
        case=root/mode;case.mkdir(parents=True)
        with fleet(case/'fleet') as f,concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
            state=case/'coordinator';p,url=f.coordinator(state,hook,mode)
            old=call(url,'/cluster')['instance_id'];sid=call(url,'/sql/sessions',{})['id']
            text=sql(16,8,300 if mode=='checkpoint-decision' else None)
            if mode=='first-job':text+=';WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) SELECT COALESCE(q.k,b.k) AS k,COUNT(*) AS n,SUM(q.n) AS total FROM q FULL JOIN b ON q.k=b.k GROUP BY COALESCE(q.k,b.k)'
            future=executor.submit(call,url,'/sql/sessions/'+sid+'/statements',{'sql':text},'script-key',old,202)
            id=None;control=None
            if mode not in ['sql-transaction','first-job']:
                reply=future.result(timeout=30);id=reply['job_ids'][0]
                if mode not in ['first-release','checkpoint-decision']:wait(lambda:job(url,id) if int(job(url,id)['metrics']['input_rows'])>=4 else None,60)
                if mode in ['savepoint-decision','stop-decision','stop-intent','cancel-intent']:
                    action='savepoint' if mode.startswith('savepoint') else 'cancel' if mode.startswith('cancel') else 'stop'
                    control=executor.submit(call,url,'/jobs/'+id+'/actions',{'action':action},'control-key',old,202)
            def held():
                assert p.poll() is None,(mode,p.returncode)
                q=state/'cut'
                return q.read_text() if q.exists() and q.read_text() else None
            point=wait(held,60);assert Path(point).is_file()
            if mode=='first-release':
                # The global zero decision is committed, but no release RPC has
                # reached a Source. HTTP stays live while only its writer waits.
                zero=payload(Path(point).parent/'change-stages-00000000000000000001.json');assert all(s['cut']['state']['offset']==0 for s in zero['sources'])
                control=executor.submit(call,url,'/jobs/'+id+'/actions',{'action':'stop'},'control-key',old,202);control_reply=control.result(timeout=15)
                assert journals(state,id)['job']['stop'] is not None
            frozen=sha(point);observed=case/'gate-observed.json';observed.write_bytes(Path(point).read_bytes());assert sha(observed)==frozen
            at_kill={str(q.relative_to(state)):sha(q) for q in state.rglob('*.json')}
            at_kill_genesis=[str(q.relative_to(state)) for q in state.rglob('source-genesis')]
            p,killed=f.reboot(p,url)
            for pending in [future,control]:
                if pending is not None:
                    try:pending.result(timeout=10)
                    except (urllib.error.URLError,ConnectionError,TimeoutError,OSError):pass
            replay=call(url,'/sql/sessions/'+sid+'/statements',{'sql':text},'script-key',old,202);ids=replay['job_ids']
            assert len(ids)==(2 if mode=='first-job' else 1) and (id is None or ids==[id])
            target='stopped' if mode in ['stop-decision','stop-intent','first-release'] else 'cancelled' if mode=='cancel-intent' else 'succeeded'
            done=[wait(lambda id=id:job(url,id,target),120) for id in ids]
            if target!='cancelled':
                for d in done:verify(d)
            if mode=='first-release':assert done[0]['metrics']['input_rows']=='0' and done[0]['metrics']['output_rows']=='0'
            if mode not in ['sql-transaction','first-job','stop-intent','cancel-intent']:assert sha(point)==frozen
            if control is not None:
                again=call(url,'/jobs/'+ids[0]+'/actions',{'action':'stop' if mode=='first-release' else 'savepoint' if mode.startswith('savepoint') else 'cancel' if mode.startswith('cancel') else 'stop'},'control-key',old,202)
                op=wait(lambda:operation(url,again['id']),45);assert op['state']=='succeeded',op
            else:op=None
            j=[journals(state,id) for id in ids]
            if mode in ['stop-decision','cancel-intent']:
                assert not done[0]['placements'] and len(j[0]['job']['intents'])==5
            f.idle()
            checks.append({'case':mode,'gate':point,'gate_sha256_at_kill':frozen,'gate_observed':str(observed),'at_kill_json_sha256':at_kill,'at_kill_genesis':at_kill_genesis,'coordinator_kill':killed,'reply':replay,'done':done,'control':op,'journals':j})
            print('durable cut',mode,'passed',flush=True)
    return checks


def workers(root):
    checks=[]
    for role,task in [('source',0),('compute',3)]:
        with fleet(root/role/'fleet') as f:
            state=root/role/'coordinator';p,url=f.coordinator(state)
            _,_,reply=submitted(url,sql(24,8,400));id=reply['job_ids'][0]
            current=wait(lambda:job(url,id) if int(job(url,id)['metrics']['input_rows'])>=8 else None)
            placement=next(p for p in current['placements'] if p['task_id']==task);index=next(i for i,p in enumerate(f.worker_processes) if p.pid==placement['process_id'])
            old=f.worker_processes[index];killed=owned_kill(old,f.main_sha);address=f.urls[index].split('://')[1]
            replacement,endpoint=f.start('worker','--rpc-address',address,'--slots','2');assert endpoint==f.urls[index];f.worker_processes[index]=replacement
            done=wait(lambda:job(url,id,'succeeded'),150);verify(done)
            assert done['metrics']['input_rows']=='48' and done['restart_count']>=1
            assert any(r['process_id']==replacement.pid for r in done['placements'])
            j=journals(state,id);assert j['job']['restarts'] and len(j['job']['restarts'][0]['previous_placements'])==5
            f.idle();checks.append({'case':'automatic-'+role,'killed':killed,'replacement_pid':replacement.pid,'done':done,'journal':j})
            print('automatic Worker',role,'passed',flush=True)
    return checks


def main():
    root=Path(tempfile.mkdtemp(prefix='durable-stages-',dir=OUT)).resolve();source=root/'cut.c';source.write_text(HOOK);hook=root/'cut.so'
    subprocess.run(['cc','-shared','-fPIC','-o',str(hook),str(source),'-ldl'],check=True,capture_output=True)
    checks=[operations(root/'operations')];print('durable operations passed',flush=True)
    checks+=cuts(root/'cuts',hook);checks+=workers(root/'workers')
    report={'status':'passed','binary_sha256':sha(ROOT/'target/debug/lume'),'evidence_root':str(root),'checks':checks,'hook_source_sha256':sha(source),'hook_library_sha256':sha(hook)}
    (OUT/'durable-stages-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print('durable staged acceptance passed:',len(checks),flush=True)


if __name__=='__main__':main()
