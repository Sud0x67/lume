"""Real Worker exits at exact filesystem boundaries, with resumable disposal facts."""
import concurrent.futures
import hashlib
import json
import pathlib
import shlex
import subprocess
from concurrent_relational_acceptance import ROOT,fixture,wait
from explain_acceptance import start

HOOK = r'''
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
static int unlinked;
static char parent[4096];
static int phase(const char *s){const char *p=getenv("LUME_DISPOSAL_CUT");return p&&strcmp(p,s)==0;}
static void cut(void){
 const char *gate=getenv("LUME_DISPOSAL_GATE");if(!gate)return;
 int fd=open(gate,O_CREAT|O_EXCL|O_WRONLY,0600);if(fd<0)return;
 dprintf(fd,"%d\n",getpid());int(*real)(int)=dlsym(RTLD_NEXT,"fsync");real(fd);close(fd);
 for(;;)pause();
}
static int target(const char *p){size_t n=strlen(p);const char *s="checkpoint-00000000000000000001.json";size_t m=strlen(s);return n>=m&&strcmp(p+n-m,s)==0;}
static void removed(const char *p){snprintf(parent,sizeof(parent),"%s",p);char *last=strrchr(parent,'/');if(last)*last=0;unlinked=1;}
int unlink(const char *p){int(*real)(const char*)=dlsym(RTLD_NEXT,"unlink");if(target(p)&&phase("before-unlink"))cut();int r=real(p);if(r==0&&target(p))removed(p);return r;}
int unlinkat(int fd,const char *p,int flags){int(*real)(int,const char*,int)=dlsym(RTLD_NEXT,"unlinkat");if(target(p)&&phase("before-unlink"))cut();int r=real(fd,p,flags);if(r==0&&target(p))removed(p);return r;}
int fsync(int fd){
 int(*real)(int)=dlsym(RTLD_NEXT,"fsync");int r=real(fd);
 if(r==0&&unlinked&&phase("after-unlink-fsync")){char name[128],path[4096];snprintf(name,sizeof(name),"/proc/self/fd/%d",fd);ssize_t n=readlink(name,path,sizeof(path)-1);if(n>=0){path[n]=0;if(strcmp(path,parent)==0)cut();}}
 return r;
}
static int suffix(const char *p,const char *s){size_t a=strlen(p),b=strlen(s);return a>=b&&strcmp(p+a-b,s)==0;}
static int owned(const char *p){return strstr(p,"savepoint-disposal-")!=NULL;}
static void before_link(const char *p){if(owned(p)&&suffix(p,".complete.json")&&phase("before-complete"))cut();}
static void after_link(const char *p,int r){if(r!=0||!owned(p))return;if(suffix(p,".intent.json")&&phase("after-intent-link"))cut();if(suffix(p,".complete.json")&&phase("after-complete-link"))cut();}
int link(const char *from,const char *to){int(*real)(const char*,const char*)=dlsym(RTLD_NEXT,"link");before_link(to);int r=real(from,to);after_link(to,r);return r;}
int linkat(int a,const char *from,int b,const char *to,int flags){int(*real)(int,const char*,int,const char*,int)=dlsym(RTLD_NEXT,"linkat");before_link(to);int r=real(a,from,b,to,flags);after_link(to,r);return r;}
'''


def run(root):
    from disposal_acceptance import setup,dispose,latest,physical
    source=root/'disposal-cut.c';source.write_text(HOOK)
    library=root/'disposal-cut.so'
    subprocess.run(['cc','-shared','-fPIC','-O2',str(source),'-o',str(library),'-ldl'],check=True,timeout=30)
    checks=[]
    for phase in ['after-intent-link','before-unlink','after-unlink-fsync','before-complete','after-complete-link']:
        gate=root/(phase+'.gate')
        wrapper=root/(phase+'-worker')
        wrapper.write_text('#!/bin/sh\nexec env '+ ' '.join(shlex.quote(s) for s in ['LD_PRELOAD='+str(library),'LUME_DISPOSAL_CUT='+phase,'LUME_DISPOSAL_GATE='+str(gate),str(ROOT/'target/debug/lume')])+' "$@"\n')
        wrapper.chmod(0o755)
        with fixture(root,phase,rpc_version=18,worker_binary=wrapper) as f:
            start(f,'whole');job,first,second,output=setup(f)
            assert first['id']==1,first
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                pending=pool.submit(dispose,f,first,phase,500)
                wait(lambda:gate.exists(),20)
                pid=int(gate.read_text())
                server=next(s for s in f.servers if s.worker.pid==pid)
                assert server.worker.poll() is None
                before={'manifest_exists':pathlib.Path(first['location']).exists(),'intent_files':[p.name for p in pathlib.Path(first['location']).parent.glob('savepoint-disposal-*')],'boundary_pid':pid}
                if phase in ['after-intent-link','before-unlink']:assert before['manifest_exists']
                else:assert not before['manifest_exists']
                server.worker.kill();server.worker.wait(timeout=10)
                pending.result(timeout=15)
            wait(lambda:(lambda j:j if j['state']=='failed' else None)(f.api('/jobs/'+job)),20)
            receipt=dispose(f,first,phase)
            assert receipt==dispose(f,first,phase)
            directory=pathlib.Path(first['location']).parent
            keyhash=hashlib.sha256(phase.encode()).hexdigest()
            assert not list(directory.glob(f'.savepoint-disposal-{keyhash}.*.json.pending-*')),list(directory.iterdir())
            replay=f.api('/jobs/restore',{'location':latest(second)},202)['job_ids'][0]
            done=wait(lambda:f.job(replay),40)
            assert physical(output,120)==120 and done['metrics']['input_rows']=='120'
            checks.append({'case':'worker-sigkill-'+phase,'boundary':before,'receipt':receipt,'restored':done,**f.record(allow_stopped=True)})
            print(phase+' actual Worker SIGKILL and original-key recovery passed',flush=True)
    return checks
