#!/usr/bin/env python3
"""Owned file staging: actual SQL layouts, shared roots and syscall crash cuts."""
import contextlib
import hashlib
import json
import pathlib
import shlex
import signal
import subprocess
import tempfile
from concurrent_relational_acceptance import ROOT, fixture, wait
from disposal_acceptance import saved
from explain_acceptance import start


def gate_info(path):
    def read():
        try:return json.loads(path.read_text())
        except (FileNotFoundError,json.JSONDecodeError):return None
    return wait(read,20)


def owner(point):
    directory=pathlib.Path(point['location']).parent
    value=json.loads(json.loads((directory/'file-sink-staging.json').read_text())['payload'])
    assert value['lineage']==str(directory.resolve())
    return pathlib.Path(value['root'])/('.lume-staging-'+value['id'])


def sql(output,format='json',rows=120,rate=80):
    return f"CREATE TABLE s(id BIGINT) WITH ('connector'='datagen','number-of-rows'='{rows}','rows-per-second'='{rate}');CREATE TABLE o(id BIGINT) WITH ('connector'='filesystem','path'='{output}','format'='{format}');INSERT INTO o SELECT id FROM s"


def inputs(f,job,n):
    return wait(lambda:(lambda j:j if int(j['metrics']['input_rows'])>=n else None)(f.api('/jobs/'+job)))


def exact(f,output,format,count=120,endpoint=None):
    query=f"SET 'execution.runtime-mode'='batch';CREATE TABLE s(id BIGINT) WITH ('connector'='filesystem','path'='{output}','format'='{format}');SELECT id FROM s ORDER BY id"
    job=f.submit(query,endpoint=endpoint)
    result=wait(lambda:f.job(job) if endpoint is None else (lambda j:j if j['state']=='succeeded' else None)(f.api('/jobs/'+job,endpoint=endpoint)),30)
    assert result['rows']==[[str(n)] for n in range(1,count+1)],result
    return result


def run_basic(root):
    checks=[]
    for mode in ['local','whole','pipeline','durable','durable-pipeline']:
        for format in ['json','csv','parquet']:
            with fixture(root,mode+'-'+format,rpc_version=18) as f:
                args=start(f,mode);output=f.root/'out';job=f.submit(sql(output,format));inputs(f,job,8)
                point=saved(f,job,'stop');wait(lambda:f.job(job,'stopped'))
                stage=owner(point);assert stage.is_dir() and not list(stage.glob('.pending-*'))
                before={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in output.glob('part-*')}
                if 'durable' in mode:
                    f.coordinator.kill();f.coordinator.wait(timeout=10);f.coordinator,f.endpoint=f.start(*args)
                    assert f.api('/jobs/'+job)['state']=='stopped'
                resumed=f.api('/jobs/restore',{'location':point['location']},202)['job_ids'][0]
                done=wait(lambda:f.job(resumed),30);assert done['metrics']['input_rows']=='120'
                assert owner(done['checkpoints'][-1])==stage and not list(stage.glob('.pending-*'))
                assert all(hashlib.sha256((output/n).read_bytes()).hexdigest()==h for n,h in before.items())
                physical=exact(f,output,format)
                final=max(pathlib.Path(point['location']).parent.glob('checkpoint-*.json'))
                legacy=ROOT/'test-results/lume-pre-staging';old=subprocess.run([str(legacy),'job','restore','--from',str(final)],cwd=ROOT,capture_output=True,text=True,timeout=15)
                assert old.returncode==0,(old.stdout,old.stderr)
                assert not list(stage.glob('.pending-*'))
                checks.append({'case':mode+'-'+format,'stage':str(stage),'job':done,'physical':physical['rows'],'old_reader_sha256':hashlib.sha256(legacy.read_bytes()).hexdigest(),**f.record()})
                print(mode+' '+format+' Stop/restore and exact physical output passed',flush=True)
    return checks


HOOK=r'''
#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
static int decided,after_first,stage_synced,published_synced,fired;
static int phase(const char *s){const char *p=getenv("LUME_STAGING_PHASE");return p&&strcmp(p,s)==0;}
static int suffix(const char *p,const char *s){size_t a=strlen(p),b=strlen(s);return a>=b&&strcmp(p+a-b,s)==0;}
static int second(const char *p){return suffix(p,"checkpoint-00000000000000000002.json");}
static int pending(const char *p){return strstr(p,"/.lume-staging-")&&strstr(p,"/.pending-");}
static void cut(void){if(fired)return;fired=1;const char *gate=getenv("LUME_STAGING_GATE");if(!gate)return;int fd=open(gate,O_CREAT|O_EXCL|O_WRONLY,0600);if(fd<0)return;dprintf(fd,"{\"pid\":%d,\"stage_synced\":%d,\"published_synced\":%d}\n",getpid(),stage_synced,published_synced);int(*sync)(int)=dlsym(RTLD_NEXT,"fsync");sync(fd);close(fd);while(access(gate,F_OK)==0)usleep(10000);}
int fsync(int fd){int(*real)(int)=dlsym(RTLD_NEXT,"fsync");int r=real(fd);if(r==0){char name[128],path[4096];struct stat st;snprintf(name,sizeof(name),"/proc/self/fd/%d",fd);ssize_t n=readlink(name,path,sizeof(path)-1);if(n>=0&&fstat(fd,&st)==0&&S_ISDIR(st.st_mode)){path[n]=0;if(after_first&&strstr(path,"/.lume-staging-"))stage_synced=1;const char *root=getenv("LUME_STAGING_ROOT");if(root&&strcmp(path,root)==0)published_synced=1;}}return r;}
static void before_link(const char *p){if(second(p)&&phase("before-decision"))cut();}
static void after_link(const char *p,int r){if(r)return;if(suffix(p,"checkpoint-00000000000000000001.json")){after_first=1;stage_synced=0;published_synced=0;}if(second(p)){decided=1;published_synced=0;if(phase("after-decision"))cut();}if(decided&&strstr(p,"/part-")&&phase("after-output-link"))cut();}
int link(const char *a,const char *b){int(*real)(const char*,const char*)=dlsym(RTLD_NEXT,"link");before_link(b);int r=real(a,b);after_link(b,r);return r;}
int linkat(int a,const char *p,int b,const char *q,int flags){int(*real)(int,const char*,int,const char*,int)=dlsym(RTLD_NEXT,"linkat");before_link(q);int r=real(a,p,b,q,flags);after_link(q,r);return r;}
static void before_unlink(const char *p){if(pending(p)&&phase("replay-before-unlink"))cut();}
static void after_unlink(const char *p,int r){if(r==0&&decided&&pending(p)&&phase("after-pending-unlink"))cut();}
int unlink(const char *p){int(*real)(const char*)=dlsym(RTLD_NEXT,"unlink");before_unlink(p);int r=real(p);after_unlink(p,r);return r;}
int unlinkat(int a,const char *p,int flags){int(*real)(int,const char*,int)=dlsym(RTLD_NEXT,"unlinkat");before_unlink(p);int r=real(a,p,flags);after_unlink(p,r);return r;}
'''


def wrapper(root,library,phase,gate,output):
    path=root/(phase+'-binary')
    values=['LD_PRELOAD='+str(library),'LUME_STAGING_PHASE='+phase,'LUME_STAGING_GATE='+str(gate),'LUME_STAGING_ROOT='+str(output),str(ROOT/'target/debug/lume')]
    path.write_text('#!/bin/sh\nexec env '+' '.join(shlex.quote(v) for v in values)+' "$@"\n');path.chmod(0o755)
    return path


def run_faults(root):
    source=root/'staging-cut.c';source.write_text(HOOK);library=root/'staging-cut.so'
    subprocess.run(['cc','-shared','-fPIC','-O2',str(source),'-o',str(library),'-ldl'],check=True,timeout=30)
    checks=[]
    for mode in ['whole','pipeline']:
        for phase in ['before-decision','after-decision','after-output-link','after-pending-unlink']:
            name=mode+'-'+phase;case=root/('gates-'+name);case.mkdir();output=case/'out';gate=case/'cut.gate';restore_gate=case/'restore.gate';binary=wrapper(case,library,phase,gate,output)
            with fixture(root,name,rpc_version=18,worker_binary=binary) as f, contextlib.ExitStack() as releases:
                releases.callback(gate.unlink,missing_ok=True);releases.callback(restore_gate.unlink,missing_ok=True)
                start(f,mode);job=f.submit(sql(output));inputs(f,job,8);first=saved(f,job);assert first['id']==1
                stage=owner(first);inputs(f,job,int(first['source_offset'])+8)
                # Action admission is asynchronous; the Worker pauses inside a real syscall.
                op=f.api('/jobs/'+job+'/actions',{'action':'savepoint'},202)
                boundary=gate_info(gate);assert boundary['stage_synced']==1,boundary
                server=next(s for s in f.servers if s.worker.pid==boundary['pid']);assert server.worker.poll() is None
                latest=max(pathlib.Path(first['location']).parent.glob('checkpoint-*.json'))
                payload=json.loads(json.loads(latest.read_text())['payload']);pending_before=[str(p) for p in stage.glob('.pending-*')]
                if phase=='before-decision':assert payload['id']==1 and pending_before
                else:assert payload['id']==2 and payload['prepared_sink']['kind']=='file'
                if phase=='after-output-link':assert not boundary['published_synced'] and pathlib.Path(payload['prepared_sink']['handle']['published']).exists()
                server.worker.kill();server.worker.wait(timeout=10)
                wait(lambda:f.job(job,'failed'),20)
                restore_binary=wrapper(case,library,'replay-before-unlink' if phase=='after-output-link' else 'no-cut',restore_gate,output)
                _,endpoint=f.start('start','--local','--data-dir',str(case/'restore'),'--web-address','127.0.0.1:0',binary=restore_binary)
                restored=f.api('/jobs/restore',{'location':str(latest)},202,endpoint=endpoint)['job_ids'][0]
                replay_boundary=None
                if phase=='after-output-link':
                    replay_boundary=gate_info(restore_gate);assert replay_boundary['published_synced']==1,replay_boundary;restore_gate.unlink()
                def terminal():
                    j=f.api('/jobs/'+restored,endpoint=endpoint);assert j['state']!='failed',j
                    return j if j['state']=='succeeded' else None
                done=wait(terminal,30);assert done['metrics']['input_rows']=='120' and not list(stage.glob('.pending-*'))
                if phase=='before-decision':assert int(done['checkpoint_cleanup']['unlinked_files'])>=1,done
                physical=exact(f,output,'json',endpoint=endpoint)
                checks.append({'case':name,'boundary':boundary,'replay_boundary':replay_boundary,'cut_operation':op,'pending_before':pending_before,'restored':done,'physical':physical['rows'],**f.record(allow_stopped=True)})
                print(name+' actual syscall SIGKILL and exact restore passed',flush=True)
    return checks


def run_shared(root):
    with fixture(root,'shared-root',rpc_version=18) as f:
        start(f,'whole');output=f.root/'out';a=f.submit(sql(output));inputs(f,a,8);pa=saved(f,a)
        b=f.submit(sql(output,rows=10000));inputs(f,b,8);pb=saved(f,b);inputs(f,b,int(pb['source_offset'])+8)
        sa,sb=owner(pa),owner(pb);assert sa!=sb;live_pending=list(sb.glob('.pending-*'));assert live_pending
        inputs(f,a,int(pa['source_offset'])+8);assert list(sa.glob('.pending-*'))
        legacy=output/'.pending-111-222';legacy.write_text('legacy-owned-by-no-proven-chain')
        target=f.api('/jobs/'+a)['placements'][0]['process_id'];server=next(s for s in f.servers if s.worker.pid==target);assert server.worker.poll() is None;server.worker.kill();server.worker.wait(timeout=10);wait(lambda:f.job(a,'failed'),20)
        _,endpoint=f.start('start','--local','--data-dir',str(f.root/'restore'),'--web-address','127.0.0.1:0')
        restored=f.api('/jobs/restore',{'location':pa['location']},202,endpoint=endpoint)['job_ids'][0]
        done=wait(lambda:(lambda j:j if j['state']=='succeeded' else None)(f.api('/jobs/'+restored,endpoint=endpoint)),30)
        assert int(done['checkpoint_cleanup']['unlinked_files'])>=1 and not list(sa.glob('.pending-*'))
        assert f.api('/jobs/'+b)['state']=='running' and all(p.exists() for p in live_pending) and legacy.exists()
        f.api('/jobs/'+b+'/actions',{'action':'cancel'},202);wait(lambda:f.job(b,'cancelled'),20)
        return {'case':'shared-output-root-live-sibling-and-legacy-preserved','stage_a':str(sa),'stage_b':str(sb),'restored':done,**f.record(allow_stopped=True)}


def main():
    binary=hashlib.sha256((ROOT/'target/debug/lume').read_bytes()).hexdigest()
    with tempfile.TemporaryDirectory(prefix='lume-file-staging-') as directory:
        root=pathlib.Path(directory);checks=run_basic(root)+run_faults(root)+[run_shared(root)]
    assert hashlib.sha256((ROOT/'target/debug/lume').read_bytes()).hexdigest()==binary
    result={'status':'passed','scope':'Lease-owned file Sink staging and startup orphan cleanup; shared local filesystem, no legacy-name ownership inference or whole-lineage retirement','binary_sha256':binary,'checks':checks}
    (ROOT/'test-results/file-staging-acceptance.json').write_text(json.dumps(result,indent=2)+'\n')
    print(str(len(checks))+' file staging cases passed',flush=True)

if __name__=='__main__':main()
