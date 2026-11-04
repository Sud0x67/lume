#!/usr/bin/env python3
"""Retain the actual legacy29 late-admission race; all processes are owned."""
import http.server,json,threading,urllib.request,urllib.error,tempfile,select,subprocess
from pathlib import Path
from worker_stages_acceptance import Fleet,Api,request,sql,wait,ROOT,OUT
from durable_stages_acceptance import owned_kill
from change_task_acceptance import sha

OLD=OUT/'lume-pre-admission-fencing'


class LegacyFleet(Fleet):
 def __init__(self,*args,**kwargs):
  super().__init__(*args,**kwargs);self.main_sha=sha(OLD)
 def start(self,*args):
  index=len(self.processes);log=(self.root/f'process-{index}.log').open('w');self.logs.append(log)
  argv=[str(OLD),*args];p=subprocess.Popen(argv,cwd=ROOT,stdout=subprocess.PIPE,stderr=log,text=True);self.processes.append(p)
  assert select.select([p.stdout],[],[],20)[0],('startup',argv,p.poll())
  line=p.stdout.readline().strip();prefix='Lume Worker ' if args[0]=='worker' else 'Lume Console '
  assert line.startswith(prefix),line
  assert sha(Path('/proc')/str(p.pid)/'exe')==sha(OLD)
  url=line[len(prefix):]
  (self.root/f'process-{index}.json').write_text(json.dumps({'pid':p.pid,'argv':argv,'url':url,'binary_sha256':sha(OLD)}))
  return p,url
 def coordinator(self,root):
  return self.start('start','--change-stages','--data-dir',str(root),'--web-address','127.0.0.1:0',*[v for url in self.urls for v in ['--worker',url]])


def main():
 root=Path(tempfile.mkdtemp(prefix='admission-race-',dir=OUT)).resolve();f=LegacyFleet(root/'fleet',workers=1,slots=8);held=threading.Event();release=threading.Event();forwarded=threading.Event();state={}
 class Proxy(http.server.BaseHTTPRequestHandler):
  def log_message(self,*args):pass
  def do_GET(self):self.forward()
  def do_POST(self):self.forward()
  def forward(self):
   data=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None
   if self.path=='/rpc/v29/tasks/deploy':
    state['deployment']=json.loads(data);held.set();assert release.wait(30)
   try:
    with urllib.request.urlopen(urllib.request.Request(upstream+self.path,data=data,headers={'Content-Type':'application/json'}),timeout=30) as r:code,body,kind=r.status,r.read(),r.headers.get('Content-Type','application/json')
   except urllib.error.HTTPError as e:code,body,kind=e.code,e.read(),'application/json'
   if self.path=='/rpc/v29/tasks/deploy':state['late_status']=code;state['late_reply']=json.loads(body);forwarded.set()
   try:self.send_response(code);self.send_header('Content-Type',kind);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
   except OSError:pass
 upstream=f.urls[0];server=http.server.ThreadingHTTPServer(('127.0.0.1',0),Proxy);server.daemon_threads=True;thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
 try:
  f.urls=[f'http://127.0.0.1:{server.server_port}'];coor,url=f.coordinator(root/'coordinator');api=Api(url);id=api.submit(sql(16,8));assert held.wait(15)
  d=state['deployment'];p=d['placement']['participants'][d['task_id']];identity={'worker_instance':p['worker_instance'],'coordinator_id':d['placement']['coordinator_id']}
  state['retirement']=request(upstream+f"/rpc/v6/tasks/{p['attempt_id']}/retire",identity,404)
  state['coordinator_kill']=owned_kill(coor,f.main_sha);release.set();assert forwarded.wait(15)
  assert state['late_status']==200,state
  files=wait(lambda:list(Path(d['directory']).rglob('source-genesis/**/genesis.json')) or list(Path(d['directory']).rglob('source-genesis/**/*.json')),15)
  state['post_retirement_info']=request(upstream+'/rpc/v1/info');assert state['post_retirement_info']['active_tasks']==1
  state['source_files']={str(p):sha(p) for p in files};state['job']=id
  wait(lambda:request(upstream+f"/rpc/v6/tasks/{p['attempt_id']}/retire",identity)['done'])
  report={'status':'reproduced','scope':'legacy29 delayed deployment accepted and Source pinned after unknown-task retirement','binary_sha256':f.main_sha,'evidence_root':str(root),**state}
  result=json.dumps(report,indent=2)+'\n';(root/'report.json').write_text(result)
  canonical=OUT/'admission-fencing-legacy-race.json'
  if not canonical.exists():canonical.write_text(result)
  print('legacy29 late admission after retirement reproduced',root/'report.json',flush=True)
 finally:
  release.set();server.shutdown();server.server_close();thread.join(timeout=10);f.close()


if __name__=='__main__':main()
