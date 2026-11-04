#!/usr/bin/env python3
"""Keep a browser origin stable while SIGKILL/restarting its real Coordinator."""
import http.server,json,os,pathlib,select,signal,subprocess,tempfile,threading,urllib.error,urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1];BIN=str(ROOT/'target/debug/lume')
def main(suite="durable-controls.spec.ts",flag="LUME_DURABLE_CONTROLS_BROWSER",durable=True):
    with tempfile.TemporaryDirectory(prefix='lume-durable-control-browser-') as directory:
        root=pathlib.Path(directory);processes=[];current={};lock=threading.Lock()
        def start(*args,worker=False):
            log=(root/f'process-{len(processes)}.log').open('w');process=subprocess.Popen([BIN,*args],cwd=ROOT,stdout=subprocess.PIPE,stderr=log,text=True);log.close();processes.append(process)
            assert select.select([process.stdout],[],[],20)[0],'startup timed out'
            line=process.stdout.readline().strip();prefix='Lume Worker ' if worker else 'Lume Console ';assert line.startswith(prefix),line
            return process,line[len(prefix):]
        def coordinator():
            current['process'],current['url']=start('start',*(['--durable-jobs'] if durable else []),'--worker',worker_url,'--restart-attempts','4','--restart-delay-ms','20','--web-address','127.0.0.1:0','--data-dir',str(root/'state'))
        class Front(http.server.BaseHTTPRequestHandler):
            def log_message(self,*_):pass
            def do_GET(self):self.forward()
            def do_POST(self):self.forward()
            def forward(self):
                if self.path=='/__test/restart':
                    with lock:
                        process=current['process'];process.kill();process.wait(timeout=10);coordinator()
                    raw=b'{"restarted":true}';code=200;content_type='application/json'
                else:
                    data=self.rfile.read(int(self.headers.get('Content-Length','0'))) if self.command=='POST' else None
                    headers={k:v for k,v in self.headers.items() if k.lower() in ('content-type','idempotency-key','lume-instance-id')}
                    try:
                        with urllib.request.urlopen(urllib.request.Request(current['url']+self.path,data=data,headers=headers),timeout=20) as response:
                            raw=response.read();code=response.status;content_type=response.headers.get('Content-Type','application/octet-stream')
                    except urllib.error.HTTPError as error:raw=error.read();code=error.code;content_type='application/json'
                    except (urllib.error.URLError,OSError):raw=b'{"code":"Io","message":"restart in progress"}';code=503;content_type='application/json'
                try:
                    self.send_response(code);self.send_header('Content-Type',content_type);self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw)
                except OSError:pass
        server=None
        try:
            worker,worker_url=start('worker','--rpc-address','127.0.0.1:0',worker=True);coordinator()
            server=http.server.ThreadingHTTPServer(('127.0.0.1',0),Front);threading.Thread(target=server.serve_forever,daemon=True).start()
            subprocess.run(['npm','exec','--','playwright','test',suite,'--output',str(ROOT/('test-results/'+suite.removesuffix('.spec.ts')+'-browser-artifacts'))],cwd=ROOT/'web/lume-console',env={**os.environ,'LUME_TEST_URL':f'http://127.0.0.1:{server.server_address[1]}',flag:'1'},check=True,timeout=140)
        except BaseException:
            for path in root.glob('process-*.log'):print(path.name,path.read_text())
            raise
        finally:
            for process in reversed(processes):
                if process.poll() is None:
                    process.send_signal(signal.SIGINT)
                    try:process.wait(timeout=10)
                    except subprocess.TimeoutExpired:process.kill();process.wait(timeout=5)
            if server:server.shutdown();server.server_close()
if __name__=='__main__':main()
