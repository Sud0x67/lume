#!/usr/bin/env python3
"""Validate finite Join examples locally and against the documented preview layouts."""
import collections,hashlib,json,re,subprocess,time,urllib.request
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1];BIN=ROOT/'target/debug/lume';binary=hashlib.sha256(BIN.read_bytes()).hexdigest();checks=[]
expected=collections.Counter((str(a),str(b)) for a in range(1,21) for b in range(1,21) if a%4==b%4)
for port,file in [(8091,'stream-join.sql'),(8111,'stream-join.sql'),(8101,'stream-join-batch.sql')]:
 run=subprocess.run([str(BIN),'sql','--endpoint',f'http://127.0.0.1:{port}','--file',str(ROOT/'examples'/file)],cwd=ROOT,capture_output=True,text=True,timeout=30);assert run.returncode==0,(run.stdout,run.stderr)
 job=json.loads(run.stdout)['job_ids'][0];until=time.monotonic()+40
 while True:
  with urllib.request.urlopen(f'http://127.0.0.1:{port}/api/v1/jobs/'+job,timeout=5) as r:done=json.load(r)
  assert done['state']!='failed',done
  if done['state']=='succeeded':break
  assert time.monotonic()<until;time.sleep(.05)
 assert collections.Counter(map(tuple,done['rows']))==expected
 assert done['metrics']['input_rows']=='40' and done['metrics']['output_rows']=='100'
 checks.append({'port':port,'file':file,'job':done});print(port,file,'100 exact pairs passed',flush=True)
for file in ['stream-join.sql','stream-join-batch.sql']:
 run=subprocess.run([str(BIN),'sql','--file',str(ROOT/'examples'/file)],cwd=ROOT,capture_output=True,text=True,timeout=30);assert run.returncode==0,(run.stdout,run.stderr)
 rows=[line.split('\t') for line in run.stdout.splitlines()];assert all(len(row)==3 and row[0]=='Insert' for row in rows),(run.stdout,run.stderr)
 assert collections.Counter(tuple(row[1:]) for row in rows)==expected,(run.stdout,run.stderr)
 assert 'input=40 changes=100 result_rows=100' in run.stderr,(run.stdout,run.stderr)
 checks.append({'local':True,'file':file,'stdout':run.stdout,'stderr':run.stderr});print('local',file,'100 exact pairs passed',flush=True)
assert hashlib.sha256(BIN.read_bytes()).hexdigest()==binary
(ROOT/'test-results/stream-join-cli.json').write_text(json.dumps({'status':'passed','binary_sha256':binary,'checks':checks},indent=2)+'\n')
