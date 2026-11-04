#!/usr/bin/env python3
"""Exercise the shipped Decimal AVG example in the refreshed preview fleet."""
import hashlib,json,subprocess,time,urllib.request
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1];BIN=ROOT/'target/debug/lume'
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def main():
    binary=sha(BIN);checks=[]
    for port in [8091,8101,8111]:
        run=subprocess.run([str(BIN),'sql','--endpoint',f'http://127.0.0.1:{port}','--file',str(ROOT/'examples/decimal-avg.sql')],cwd=ROOT,capture_output=True,text=True,check=True,timeout=25);job=json.loads(run.stdout)['job_ids'][0];until=time.monotonic()+30
        while True:
            with urllib.request.urlopen(f'http://127.0.0.1:{port}/api/v1/jobs/'+job,timeout=5) as r:done=json.load(r)
            assert done['state']!='failed',done
            if done['state']=='succeeded':break
            assert time.monotonic()<until;time.sleep(.025)
        assert done['rows']==[['-0.166667','3']],done
        assert done['metrics']['input_rows']=='3'
        checks.append({'port':port,'job':done})
    run=subprocess.run([str(BIN),'sql','--file',str(ROOT/'examples/decimal-avg.sql')],cwd=ROOT,capture_output=True,text=True,check=True,timeout=25)
    assert run.stdout.splitlines()==['Insert\t-0.166667\t3'],(run.stdout,run.stderr)
    assert 'input=3 changes=1 result_rows=1' in run.stderr,(run.stdout,run.stderr)
    checks.append({'local':True,'stdout':run.stdout,'stderr':run.stderr})
    assert sha(BIN)==binary
    (ROOT/'test-results/retract-aggregate-cli.json').write_text(json.dumps({'status':'passed','binary_sha256':binary,'checks':checks},indent=2)+'\n');print('Decimal AVG example passed locally and on all three preview layouts')
if __name__=='__main__':main()
