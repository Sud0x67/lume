#!/usr/bin/env python3
"""Run current regressions while retaining previously accepted report artifacts."""
import hashlib,json,os,subprocess
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1];OUT=ROOT/'test-results'
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def main():
    binary=sha(ROOT/'target/debug/lume');results=[]
    steps=[('join','retract_join_kernel_acceptance.py','retract-join-kernel-acceptance.json',{'LUME_RETRACT_JOIN_REUSE_REFERENCE':'1'}),('aggregate','retract_aggregate_acceptance.py','retract-aggregate-acceptance.json',{'LUME_RETRACT_AGGREGATE_REUSE_REFERENCE':'1'}),('sql','retract_aggregate_sql_acceptance.py','retract-aggregate-sql-acceptance.json',{}),('inner','stream_join_acceptance.py','stream-join-acceptance.json',{})]
    for name,script,original,env in steps:
        path=OUT/original;previous=path.read_bytes()
        try:
            with (OUT/f'change-graph-{name}-regression.log').open('w') as log:subprocess.run(['python3',str(ROOT/'scripts'/script)],cwd=ROOT,env={**os.environ,**env},stdout=log,stderr=log,check=True,timeout=300)
            report=json.loads(path.read_text());assert report['status']=='passed'
            assert report.get('binary_sha256',report.get('main_binary_sha256'))==binary
            dest=OUT/f'change-graph-{name}-regression.json';dest.write_bytes(path.read_bytes());results.append({'name':name,'report_sha256':sha(dest)})
        finally:path.write_bytes(previous)
        print(name,'regression passed',flush=True)
    assert sha(ROOT/'target/debug/lume')==binary
    (OUT/'change-graph-regressions.json').write_text(json.dumps({'status':'passed','binary_sha256':binary,'reports':results},indent=2)+'\n')
if __name__=='__main__':main()
