#!/usr/bin/env python3
"""Actual Worker24 graph and interactive Join state recovery in Console."""
import json,os,pathlib,subprocess,tempfile
from concurrent_relational_acceptance import ROOT,fixture
from explain_acceptance import start
from flink_relational_time_acceptance import sha
if __name__=='__main__':
    binary=sha(ROOT/'target/debug/lume')
    with tempfile.TemporaryDirectory(prefix='lume-join-browser-') as tmp,fixture(pathlib.Path(tmp),'console',workers=3,rpc_version=24) as f:
        start(f,'durable-pipeline')
        subprocess.run(['npm','exec','--','playwright','test','stream-join.spec.ts','--output',str(ROOT/'test-results/stream-join-browser-artifacts')],cwd=ROOT/'web/lume-console',env={**os.environ,'LUME_TEST_URL':f.endpoint,'LUME_STREAM_JOIN_BROWSER':'1'},check=True,timeout=100)
        evidence=f.record()
    assert sha(ROOT/'target/debug/lume')==binary
    (ROOT/'test-results/stream-join-browser.json').write_text(json.dumps({'status':'passed','binary_sha256':binary,'worker_evidence':evidence,'screenshots':['test-results/console-stream-join.png','test-results/console-stream-join-mobile.png']},indent=2)+'\n')
