#!/usr/bin/env python3
"""Actual durable Worker22 graph in Console, including narrow-screen restore."""
import json,os,pathlib,subprocess,tempfile
from concurrent_relational_acceptance import ROOT,fixture
from explain_acceptance import start
from stream_union_acceptance import BIN,sha

if __name__=='__main__':
    binary=sha(BIN)
    with tempfile.TemporaryDirectory(prefix='lume-time-browser-') as temp:
        with fixture(pathlib.Path(temp),'console',workers=3,rpc_version=22) as f:
            start(f,'durable-pipeline')
            subprocess.run(['npm','exec','--','playwright','test','relational-time.spec.ts','--output',str(ROOT/'test-results/rel-time-browser-artifacts')],cwd=ROOT/'web/lume-console',env={**os.environ,'LUME_TEST_URL':f.endpoint,'LUME_REL_TIME_BROWSER':'1'},check=True,timeout=100)
            evidence=f.record()
    assert sha(BIN)==binary
    (ROOT/'test-results/rel-time-browser.json').write_text(json.dumps({'status':'passed','binary_sha256':binary,'screenshot':'test-results/console-relational-time.png','worker_evidence':evidence},indent=2)+'\n')
