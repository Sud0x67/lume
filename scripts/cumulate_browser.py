#!/usr/bin/env python3
"""Real two-Worker CUMULATE workbench, lifecycle and integer result rendering."""
import os,pathlib,subprocess,tempfile
from concurrent_relational_acceptance import ROOT,fixture
from explain_acceptance import start
if __name__=='__main__':
 with tempfile.TemporaryDirectory(prefix='lume-cumulate-browser-') as d:
  with fixture(pathlib.Path(d),'console',rpc_version=19) as f:
   start(f,'pipeline')
   subprocess.run(['npm','exec','--','playwright','test','cumulate.spec.ts','--output',str(ROOT/'test-results/cumulate-browser-artifacts')],cwd=ROOT/'web/lume-console',env={**os.environ,'LUME_TEST_URL':f.endpoint,'LUME_CUMULATE_BROWSER':'1'},check=True,timeout=100)
   f.record()
