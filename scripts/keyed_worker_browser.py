#!/usr/bin/env python3
"""Isolated real Worker32 Console fixture with rendered reconnaissance."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from keyed_worker_acceptance import Fleet, ROOT, OUT, sha

def main():
    root = Path(tempfile.mkdtemp(prefix='keyed-worker-browser-', dir=OUT))
    f = Fleet(root)
    try:
        coor, api = f.coordinator(root / 'data')
        env = {**os.environ, 'LUME_TEST_URL': api.url, 'LUME_KEYED_BROWSER': '1',
               'LUME_KEYED_EVIDENCE': str(root), 'LUME_KEYED_PIDS': json.dumps([p.pid for p in f.workers])}
        recon = """import{chromium}from'playwright';import{writeFileSync}from'node:fs';const b=await chromium.launch();try{const p=await b.newPage({viewport:{width:1440,height:1000}});await p.goto(process.env.LUME_TEST_URL);await p.getByRole('textbox',{name:'SQL 编辑器'}).waitFor();writeFileSync(process.env.LUME_KEYED_EVIDENCE+'/recon.txt',await p.locator('body').innerText());await p.screenshot({path:process.env.LUME_KEYED_EVIDENCE+'/recon.png',fullPage:true});}finally{await b.close();}"""
        subprocess.run(['node', '--input-type=module', '-e', recon], cwd=ROOT/'web/lume-console', env=env, check=True)
        (root/'ready.json').write_text(json.dumps({'url': api.url, 'pid': coor.pid, 'root': str(root)}))
        print('recon_ready', root, flush=True)
        while not (root/'proceed').exists():
            assert coor.poll() is None
            time.sleep(.1)
        with (root/'playwright.log').open('w') as log:
            subprocess.run(['npx','playwright','test','tests/keyed-worker.spec.ts','--workers=1'], cwd=ROOT/'web/lume-console', env=env, stdout=log, stderr=log, check=True)
        summary = {'status':'passed','root':str(root),'binary_sha256':f.digest,'idle':f.idle(),
                   'test_sha256':sha(ROOT/'web/lume-console/tests/keyed-worker.spec.ts')}
        (root/'summary.json').write_text(json.dumps(summary,indent=2))
        print(json.dumps(summary),flush=True)
    finally:
        f.close()

if __name__ == '__main__': main()
