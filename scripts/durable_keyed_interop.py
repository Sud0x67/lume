#!/usr/bin/env python3
"""Historical real Worker32 binaries under a new durable coordinator."""
import json
from pathlib import Path
import shutil
import signal
import tempfile
from keyed_worker_acceptance import Fleet,ROOT,OUT,wait,sql,verify,sha
from durable_keyed_acceptance import coordinator,journal


OLD='b9bee7c774888e7ad39b8e1e5db6fa14cd078ac5e86e1aaf5b6f411d67d9a21a'

class MixedFleet(Fleet):
    def __init__(self,root):
        self.historical=root/'historical-lume'
        shutil.copyfile(OUT/'lume-pre-durable-keyed',self.historical);self.historical.chmod(0o700)
        assert sha(self.historical)==OLD
        super().__init__(root)
    def start(self,*args):
        binary,digest=self.binary,self.digest
        if args[0]=='worker':self.binary,self.digest=self.historical,OLD
        try:return super().start(*args)
        finally:self.binary,self.digest=binary,digest


def main():
    root=Path(tempfile.mkdtemp(prefix='durable-keyed-interop-',dir=OUT));print('interop_root',root,flush=True)
    f=MixedFleet(root)
    try:
        coor,api=coordinator(f,root/'data')
        job=api.submit(sql(root))
        done=wait(lambda:api.job(job,'succeeded'),90);verify(done);journal(root/'data',job);f.idle()
        url=api.url;f.signal(coor,signal.SIGKILL);coor.wait(timeout=10)
        coor,api=coordinator(f,root/'data',address=url.split('://',1)[1])
        history=api.job(job);assert history['state']=='succeeded' and history['rows']==done['rows']
        final=api('/jobs/restore',{'location':done['checkpoints'][-1]['location'],'parallelism':5},202)
        final_job=wait(lambda:api.job(final['job_id'],'succeeded'),60)
        assert final_job['rows']==done['rows'] and not final_job['placements']
        summary={'status':'passed','root':str(root),'binary_sha256':f.digest,'historical_worker_sha256':OLD,
                 'case':'new-durable-coordinator-with-historical-native32-workers-and-workerless-final-reconcile',
                 'done':done,'history':history,'final':final_job,'idle':f.idle()}
        (root/'summary.json').write_text(json.dumps(summary,indent=2));print('passed historical Worker32 interop',flush=True)
    finally:f.close()

if __name__=='__main__':main()
