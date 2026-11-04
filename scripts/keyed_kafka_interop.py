#!/usr/bin/env python3
"""Old raw21-only Worker32 remains usable for files and rejects Kafka early."""
import json
from pathlib import Path
import shutil
import tempfile
from keyed_worker_acceptance import Fleet,ROOT,OUT,sql,wait,verify,request,sha
from durable_keyed_acceptance import coordinator
from keyed_kafka_acceptance import text

OLD='46e4c015b82d39a982ff7dcfa4fb4fe55bf9180788df13e5716eca49e97932d2'
class LegacyFleet(Fleet):
    def __init__(self,root):
        self.old=root/'legacy-worker';shutil.copyfile(OUT/'lume-pre-keyed-kafka',self.old);self.old.chmod(0o700);assert sha(self.old)==OLD
        super().__init__(root)
    def start(self,*args):
        current,digest=self.binary,self.digest
        if args[0]=='worker':self.binary,self.digest=self.old,OLD
        try:return super().start(*args)
        finally:self.binary,self.digest=current,digest

def main():
    root=Path(tempfile.mkdtemp(prefix='keyed-kafka-interop-',dir=OUT));print('interop_root',root,flush=True);f=LegacyFleet(root)
    try:
        _,api=coordinator(f,root/'data')
        job=api.submit(sql(root));done=wait(lambda:api.job(job,'succeeded'),90);verify(done);f.idle()
        before=[request(u+'/rpc/v32/info') for u in f.urls]
        class MissingBroker:address='127.0.0.1:1'
        session=api('/sql/sessions',{})['id']
        rejected=api('/sql/sessions/'+session+'/statements',{'sql':text(MissingBroker(),'missing_a','missing_b')},422)
        assert rejected['job_ids']==[] and rejected['code']=='UnsupportedFeature',rejected
        assert 'raw33' in rejected['message']
        after=[request(u+'/rpc/v32/info') for u in f.urls];assert before==after
        assert len(api('/jobs')['items'])==1
        report={'status':'passed','root':str(root),'binary_sha256':f.digest,'legacy_worker_sha256':OLD,'cases':['historical-raw21-file-job','kafka-rejected-before-ticket-or-input-on-legacy-pool'],'done':done,'rejection':rejected,'idle':f.idle()}
        (root/'summary.json').write_text(json.dumps(report,indent=2));print('passed legacy interop guards',flush=True)
    finally:f.close()

if __name__=='__main__':main()
