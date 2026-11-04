#!/usr/bin/env python3
"""Actual native CLI submission and idempotent Final replay on the owned preview."""
import json
from pathlib import Path
import subprocess
import tempfile
from durable_stages_acceptance import call,job,ROOT,OUT
from worker_stages_acceptance import wait,verify,request
from change_task_acceptance import sha


def main():
    binary=sha(ROOT/'target/debug/lume');manifest=json.loads((OUT/'admission-fencing-preview-fleet.json').read_text());assert manifest['binary_sha256']==binary
    root=Path(tempfile.mkdtemp(prefix='admission-fencing-cli-',dir=OUT)).resolve();url=manifest['url'];script=ROOT/'examples/stream-change-stages.sql'
    argv=[str(ROOT/'target/debug/lume'),'sql','--endpoint',url,'--file',str(script)]
    r=subprocess.run(argv,cwd=ROOT,capture_output=True,text=True,timeout=45);assert r.returncode==0,(r.stdout,r.stderr)
    reply=json.loads(r.stdout);id=reply['job_ids'][0];done=wait(lambda:job(url,id,'succeeded'),120);verify(done)
    assert done['metrics']['input_rows']=='96' and len({p['process_id'] for p in done['placements']})==5
    point=done['checkpoints'][-1]['location'];before=[request(p['url']+'/rpc/v1/info') for p in manifest['processes'][:5]]
    origin=call(url,'/cluster')['instance_id'];args=[str(ROOT/'target/debug/lume'),'job','restore','--from',point,'--endpoint',url,'--request-key','cli-final-replay','--instance-id',origin,'--wait']
    first=subprocess.run(args,cwd=ROOT,capture_output=True,text=True,timeout=45);assert first.returncode==0,(first.stdout,first.stderr)
    receipt=json.loads(first.stdout);id=receipt.get('job_id') or receipt['job_ids'][0]
    replay=wait(lambda:job(url,id,'succeeded'),45);assert replay['rows']==done['rows'] and not replay['placements']
    again=subprocess.run(args,cwd=ROOT,capture_output=True,text=True,timeout=45);assert again.returncode==0,(again.stdout,again.stderr)
    second=json.loads(again.stdout);assert second['id']==receipt['id']
    after=[request(p['url']+'/rpc/v1/info') for p in manifest['processes'][:5]];assert before==after
    report={'status':'passed','binary_sha256':binary,'evidence_root':str(root),'endpoint':url,'argv':argv,'stdout':r.stdout,'stderr':r.stderr,'done':done,'restore_argv':args,'restore_stdout':first.stdout,'second_restore_stdout':again.stdout,'replay':replay,'idle_unchanged':after,'script_sha256':sha(script)}
    (OUT/'admission-fencing-cli-acceptance.json').write_text(json.dumps(report,indent=2)+'\n');print('native30 staged CLI and idempotent Final replay passed',flush=True)


if __name__=='__main__':main()
