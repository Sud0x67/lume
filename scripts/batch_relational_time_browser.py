#!/usr/bin/env python3
"""Actual Worker23 batch DAG, Console stage PIDs and terminal restore."""
import json,os,pathlib,shutil,subprocess,tempfile
from concurrent_relational_acceptance import ROOT,fixture,wait
from flink_relational_time_acceptance import sha


def main():
    binary=sha(ROOT/'target/debug/lume')
    with tempfile.TemporaryDirectory(prefix='lume-batch-time-browser-') as temp,fixture(pathlib.Path(temp),'console',workers=2,slots=1,rpc_version=23) as f:
        sql=(ROOT/'examples/relational-window-batch.sql').read_text().replace("'parallelism.default' = '1'","'parallelism.default' = '4'").replace('SELECT window_start,window_end,src','SELECT DISTINCT window_start,window_end,src')
        job=f.submit(sql);done=wait(lambda:f.job(job),50)
        assert len(done['rows'])==4 and len({s['process_id'] for s in done['relational_stages']})==2
        subprocess.run(['npm','exec','--','playwright','test','batch-relational-time.spec.ts','--output',str(ROOT/'test-results/batch-rel-time-browser-artifacts')],cwd=ROOT/'web/lume-console',env={**os.environ,'LUME_TEST_URL':f.endpoint,'LUME_BATCH_REL_TIME_JOB':job},check=True,timeout=60)
        original={path:sha(path) for path in done['output_files']}
        shutil.rmtree(f.root/'state/checkpoints'/job/'relations')
        restored_id=f.api('/jobs/restore',{'location':done['checkpoints'][-1]['location']},202)['job_ids'][0]
        restored=wait(lambda:f.job(restored_id),30)
        assert restored['rows']==done['rows'] and {path:sha(path) for path in restored['output_files']}==original
        evidence=f.record()
    assert sha(ROOT/'target/debug/lume')==binary
    (ROOT/'test-results/batch-rel-time-browser.json').write_text(json.dumps({'status':'passed','binary_sha256':binary,'job':done,'restored':restored,'worker_evidence':evidence,'screenshots':['test-results/console-batch-relational-time.png','test-results/console-batch-relational-time-mobile.png']},indent=2)+'\n')


if __name__=='__main__':main()
