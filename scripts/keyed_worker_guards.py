#!/usr/bin/env python3
"""Real Worker32 zero-input Stop, preflight, and native admission fencing."""
import json
from pathlib import Path
import tempfile
from keyed_worker_acceptance import Fleet, Api, OUT, request, sql, wait, verify


def main():
    root = Path(tempfile.mkdtemp(prefix='keyed-worker-guards-', dir=OUT))
    print('guards_root',root,flush=True)
    f = Fleet(root)
    checks = []
    try:
        _, api = f.coordinator(root/'data')
        job = api.submit(sql(root,generated=True))
        stop = api.snapshot(job,'stop')
        stopped = wait(lambda:api.job(job,'stopped'),90)
        d = verify(stopped,True)
        assert int(stopped['metrics']['input_rows']) == 0
        assert all(p['state']['source']['cut']['delivered'] == 0 for p in d['prepared'] if 'source' in p['state'])
        assert d['round']['kind'] == 'stop' and d['round']['epoch'] == 2
        checks.append({'case':'public-zero-input-stop','job':stopped,'operation':stop})
        f.idle()
        for p in [0,9]:
            reply=api('/jobs/restore',{'location':'/missing/point','parallelism':p},400)
            assert 'key groups' in reply['message']
        assert len(api('/jobs')['items']) == 1
        checks.append({'case':'invalid-rescale-before-state-access'})

        _, single = f.start('start','--keyed-stages','--key-groups','8','--data-dir',str(root/'single'),
                            '--web-address','127.0.0.1:0','--worker',f.urls[0])
        constrained = Api(single)
        text=sql(root).replace(str(root/'a.json'),'/missing/keyed-preflight-a.json').replace(str(root/'b.json'),'/missing/keyed-preflight-b.json')
        job=constrained.submit(text)
        failed=wait(lambda:constrained.job(job,'failed'))
        assert failed['error']['code']=='ResourceExhausted',failed
        assert not failed['checkpoints'] and not failed['placements']
        assert all(request(u+'/rpc/v32/info')['tickets']==0 for u in f.urls)
        checks.append({'case':'complete-pool-preflight-before-opening-missing-input','job':failed,'idle':f.idle()})

        worker=f.urls[0]
        info=request(worker+'/rpc/v32/info')
        identity={'worker_instance':info['worker']['instance_id'],'coordinator_id':'native32-guard'}
        prepare={'version':32,'identity':identity,'request_id':'probe','job_id':'guard','task_id':0,'spec_sha256':'0'*64}
        request(worker+'/rpc/v30/tasks/prepare',prepare,400)
        request(worker+'/rpc/v32/tasks/prepare',{**prepare,'version':30},400)
        ticket=request(worker+'/rpc/v32/tasks/prepare',prepare)
        assert ticket['version']==32 and ticket['attempt_id'].startswith('a32-')
        retired=request(worker+'/rpc/v32/tasks/'+ticket['attempt_id']+'/retire',identity)
        assert retired=={'version':32,'fenced':True,'done':True,'validating':False}
        again=request(worker+'/rpc/v32/tasks/prepare',prepare)
        assert again['attempt_id']!=ticket['attempt_id']
        request(worker+'/rpc/v32/tasks/'+again['attempt_id']+'/retire',identity)
        assert request(worker+'/rpc/v32/info')['tickets']==0
        checks.append({'case':'native-version-fencing-and-nonreusable-retired-ticket','ticket':ticket,'replacement':again})
        summary={'status':'passed','root':str(root),'binary_sha256':f.digest,'checks':checks,'idle':f.idle()}
        (root/'summary.json').write_text(json.dumps(summary,indent=2))
        print('passed guards',len(checks),flush=True)
    finally:
        (root/'checks.json').write_text(json.dumps(checks,indent=2))
        f.close()

if __name__=='__main__': main()
