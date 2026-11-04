#!/usr/bin/env python3
"""Mutate copies of genuine Broker cuts, preserving rows and envelope checksums."""
import copy
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
from keyed_worker_acceptance import ROOT, sha, request


def run(root, api, urls, location):
    folder = root/'witnesses'
    folder.mkdir()
    auditor = folder/'keyed-cut-audit'
    shutil.copyfile(ROOT/'target/debug/examples/keyed_cut_audit', auditor)
    auditor.chmod(0o700)
    envelope = json.loads(Path(location).read_text())
    actual = json.loads(envelope['payload'])
    assert actual['version'] == 2
    host = next(i for i,p in enumerate(actual['prepared'])
                if p['state'].get('stage',{}).get('source_cuts'))
    source_id = actual['prepared'][host]['state']['stage']['source_cuts'][0][0]
    source = next(i for i,p in enumerate(actual['prepared'])
                  if p['state'].get('source',{}).get('port') == source_id)
    cases = []

    def check(name, change, metadata=False, runtime=False, code=None):
        d = copy.deepcopy(actual)
        change(d)
        target = folder/name/Path(location).name
        target.parent.mkdir()
        payload = json.dumps(d,separators=(',',':'),ensure_ascii=False)
        box = dict(envelope,payload=payload,sha256=hashlib.sha256(payload.encode()).hexdigest())
        target.write_text(json.dumps(box))
        result = json.loads(subprocess.check_output([str(auditor),str(target)],text=True))
        assert result['metadata_accepted'] == metadata,(name,result)
        if metadata:
            assert result['runtime_accepted'] == runtime,(name,result)
        if code:
            before = [request(u+'/rpc/v32/info') for u in urls]
            jobs = [(j['id'],j['state'],j['restart_count']) for j in api('/jobs')['items']]
            response = api('/jobs/restore',{'location':str(target)},400 if code=='Validation' else 422)
            assert response['code'] == code,(name,response)
            assert [(j['id'],j['state'],j['restart_count']) for j in api('/jobs')['items']] == jobs
            assert [request(u+'/rpc/v32/info') for u in urls] == before
        cases.append({'case':name,'path':str(target),'sha256':sha(target),'audit':result,
                      'api_rejection':response if code else None})

    def host_state(d):return d['prepared'][host]['state']['stage']
    def raw_cut(d):return d['prepared'][source]['state']['source']['cut']
    def skew(partitions):
        assert len(partitions)>=2 and partitions[1]['next_offset']>0
        total=sum(p['next_offset'] for p in partitions)
        partitions[0]['next_offset']+=1
        partitions[1]['next_offset']-=1
        assert sum(p['next_offset'] for p in partitions)==total

    check('genuine-v2',lambda d:None,True,True)
    check('host-vector-same-total',lambda d:skew(host_state(d)['source_cuts'][0][1]['state']['kafka']['partitions']),code='Validation')
    check('source-vector-same-total',lambda d:skew(raw_cut(d)['state']['kafka']['partitions']),code='Validation')
    check('missing-host-vector',lambda d:host_state(d).pop('source_cuts'),code='Validation')
    check('duplicate-host-source',lambda d:host_state(d)['source_cuts'].append(copy.deepcopy(host_state(d)['source_cuts'][0])),code='Validation')
    check('v1-with-v2-witness',lambda d:d.update(version=1),code='Validation')

    def legacy(d):
        d['version']=1
        for p in d['prepared']:
            if 'stage' in p['state']:p['state']['stage'].pop('source_cuts',None)
    check('legacy-v1-read-only',legacy,True,False,code='UnsupportedFeature')
    report={'status':'passed','auditor_sha256':sha(auditor),'original':location,'original_sha256':sha(location),'cases':cases}
    (folder/'summary.json').write_text(json.dumps(report,indent=2))
    return report
