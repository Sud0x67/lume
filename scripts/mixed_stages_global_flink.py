#!/usr/bin/env python3
"""Check new release-receipt cuts against the retained fixed Flink oracle."""
import collections
import json
from pathlib import Path
from global_change_stages_acceptance import ROOT, OUT, sha
from flink_expression_acceptance import normalized_row


def main():
    accepted=json.loads((OUT/'mixed-stages-global-acceptance.json').read_text());assert accepted['status']=='passed'
    baseline=json.loads((OUT/'global-change-stages-flink-acceptance.json').read_text());assert baseline['status']=='passed'
    for key in ['reference','cases','log']:assert sha(baseline[key])==baseline[key+'_sha256']
    for p,h in baseline['fixture_sha256'].items():assert sha(p)==h
    for p,h in baseline['jars_sha256'].items():assert sha(p)==h
    runner=ROOT/'compatibility/flink-2.0-runner'
    assert sha(runner/'src/main/java/dev/lume/Reference.java')==baseline['runner_source_sha256']
    assert sha(runner/'target/classes/dev/lume/Reference.class')==baseline['runner_class_sha256']
    reference=json.loads(Path(baseline['reference']).read_text());assert reference['flink_version']=='2.0.0'
    expected={(r['mode'],r['id']):r for r in reference['results']};assert len(expected)==6
    fixtures={Path(p).name:h for p,h in baseline['fixture_sha256'].items()}
    old_global=json.loads((OUT/'global-change-stages-acceptance.json').read_text())
    old=json.loads(json.loads(Path(next(iter(old_global['decisions_sha256']))).read_text())['payload'])
    checks=[]
    for path,h in accepted['decisions_sha256'].items():
        assert sha(path)==h
        d=json.loads(json.loads(Path(path).read_text())['payload'])
        assert d['spec']['submission']['sql']==old['spec']['submission']['sql']
        for source,name in zip(d['sources'],['a','b'],strict=True):
            assert len(source['cut']['state']['files'])==1
            f=source['cut']['state']['files'][0];assert f['sha256']==sha(f['path'])==fixtures[f'{name}.json']
        prefix=sum(s['cut']['state']['offset'] for s in d['sources'])
        assert prefix in [0,3,5]
        output=d['stages'][-1]['output'];actual=collections.Counter()
        for f in output['files']:
            assert sha(f['path'])==f['sha256']
            for line in Path(f['path']).read_text().splitlines():
                r=json.loads(line);row=tuple(None if v=='Null' else str(v['Int']) for v in r['values']);actual[row]+=1 if r['op']in['+I','+U']else -1
        schema=d['spec']['submission']['plan']['kernel']['output_schema'];assert all(f['data_type']=='Int64' for f in schema)
        for mode in ['streaming','batch']:
            want=expected[mode,f'global-{prefix}'];assert want['accepted']
            assert [(f['name'],f['nullable']) for f in schema]==[(f['name'],f['nullable']) for f in want['schema']]
            assert all(f['type']=='BIGINT' for f in want['schema'])
            rows=collections.Counter()
            for r in want['rows']:rows[normalized_row(r['values'],['BIGINT']*3)]+=1 if r['kind'].startswith('+')else -1
            assert +rows==+actual
            checks.append({'decision':path,'mode':mode,'prefix':prefix,'matched':True})
    assert len(checks)==52
    report={'status':'passed','flink_version':'2.0.0','reused_reference':True,'reference':baseline['reference'],'reference_sha256':baseline['reference_sha256'],
            'reference_report':str(OUT/'global-change-stages-flink-acceptance.json'),'reference_report_sha256':sha(OUT/'global-change-stages-flink-acceptance.json'),
            'checks':checks,'decision_mode_checks':len(checks),'source_sha256':sha(Path(__file__))}
    (OUT/'mixed-stages-global-flink-acceptance.json').write_text(json.dumps(report,indent=2)+'\n')
    print('Current release-receipt cuts match retained Flink:',len(checks),'decision/mode checks',flush=True)


if __name__=='__main__':main()
