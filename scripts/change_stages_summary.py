#!/usr/bin/env python3
"""Audit staged component evidence; never label it a deployed SQL runtime."""
import collections
import datetime
import json
import re
from pathlib import Path
from change_task_acceptance import sha
from flink_expression_acceptance import normalized_type, normalized_row
from change_stages_flink_acceptance import audit_flows

ROOT=Path(__file__).resolve().parents[1]
OUT=ROOT/'test-results'


def main():
    binary=sha(ROOT/'target/debug/lume')
    flink_path=OUT/'change-stages-flink-acceptance.json'
    flink=json.loads(flink_path.read_text())
    assert flink['status']=='passed' and flink['main_binary_sha256']==binary
    assert flink['driver_sha256']==sha(ROOT/'target/debug/examples/change_stages_oracle')
    assert flink['flink_prefixes']==162 and flink['cross_backend_restored_prefixes']==324 and len(flink['checks'])==324
    proof=flink['reference_provenance'];runner=ROOT/'compatibility/flink-2.0-runner'
    for key,path in [('source_sha256',ROOT/'compatibility/change-graph-cases.json'),('runner_source_sha256',runner/'src/main/java/dev/lume/Reference.java'),('runner_class_sha256',runner/'target/classes/dev/lume/Reference.class'),('reference_sha256',OUT/'change-graph-oracle/reference.json')]:assert sha(path)==proof[key]
    for path,h in proof['jars_sha256'].items():assert sha(path)==h
    for path,h in proof['fixtures_sha256'].items():assert sha(path)==h
    reference=json.loads((OUT/'change-graph-oracle/reference.json').read_text());assert reference['flink_version']=='2.0.0'
    expected={c['id']:c for c in reference['results']}
    cases=json.loads((ROOT/'compatibility/change-graph-cases.json').read_text())
    audit_flows(cases,flink['checks'])
    states={};programs=0;edge_prefixes=0
    evidence=Path(flink['evidence_root']).resolve()
    for c in flink['checks']:
        want=expected[c['id']+'-'+str(c['prefix'])];assert want['accepted']
        types=[normalized_type(f['type']) for f in c['schema']]
        assert types==[normalized_type(f['type']) for f in want['schema']]
        assert [(f['name'],f['nullable']) for f in c['schema']]==[(f['name'],f['nullable']) for f in want['schema']]
        rows=collections.Counter()
        for r in want['rows']:rows[normalized_row(r['values'],types)]+=1 if r['kind'].startswith('+') else -1
        assert collections.Counter(normalized_row(r,types) for r in c['rows'])==+rows
        assert c['snapshot']['version']==1 and len(c['snapshot']['stages'])==len(c['layout']['stages'])
        if len(c['layout']['stages'])>1:edge_prefixes+=1
        for layout,snapshot in zip(c['layout']['stages'],c['snapshot']['stages'],strict=True):
            programs+=1;assert snapshot['version']==2 and snapshot['flows'] is not None
            assert snapshot['flows']['output']['count']==snapshot['emitted']
            for source,port in zip(layout['inputs'],snapshot['ports'],strict=True):
                assert port['sequence']==port['tally']['added']+port['tally']['removed']
            for i,source in enumerate(layout['inputs']):
                if 'stage' in source:
                    upstream=c['snapshot']['stages'][source['stage']]
                    assert upstream['flows']['output']==snapshot['flows']['inputs'][i]
                    assert upstream['outputs'][c['layout']['stages'][source['stage']]['root']]==snapshot['ports'][i]['tally']
            refs=[snapshot['ledger']]+[next(iter(s.values()))['state'] for s in snapshot['operators'].values()]
            for ref in refs:
                path=Path(ref['path']).resolve();assert path.is_relative_to(evidence) and path.stat().st_size==ref['bytes'] and sha(path)==ref['sha256'];states[str(path)]=ref['sha256']
    assert edge_prefixes>0
    regression_path=OUT/'change-stages-regressions.json';reg=json.loads(regression_path.read_text())
    assert reg['status']=='passed' and reg['binary_sha256']==binary
    assert [r['name'] for r in reg['reports']]==['network','historical','whole','native','legacy','graph','multi-source','windows','inner']
    for r in reg['reports']:
        assert r['runner_binary_sha256']==binary and sha(r['report'])==r['report_sha256'] and sha(r['log'])==r['log_sha256']
        assert sha(OUT/r['original'])==r['historical_sha256']
    assert reg['ui']['passed']==12 and reg['ui']['specialized_skipped']==42
    rust=(OUT/'change-stages-rust.log').read_text();count=sum(map(int,re.findall(r'test result: ok\. (\d+) passed',rust)))
    assert count==379 and 'test result: FAILED' not in rust
    for name in ['tcp_compute_changes_hold_ready_and_barrier_and_replay_without_duplicate_delivery','stage_cut_rejects_equal_multisets_with_different_ordered_wire_histories','wire_history_preserves_opcode_and_signed_zero_beyond_sql_balances','a_filtered_transition_can_close_without_another_change_row','non_reflexive_source_literals_do_not_panic_source_group_validation']:
        assert name+' ... ok' in rust
    for name in ['clippy','main-build','examples-build']:assert 'Finished' in (OUT/f'change-stages-{name}.log').read_text()
    assert 'Cluster modules passed' in (OUT/'change-stages-architecture.log').read_text()
    sources={str(p.relative_to(ROOT)):sha(p) for folder in ['crates','scripts'] for p in (ROOT/folder).rglob('*') if p.is_file() and p.suffix in ['.rs','.py','.toml']}
    report={'status':'passed','scope':'connector-free staged programs and protocol28 transport components; no new SQL deployment admission',
        'full_goal_complete':False,'distributed_change_stages_enabled':False,'accepted_at':datetime.datetime.now(datetime.timezone.utc).isoformat(),
        'binary_sha256':binary,'previous_binary_sha256':sha(OUT/'lume-pre-change-stages'),'rust_tests':count,'flink_prefixes':162,'cross_backend_prefixes':324,
        'program_cuts':programs,'state_artifacts':states,'reports':{str(flink_path):sha(flink_path),str(regression_path):sha(regression_path)},'source_sha256':sources,
        'remaining':['Worker task admission and mixed raw/RowOp input drivers','global durable decisions and source/sink cuts','SQL lifecycle, recovery/control journals and Console for the new layout','state partitioning and other P0–P7 requirements']}
    (OUT/'change-stages-summary.json').write_text(json.dumps(report,indent=2)+'\n')
    print(f'{count} Rust, 162 Flink prefixes, 324 restored prefixes, {programs} program cuts, {len(states)} retained state artifacts audited; SQL stage deployment remains disabled')


if __name__=='__main__':main()
