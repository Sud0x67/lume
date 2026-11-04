#!/usr/bin/env python3
"""Bind independent Worker29 acceptance to one source/build/artifact identity."""
import datetime
import json
from pathlib import Path
import re
from worker_stages_acceptance import ROOT,OUT,request
from change_task_acceptance import sha


def main():
    binary=sha(ROOT/'target/debug/lume');driver=sha(ROOT/'target/debug/examples/staged_job')
    names=['acceptance','faults','guards','browser-acceptance','flink-acceptance','regressions']
    paths={n:OUT/f'worker-stages-{n}.json' for n in names};reports={n:json.loads(p.read_text()) for n,p in paths.items()}
    for name,r in reports.items():assert r['status']=='passed' and r['binary_sha256']==binary,(name,r.get('binary_sha256'),binary)
    assert reports['faults']['driver_sha256']==driver
    smoke=json.loads((OUT/'worker-stages-smoke.json').read_text());assert smoke['status']=='passed' and smoke['main_sha256']==binary and smoke['driver_sha256']==driver
    assert smoke['result']['input_rows']==6 and smoke['result']['output_rows']==9
    assert len(smoke['workers'])==5 and len({p['pid'] for p in smoke['workers']})==5
    api=reports['acceptance'];assert [c['case'] for c in api['checks']]==['public-stop-restore','public-final-and-replay','pre-input-resource-guard']
    live=api['checks'][0]['live'];assert len(live['placements'])==5 and len({p['process_id'] for p in live['placements']})==5
    assert [p['role'] for p in sorted(live['placements'],key=lambda p:p['task_id'])]==['source','source','compute','compute','compute']
    replay=api['checks'][1]['replay'];assert not replay['placements'] and [n['label'] for n in replay['graph']['nodes']]==['Reconcile']
    faults=reports['faults']['checks'];assert [c['case'] for c in faults]==['coordinator-genesis_decided','coordinator-decided','coordinator-committed','coordinator-reported','zero-stop-and-restore','worker-source','worker-compute','lost-release-reply']
    heartbeats=faults[0]['heartbeat_observations'];assert heartbeats[-1]['elapsed']>5.5 and all(o['active']==[1]*5 for o in heartbeats)
    assert len(faults[0]['rejections'])==7 and all(r['status']>=400 for r in faults[0]['rejections'])
    assert faults[4]['stopped']['input_rows']==0 and faults[4]['stopped']['output_rows']==0
    for f in faults[5:7]:assert f['killed_pid']!=f['replacement_pid'] and f['restored']['input_rows']==48
    lost=faults[7]['dropped'];assert lost['status']==200 and lost['reply']['epoch']==1 and faults[7]['result']['input_rows']==32
    assert len(reports['guards']['checks'])==6 and reports['guards']['checks'][-1]['case']=='real-historical-worker-not-admitted'
    browser=reports['browser-acceptance'];br=Path(browser['evidence_root']);ui=json.loads((br/'browser-result.json').read_text())
    assert ui['status']=='passed' and not ui['page_errors'] and len(ui['done']['placements'])==5
    assert sorted(p['process_id'] for p in ui['done']['placements'])==sorted(browser['worker_pids'])
    assert all(i['active_tasks']==0 and i['reserved_bytes']==0 for i in browser['idle'])
    assert sha(browser['log'])==browser['log_sha256'] and '1 passed' in Path(browser['log']).read_text()
    artifacts={str(br/n):sha(br/n) for n in ['desktop.png','mobile.png','browser-result.json','recon.txt','recon.png']}
    flink=reports['flink-acceptance'];assert flink['flink_version']=='2.0.0' and not flink['full_sql_compatibility']
    assert len(flink['reference_checks'])==40 and len(flink['decision_checks'])==93
    assert all(c['matched'] for c in flink['reference_checks']+flink['decision_checks'])
    for mapping in ['decisions_sha256','states_sha256','fixtures_sha256','jars_sha256','reports_sha256']:
        for p,h in flink[mapping].items():assert sha(p)==h,p
    for p,h in [(flink['reference'],flink['reference_sha256']),(flink['cases'],flink['cases_sha256']),(flink['log'],flink['log_sha256'])]:assert sha(p)==h
    runner=ROOT/'compatibility/flink-2.0-runner'
    assert sha(runner/'src/main/java/dev/lume/Reference.java')==flink['runner_source_sha256']
    assert sha(runner/'target/classes/dev/lume/Reference.class')==flink['runner_class_sha256']
    assert sha(ROOT/'scripts/worker_stages_flink.py')==flink['script_sha256']
    reg=reports['regressions'];assert [r['name'] for r in reg['reports']]==['network','historical','whole','native','legacy','graph','multi-source','windows','inner']
    for r in reg['reports']:
        assert r['runner_binary_sha256']==binary and sha(r['report'])==r['report_sha256'] and sha(r['log'])==r['log_sha256']
        assert sha(OUT/r['original'])==r['historical_sha256']
        script={'network':'network_changes_acceptance.py','historical':'network_changes_historical_acceptance.py','whole':'worker_changes_acceptance.py','native':'change_task_acceptance.py','legacy':'change_sql_legacy_acceptance.py','graph':'change_graph_acceptance.py','multi-source':'multi_source_network_acceptance.py','windows':'relational_time_acceptance.py','inner':'stream_join_acceptance.py'}[r['name']]
        assert sha(ROOT/'scripts'/script)==r['script_sha256']
        assert json.loads(Path(r['report']).read_text())['status']=='passed'
    assert reg['ui']['passed']==12 and reg['ui']['specialized_skipped']==43
    assert sha(reg['ui']['log'])==reg['ui']['log_sha256']
    rust=(OUT/'worker-stages-rust.log').read_text();count=sum(map(int,re.findall(r'test result: ok\. (\d+) passed',rust)))
    assert count==397 and 'test result: FAILED' not in rust
    for name in ['clippy','main-build','driver-build']:assert 'Finished' in (OUT/f'worker-stages-{name}.log').read_text()
    assert not (OUT/'worker-stages-fmt.log').read_text().strip()
    assert 'Cluster modules passed' in (OUT/'worker-stages-architecture.log').read_text()
    assert 'built in' in (OUT/'worker-stages-web-build.log').read_text()
    preview_path=OUT/'worker-stages-preview-fleet.json';preview=json.loads(preview_path.read_text());assert preview['status']=='ready' and preview['binary_sha256']==binary
    assert len(preview['processes'])==6
    for p in preview['processes']:
        proc=Path('/proc')/str(p['pid']);assert sha(proc/'exe')==binary
        assert (proc/'cmdline').read_bytes().split(b'\0')[:-1]==[a.encode() for a in p['argv']]
        assert (proc/'stat').read_text().split()[21]==p['start_ticks']
    cluster=request(preview['url']+'/api/v1/cluster');assert cluster['capabilities']['execution_layout']=='change_stages' and not cluster['capabilities']['durable_jobs']
    workers=request(preview['url']+'/api/v1/workers')['items'];assert len(workers)==5 and all(p['active_tasks']==0 and p['reserved_bytes']=='0' for p in workers)
    done=request(preview['url']+'/api/v1/jobs/'+preview['example_job_id']);assert done['state']=='succeeded' and done['metrics']['input_rows']=='96' and done['rows']==preview['example_result']['rows']
    artifacts[str(preview_path)]=sha(preview_path)
    for p in paths.values():artifacts[str(p)]=sha(p)
    artifacts[str(OUT/'worker-stages-smoke.json')]=sha(OUT/'worker-stages-smoke.json')
    for name in ['rust','fmt','architecture','clippy','main-build','driver-build','web-build']:
        p=OUT/f'worker-stages-{name}.log';artifacts[str(p)]=sha(p)
    sources={str(p.relative_to(ROOT)):sha(p) for folder in ['crates','scripts','docs','examples','web/lume-console/src','web/lume-console/tests'] for p in (ROOT/folder).rglob('*') if p.is_file() and p.suffix in ['.rs','.py','.toml','.md','.sql','.tsx','.ts','.css']}
    for name in ['Cargo.toml','Cargo.lock','compatibility/features.json','docs/flink-baseline.json','web/lume-console/package.json','web/lume-console/package-lock.json','web/lume-console/playwright.config.ts']:
        sources[name]=sha(ROOT/name)
    assets={str(p.relative_to(ROOT)):sha(p) for p in (ROOT/'web/lume-console/dist').rglob('*') if p.is_file()}
    report={'status':'passed','scope':'real independent Worker29 Source/multiple Compute tasks, native SQL/API/Console, global latest-only explicit recovery; no durable Coordinator journal or automatic job restart','full_goal_complete':False,'distributed_change_stages_enabled':True,'accepted_at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'binary_sha256':binary,'driver_sha256':driver,'previous_binary_sha256':sha(OUT/'lume-pre-worker-stages'),'rust_tests':count,'api_cases':3,'process_control_cases':8,'strong_kill_scenarios':6,'native_configuration_guards':6,'rpc_guard_rejections':7,'global_decisions':len(flink['decision_checks']),'state_artifacts':len(flink['states_sha256']),'flink_mode_checks':len(flink['reference_checks']),'legacy_regression_groups':9,'console_tests':{'specialized':1,'legacy':12,'specialized_skipped_in_legacy':43},'preview_url':preview['url'],'artifacts_sha256':artifacts,'source_sha256':sources,'console_assets_sha256':assets,'remaining':['durable Coordinator deployment/control journals and restart of this layout','state partitioning/rescale and Hash/Broadcast exchanges','shared stream producers, Upsert, Kafka/external change Sinks and windows','cross-machine state storage, long-term retention and full SQL/P0-P7 requirements']}
    (OUT/'worker-stages-summary.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({k:report[k] for k in ['status','binary_sha256','rust_tests','global_decisions','state_artifacts','flink_mode_checks','legacy_regression_groups','preview_url','full_goal_complete']}),flush=True)


if __name__=='__main__':main()
