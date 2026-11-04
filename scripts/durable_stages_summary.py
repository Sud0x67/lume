#!/usr/bin/env python3
"""Audit durable staged SQL evidence against one current source/build identity."""
import datetime
import json
from pathlib import Path
import re
from durable_stages_acceptance import call,journals
from worker_stages_acceptance import ROOT,OUT,request
from change_task_acceptance import sha


def main():
    binary=sha(ROOT/'target/debug/lume')
    names=['acceptance','interop','browser-acceptance','cli-acceptance','flink-acceptance','regressions']
    paths={name:OUT/f'durable-stages-{name}.json' for name in names}
    reports={name:json.loads(path.read_text()) for name,path in paths.items()}
    for name,r in reports.items():assert r['status']=='passed' and r['binary_sha256']==binary,(name,r.get('binary_sha256'),binary)
    core=reports['acceptance'];cases=core['checks']
    assert [c['case'] for c in cases]==['operations-and-sql-identity','sql-transaction','first-job','checkpoint-decision','savepoint-decision','stop-decision','stop-intent','cancel-intent','first-release','automatic-source','automatic-compute']
    assert sha(Path(core['evidence_root'])/'cut.c')==core['hook_source_sha256']
    assert sha(Path(core['evidence_root'])/'cut.so')==core['hook_library_sha256']
    artifacts={}
    for c in cases[1:9]:
        p=Path(c['gate_observed']);assert sha(p)==c['gate_sha256_at_kill'];artifacts[str(p)]=sha(p)
        observed=json.loads(p.read_text())
        assert c['coordinator_kill']['executable_sha256']==binary
        if c['case']=='sql-transaction':
            assert observed['version']==5 and not c['at_kill_genesis']
            assert any(not e['published'] and e['executions'] for e in observed['registry']['entries'])
        elif c['case']=='first-job':
            assert observed['version']==6 and not observed['job']['intents'] and not c['at_kill_genesis']
            assert len(c['done'])==2 and len(set(c['reply']['job_ids']))==2
        elif c['case']=='stop-intent':assert observed['job']['stop'] is not None and observed['job']['outcome'] is None
        elif c['case']=='cancel-intent':assert observed['job']['cancelled'] and observed['job']['outcome'] is None
        elif c['case']=='first-release':assert c['done'][0]['metrics']['input_rows']=='0' and c['done'][0]['metrics']['output_rows']=='0'
        else:
            d=json.loads(observed['payload']);assert d['profile']=='sql_change_stages'
            assert d['round']['kind']==c['case'].split('-')[0] and d['round']['epoch']>1
        if c['case'] in ['stop-decision','cancel-intent']:
            assert not c['done'][0]['placements'] and len(c['journals'][0]['job']['intents'])==5
        if c['control'] is not None:assert c['control']['state']=='succeeded'
    for c in cases[9:]:
        d=c['done'];assert d['state']=='succeeded' and d['metrics']['input_rows']=='48' and d['restart_count']>=1
        assert c['replacement_pid']!=c['killed']['pid'] and any(p['process_id']==c['replacement_pid'] for p in d['placements'])
        assert len(c['journal']['job']['restarts'][0]['previous_placements'])==5
    interop=reports['interop']['checks'];assert len(interop)==3
    assert interop[0]['old_binary_sha256']==sha(OUT/'lume-pre-durable-stages')
    for c in interop[:2]:
        assert c['rejected']['returncode']!=0
        for p,h in c['rejected']['frozen_json_sha256'].items():
            # The guard records bytes during rejection; the live Coordinator
            # may subsequently append progress. Original terminal cuts remain.
            if Path(p).name.startswith('change-stages-') and Path(p).name[14:34].isdigit():assert sha(p)==h
    missing=interop[2];assert missing['failed']['state']=='failed' and missing['failed']['error']['code']=='Validation'
    assert len(missing['journal']['job']['intents'])==5 and not missing['journal']['job']['restarts'] and sha(missing['missing'])==missing['original_sha256']
    browser=reports['browser-acceptance'];broot=Path(browser['evidence_root']);b=json.loads((broot/'browser-result.json').read_text())
    assert b['status']=='passed' and not b['page_errors'] and browser['coordinator_kill']['pid']!=browser['new_coordinator_pid']
    assert sorted(p['process_id'] for p in b['done']['placements'])==sorted(browser['worker_pids']) and b['done']['state']=='stopped'
    assert all(p['active_tasks']==0 and p['reserved_bytes']==0 for p in browser['idle'])
    assert sha(browser['log'])==browser['log_sha256'] and '1 passed' in Path(browser['log']).read_text()
    for name in ['desktop.png','mobile.png','browser-result.json','recon.txt','recon.png']:
        p=broot/name;artifacts[str(p)]=sha(p)
    cli=reports['cli-acceptance'];assert cli['done']['metrics']['input_rows']=='96' and not cli['replay']['placements']
    assert json.loads(cli['restore_stdout'])['id']==json.loads(cli['second_restore_stdout'])['id']
    flink=reports['flink-acceptance'];assert flink['flink_version']=='2.0.0' and not flink['full_sql_compatibility']
    assert len(flink['decision_checks'])==54 and len(flink['reference_checks'])==40 and len(flink['states_sha256'])==324
    for table in ['decisions_sha256','states_sha256','fixtures_sha256','jars_sha256','reports_sha256']:
        for p,h in flink[table].items():assert sha(p)==h,p
    for field in ['reference','cases','log']:assert sha(flink[field])==flink[field+'_sha256']
    runner=ROOT/'compatibility/flink-2.0-runner'
    assert sha(runner/'src/main/java/dev/lume/Reference.java')==flink['runner_source_sha256']
    assert sha(runner/'target/classes/dev/lume/Reference.class')==flink['runner_class_sha256']
    assert sha(ROOT/'scripts/durable_stages_flink.py')==flink['script_sha256']
    # Independently read all final mutable v6/v5 journals after process retirement.
    job_journals={};sql_registries={}
    for root in [Path(core['evidence_root']),Path(reports['interop']['evidence_root']),broot]:
        for path in root.rglob('durable-job.json'):
            state=path.parent.parent.parent
            r=journals(state,path.parent.name);job_journals[str(path)]=sha(path);sql_registries[r['sql_registry']]=sha(r['sql_registry'])
    reg=reports['regressions'];assert len(reg['reports'])==14
    assert {r['name'] for r in reg['reports']}=={'stages','durable-whole','controls','sql-journal','sql-sessions','network','historical','whole','native','legacy','graph','multi-source','windows','inner'}
    for r in reg['reports']:
        assert r['runner_binary_sha256']==binary and sha(r['report'])==r['report_sha256'] and sha(r['log'])==r['log_sha256']
        assert sha(OUT/r['original'])==r['historical_sha256'] and json.loads(Path(r['report']).read_text())['status']=='passed'
    assert reg['ui']['passed']==12 and reg['ui']['specialized_skipped']==43 and sha(reg['ui']['log'])==reg['ui']['log_sha256']
    rust=(OUT/'durable-stages-rust.log').read_text();count=sum(map(int,re.findall(r'test result: ok\. (\d+) passed',rust)))
    assert count==401 and 'test result: FAILED' not in rust
    for test in ['metadata_rpc_cancels_while_the_only_inflight_request_is_still_held','staged_journal_v6_persists_all_tasks_and_rejects_relabelled_topologies','staged_sql_registry_v5_fences_legacy_even_before_job_publication','staged_discovery_waits_for_global_and_task_leases_and_never_falls_back']:assert test+' ... ok' in rust
    for name in ['clippy','main-build']:assert 'Finished' in (OUT/f'durable-stages-{name}.log').read_text()
    assert not (OUT/'durable-stages-fmt.log').read_text().strip()
    assert 'Cluster modules passed' in (OUT/'durable-stages-architecture.log').read_text()
    assert 'built in' in (OUT/'durable-stages-web-build.log').read_text()
    preview_path=OUT/'durable-stages-preview-fleet.json';preview=json.loads(preview_path.read_text());assert preview['status']=='ready' and preview['binary_sha256']==binary and len(preview['processes'])==6
    for p in preview['processes']:
        proc=Path('/proc')/str(p['pid']);assert sha(proc/'exe')==binary and (proc/'stat').read_text().split()[21]==p['start_ticks']
        assert (proc/'cmdline').read_bytes().split(b'\0')[:-1]==[a.encode() for a in p['argv']]
    cluster=call(preview['url'],'/cluster');assert all(cluster['capabilities'][k] for k in ['durable_jobs','durable_controls','durable_sql'])
    workers=call(preview['url'],'/workers')['items'];assert len(workers)==5 and all(w['active_tasks']==0 and w['reserved_bytes']=='0' for w in workers)
    assert job_journals and sql_registries
    for p in [*paths.values(),preview_path]:artifacts[str(p)]=sha(p)
    for name in ['rust','fmt','architecture','clippy','main-build','web-build']:
        p=OUT/f'durable-stages-{name}.log';artifacts[str(p)]=sha(p)
    sources={str(p.relative_to(ROOT)):sha(p) for folder in ['crates','scripts','docs','examples','web/lume-console/src','web/lume-console/tests'] for p in (ROOT/folder).rglob('*') if p.is_file() and p.suffix in ['.rs','.py','.toml','.md','.sql','.tsx','.ts','.css']}
    for name in ['Cargo.toml','Cargo.lock','compatibility/features.json','docs/flink-baseline.json','web/lume-console/package.json','web/lume-console/package-lock.json','web/lume-console/playwright.config.ts']:sources[name]=sha(ROOT/name)
    assets={str(p.relative_to(ROOT)):sha(p) for p in (ROOT/'web/lume-console/dist').rglob('*') if p.is_file()}
    report={'status':'passed','scope':'supported Plan9 multiple Source/Compute jobs; persistent Coordinator/Operation/SQL identity and bounded whole-job automatic recovery; shared local filesystem','full_goal_complete':False,'accepted_at':datetime.datetime.now(datetime.timezone.utc).isoformat(),'binary_sha256':binary,'previous_binary_sha256':sha(OUT/'lume-pre-durable-stages'),'rust_tests':count,'process_management_cases':11,'historical_and_loss_guards':3,'browser_reboot_cases':1,'cli_cases':2,'global_decisions':54,'state_artifacts':324,'flink_mode_checks':40,'legacy_regression_groups':14,'legacy_console_tests':12,'native_job_journals_sha256':job_journals,'native_sql_registries_sha256':sql_registries,'artifacts_sha256':artifacts,'source_sha256':sources,'console_assets_sha256':assets,'preview_url':preview['url'],'remaining':['validation-phase dispatch retirement and delayed-admission fencing coverage','state partitioning/rescale and Hash/Broadcast exchanges','cross-machine storage and HA consensus','shared stream producers, Upsert, Kafka/external change Sinks and windows','retention/reclamation, general automatic layout routing and full SQL/P0-P7 requirements']}
    (OUT/'durable-stages-summary.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({k:report[k] for k in ['status','binary_sha256','rust_tests','process_management_cases','global_decisions','state_artifacts','flink_mode_checks','legacy_regression_groups','preview_url','full_goal_complete']}),flush=True)


if __name__=='__main__':main()
