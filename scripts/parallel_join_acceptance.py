#!/usr/bin/env python3
"""Partitioned relational Join: actual Workers, artifacts, retries and Final."""
import collections
import decimal
import hashlib
import json
import os
import pathlib
import shutil
import signal
import subprocess
import tempfile
import threading

from concurrent_relational_acceptance import ROOT, fixture, wait


def stage(request):
    action = request['action']
    return action.get('execute', {}).get('stage') if isinstance(action, dict) else None


def normal_rows(rows):
    return collections.Counter(tuple(None if v is None else str(v) for v in row) for row in rows)


def main():
    checks = []
    legacy=pathlib.Path(os.environ.get('LUME_PRE_V13_BINARY',str(ROOT/'test-results/lume-pre-v13')))
    legacy_check={'status':'not_run','reason':'provide LUME_PRE_V13_BINARY to verify an actual historical reader'}
    with tempfile.TemporaryDirectory(prefix='lume-parallel-join-') as directory:
        root = pathlib.Path(directory)
        for mode in ('normal', 'adopt', 'corrupt', 'result_corrupt', 'restart', 'decision', 'committed'):
            injected, held, release = threading.Event(), threading.Event(), threading.Event()
            original_sources = []

            def remove_sources():
                for path in original_sources:
                    path.unlink(missing_ok=True)

            def deploy(request, f, server):
                target = 8 if mode in ('restart','result_corrupt') else 4
                if stage(request) != target or injected.is_set() or mode not in ('corrupt', 'restart','result_corrupt'):
                    return
                injected.set()
                if mode == 'restart':
                    held.set()
                    assert release.wait(20), 'Coordinator reboot did not release deployment'
                    return
                base = request['base']
                action = request['action']['execute']
                if mode=='result_corrupt':
                    parent=action['inputs'][1]
                    folder=pathlib.Path(base['checkpoint_root'])/base['job_id']/'relations'/f'stage-5-{parent["attempt"]}'
                    artifact=json.loads(json.loads((folder/'sealed.json').read_text())['payload'])
                    assert artifact['cut']['rows']>0
                    (folder/artifact['data']['table']['file']).write_bytes(b'corrupt')
                    remove_sources()
                    return
                parent = action['inputs'][0]
                folder = pathlib.Path(base['checkpoint_root']) / base['job_id'] / 'relations' / f'stage-2-{parent["attempt"]}'
                exchange = json.loads(json.loads((folder / 'sealed.json').read_text())['payload'])
                # Invalidate a sealed set and its original Source, so retry must
                # restore the original file cut rather than pick up a new file.
                (folder / exchange['data']['hash'][0]['file']).write_bytes(b'corrupt')
                source = exchange['inputs'][0]
                source_folder = folder.parent / f'stage-0-{source["attempt"]}'
                artifact = json.loads(json.loads((source_folder / 'sealed.json').read_text())['payload'])
                (source_folder / artifact['data']['table']['file']).write_bytes(b'corrupt')
                (original_sources[0].parent / 'late.jsonl').write_text('{"k":3}\n')

            def exchange(request, reply, f, server):
                target, event = (5, 'finished') if mode == 'adopt' else (9, 'decided' if mode == 'decision' else 'committed')
                if mode not in ('adopt', 'decision', 'committed') or injected.is_set() or stage(request) != target:
                    return True
                events = reply.get('receipt', reply).get('events', [])
                if not any(e['event']['type'] == event for e in events):
                    return True
                injected.set()
                server.worker.kill()
                server.worker.wait(timeout=5)
                remove_sources()
                if mode != 'adopt':
                    shutil.rmtree(pathlib.Path(request['base']['checkpoint_root']) / request['base']['job_id'] / 'relations')
                return False

            try:
                with fixture(root, mode, rpc_version=13, on_deploy=deploy, on_exchange=exchange) as f:
                    # Keep the original durable retry policy, including zero
                    # budget at decided/committed recovery cuts.
                    f.coordinator.send_signal(signal.SIGINT)
                    f.coordinator.wait(timeout=10)
                    args = ['start', '--batch-stages', '--batch-retries', '0' if mode in ('decision', 'committed') else '2']
                    for origin in f.origins:
                        args.extend(['--worker', origin])
                    args.extend(['--web-address', '127.0.0.1:0', '--data-dir', str(f.root / 'state')])
                    f.coordinator, f.endpoint = f.start(*args)
                    left, right = f.root / 'left', f.root / 'right'
                    left.mkdir()
                    right.mkdir()
                    original_sources[:] = [left / 'input.jsonl', right / 'input.jsonl']
                    original_sources[0].write_text('{"k":1}\n{"k":2}\n')
                    original_sources[1].write_text('{"k":1}\n{"k":3}\n')
                    text = f"SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';CREATE TABLE l(k INT) WITH ('connector'='filesystem','path'='{left}','format'='json');CREATE TABLE r(k INT) WITH ('connector'='filesystem','path'='{right}','format'='json');CREATE TABLE o(a INT,b INT,d DECIMAL(38,2)) WITH ('connector'='filesystem','path'='{f.root/'out'}','format'='json');INSERT INTO o SELECT l.k AS a,r.k AS b,CAST('12345678901234567890.12' AS DECIMAL(38,2)) AS d FROM l FULL JOIN r ON l.k=r.k ORDER BY a,b"
                    job = f.submit(text)
                    if mode == 'restart':
                        assert held.wait(20)
                        f.coordinator.kill()
                        f.coordinator.wait(timeout=10)
                        remove_sources()
                        release.set()
                        f.coordinator, f.endpoint = f.start(*args)
                    done = wait(lambda: f.job(job), 60)
                    stages = done['relational_stages']
                    assert [s['label'] for s in stages] == ['Input', 'Input', 'Hash Exchange', 'Hash Exchange', *['Partition Join'] * 4, 'Gather', 'Finalize'], stages
                    assert [s['partition'] for s in stages if s['label'] == 'Partition Join'] == [0, 1, 2, 3], stages
                    assert all(s['phase'] == 'completed' for s in stages), stages
                    expected = normal_rows([[1, 1, '12345678901234567890.12'], [2, None, '12345678901234567890.12'], [None, 3, '12345678901234567890.12']])
                    assert normal_rows(done['rows']) == expected, done
                    assert done['metrics']['input_rows'] == '4' and done['metrics']['output_rows'] == '3', done
                    assert len(done['output_files']) == 1
                    lines = [json.loads(line, parse_float=decimal.Decimal) for line in pathlib.Path(done['output_files'][0]).read_text().splitlines()]
                    assert normal_rows([[r['a'], r['b'], r['d']] for r in lines]) == expected, lines
                    counts = {i:len({r['deployment']['base']['attempt_id'] for r in f.requests if stage(r['deployment']) == i}) for i in range(10)}
                    assert counts[1] == 1, counts
                    if mode == 'corrupt':
                        assert counts[0] == counts[2] == 2 and counts[3] == 1 and done['batch_recovery']['retries'] == 1, (counts, done)
                    else:
                        assert counts[0] == counts[2] == counts[3] == 1, counts
                    if mode == 'adopt':
                        assert injected.is_set() and counts[5] == 1 and done['batch_recovery']['retries'] == 1, (counts, done)
                    if mode=='result_corrupt':
                        assert counts[5]==2 and all(counts[i]==1 for i in (0,1,2,3,4,6,7)) and done['batch_recovery']['retries']==1,(counts,done)
                    if mode in ('decision', 'committed'):
                        assert injected.is_set() and done['batch_recovery']['retries'] == 0, done
                    if mode == 'restart':
                        assert done['batch_recovery']['coordinator_recoveries'] == 1, done
                    if mode == 'normal':
                        assert len({s['process_id'] for s in stages}) == 2, stages
                        env = {**os.environ, 'LUME_TEST_URL':f.endpoint, 'LUME_PARALLEL_JOIN_JOB':job}
                        subprocess.run(['npm', 'exec', '--', 'playwright', 'test', 'parallel-join.spec.ts', '--output', str(root/'browser')], cwd=ROOT/'web/lume-console', env=env, check=True, timeout=60)
                        f.coordinator.send_signal(signal.SIGINT)
                        f.coordinator.wait(timeout=10)
                        if legacy.is_file():
                            journal=json.loads((f.root/'state/checkpoints'/job/'batch-graph.json').read_text())
                            assert journal['version']==6 and hashlib.sha256(journal['payload'].encode()).hexdigest()==journal['sha256']
                            assert json.loads(journal['payload'])['config']['parallelism']==4
                            old = subprocess.run([str(legacy), *args], cwd=ROOT, capture_output=True, text=True, timeout=15)
                            assert old.returncode != 0 and 'unknown batch journal version' in old.stderr, (old.stdout, old.stderr)
                            legacy_check={'status':'passed','binary_sha256':hashlib.sha256(legacy.read_bytes()).hexdigest(),'returncode':old.returncode,'stdout':old.stdout,'stderr':old.stderr,'graph':journal}
                            (ROOT/'test-results/parallel-join-legacy-reader.json').write_text(json.dumps(legacy_check,indent=2)+'\n')
                        f.coordinator, f.endpoint = f.start(*args)
                        history = f.job(job)
                        assert history and history['relational_stages'] == stages and history['rows'] == done['rows'], history
                        remove_sources()
                        shutil.rmtree(f.root/'state/checkpoints'/job/'relations')
                        replay_id = f.api('/jobs/restore', {'location':done['checkpoints'][-1]['location']}, 202)['job_ids'][0]
                        replay = wait(lambda:f.job(replay_id))
                        assert replay['rows'] == done['rows'] and replay['output_files'] == done['output_files'], replay
                        assert [n['label'] for n in replay['graph']['nodes']] == ['Finalize'], replay
                    record=f.record(allow_stopped=mode in ('adopt','decision','committed'))
                    assert len(record['stopped_workers'])==(1 if mode in ('adopt','decision','committed') else 0),record['stopped_workers']
                    checks.append({'case':mode, 'done':done, 'stage_attempt_counts':counts, **record})
                    print(mode + ' partitioned Join passed', flush=True)
            finally:
                release.set()
        with fixture(root,'one_slot',workers=1,slots=1,memory=16*1024*1024,rpc_version=13) as f:
            job=f.submit("SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';SET 'lume.memory.limit'='4194304';SELECT COUNT(*) FROM (VALUES (1),(2)) AS a(k) FULL JOIN (VALUES (1),(3)) AS b(k) ON a.k=b.k")
            done=wait(lambda:f.job(job));assert done['rows']==[['3']] and done['metrics']['input_rows']=='4',done
            assert len(done['relational_stages'])==10 and len({s['process_id'] for s in done['relational_stages']})==1,done
            cli=subprocess.run([str(ROOT/'target/debug/lume'),'sql','--endpoint',f.endpoint,'--file',str(ROOT/'examples/parallel-join.sql')],cwd=ROOT,capture_output=True,text=True,timeout=20)
            assert cli.returncode==0,(cli.stdout,cli.stderr)
            documented=wait(lambda:f.job(json.loads(cli.stdout)['job_ids'][0]))
            assert normal_rows(documented['rows'])==normal_rows([[1,1],[1,1],[2,None],[None,3],[None,None],[None,None]]),documented
            assert documented['metrics']['input_rows']=='7' and len(documented['relational_stages'])==10,documented
            checks.append({'case':'p4_one_slot_4mib_task','done':done,'documented_cli_job':documented,**f.record()})
            print('four partitions reuse one 16 MiB Worker slot with 4 MiB tasks',flush=True)
        with fixture(root,'live_parallel_cancel',slots=2,rpc_version=13) as f:
            paths=[f.root/'left.jsonl',f.root/'right.jsonl']
            data=''.join(json.dumps({'k':i%16})+'\n' for i in range(12000))
            for path in paths:path.write_text(data)
            text="SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';"
            for name,path in zip(('l','r'),paths):text+=f"CREATE TABLE {name}(k BIGINT) WITH ('connector'='filesystem','path'='{path}','format'='json');"
            job=f.submit(text+'SELECT COUNT(*) FROM l JOIN r ON l.k=r.k')

            def parallel():
                current=f.api('/jobs/'+job);assert current['state']!='failed',current
                running=[s for s in current.get('relational_stages') or [] if s['label']=='Partition Join' and s['phase']=='running']
                return current if len(running)==4 else None

            active=wait(parallel);workers=f.workers();assert sum(w['active_tasks'] for w in workers)==4,workers
            f.api('/jobs/'+job+'/actions',{'action':'cancel'},202)
            done=wait(lambda:f.job(job,'cancelled'),20);assert done['rows']==done['checkpoints']==[],done
            record=f.record();assert {e['stage'] for e in record['events'] if e['kind']=='cancel'}>={4,5,6,7},record
            checks.append({'case':'four_real_join_tasks_and_cancel','running':active,'active_workers':workers,'done':done,**record})
            print('four actual Join tasks run together on two Workers and all cancel',flush=True)
        with fixture(root,'spill',slots=2,rpc_version=13) as f:
            paths=[f.root/'left.jsonl',f.root/'right.jsonl'];blob='x'*128
            data=''.join(json.dumps({'k':i,'payload':blob})+'\n' for i in range(65536))
            for path in paths:path.write_text(data)
            text="SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';SET 'lume.memory.limit'='4194304';"
            for name,path in zip(('l','r'),paths):text+=f"CREATE TABLE {name}(k BIGINT,payload STRING) WITH ('connector'='filesystem','path'='{path}','format'='json');"
            job=f.submit(text+'SELECT l.k AS k,l.payload AS lp,r.payload AS rp FROM l JOIN r ON l.k=r.k ORDER BY k LIMIT 10')
            done=wait(lambda:f.job(job),90)
            assert done['rows']==[[str(i),blob,blob] for i in range(10)] and done['metrics']['input_rows']=='131072',done
            assert len(done['joins'])==4 and any(int(j['spill_bytes'])>0 for j in done['joins']),done['joins']
            checks.append({'case':'external_partition_join_and_global_limit','done':done,**f.record()})
            print('65536 rows per side spill inside partition tasks, preserve global order/limit',flush=True)
        with fixture(root,'old_capability',workers=1,rpc_version=13,worker_binary=legacy if legacy.is_file() else None,hide_v13=not legacy.is_file()) as f:
            session=f.api('/sql/sessions',{})['id']
            rejected=f.api('/sql/sessions/'+session+'/statements',{'sql':"SET 'execution.runtime-mode'='batch';SET 'parallelism.default'='4';SELECT a.k FROM (VALUES (1)) AS a(k) JOIN (VALUES (1)) AS b(k) ON a.k=b.k"},422)
            assert rejected['job_ids']==[] and rejected.get('error',rejected)['code']=='UnsupportedFeature',rejected
            assert f.api('/jobs')['items']==[] and f.workers()[0]['admitted_tasks']==0
            checks.append({'case':'missing_v13_rejected_before_admission','implementation':'actual_pre_v13_worker' if legacy.is_file() else 'capability_filter','rejected':rejected,**f.record()})
            print('missing v13 capability is rejected before Job/task admission',flush=True)
    report = {'status':'passed', 'scope':'p4 Hash Exchange / partition Join / Gather / one Finalize', 'checks':checks, 'legacy_reader':legacy_check}
    (ROOT/'test-results/parallel-join-acceptance.json').write_text(json.dumps(report, ensure_ascii=False, indent=2)+'\n')
    print(f'{len(checks)} partitioned Join process/fault scenarios passed', flush=True)


if __name__ == '__main__':
    main()
