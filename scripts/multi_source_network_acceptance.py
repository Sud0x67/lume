#!/usr/bin/env python3
"""Actual v21 Source processes, global barriers and versioned durable recovery."""
import collections
import contextlib
import hashlib
import json
import pathlib
import signal
import subprocess
import tempfile
import threading
import time
import urllib.parse

from concurrent_relational_acceptance import ROOT, fixture, wait
from explain_acceptance import start, call
from disposal_acceptance import saved, rpc
from stream_union_acceptance import (
    BIN, sql, inputs, physical, payload, hashes, sha, stop_coordinator,
)

OLD = ROOT / 'test-results/lume-pre-multi-source'


def topology(job):
    placements = sorted(job['placements'], key=lambda p: p['task_id'])
    assert [p['task_id'] for p in placements] == [0, 1, 2], placements
    assert [p['role'] for p in placements] == ['source', 'source', 'compute'], placements
    assert len({p['process_id'] for p in placements}) == 3, placements
    assert job['checkpoint_scope'] == 'multi_source_aligned', job
    exchanges = [n for n in job['graph']['nodes'] if n['label'] == 'Arrow Exchange']
    assert len(exchanges) == 2, job['graph']
    return placements


def malformed_deployments(f):
    checks = []
    before = [w['admitted_tasks'] for w in f.workers()]
    for role in ['source', 'compute']:
        request = next(r['deployment'] for r in f.requests if r['deployment']['stage']['role'] == role)
        server = next(s for s, info in zip(f.servers, f.workers()) if info['instance_id'] == request['base']['worker_instance'])
        variants = [
            ('version', lambda p: p.__setitem__('version', 20), 400),
            ('foreign-worker', lambda p: p['base'].__setitem__('worker_instance', 'foreign-worker'), 409),
            ('plan-version', lambda p: p['base']['plan'].__setitem__('wire_version', 3), 400),
        ]
        if role == 'source':
            variants += [
                ('leaf', lambda p: p['stage'].__setitem__('leaf', 64), 400),
                ('edge', lambda p: p['stage']['binding'].__setitem__('edge_id', 'other-edge'), 400),
                ('attempt', lambda p: p['stage']['binding'].__setitem__('producer_attempt', 'other-attempt'), 409),
            ]
        else:
            variants += [
                ('width', lambda p: p['stage']['inputs'].pop(), 400),
                ('leaf-order', lambda p: p['stage']['inputs'][1].__setitem__('leaf', 0), 400),
                ('url', lambda p: p['stage']['inputs'][0].__setitem__('producer_url', 'http://localhost:1/?bad=1'), 400),
                ('consumer', lambda p: p['stage']['inputs'][0]['binding'].__setitem__('consumer_attempt', 'other-attempt'), 409),
            ]
        for name, mutate, status in variants:
            bad = json.loads(json.dumps(request))
            mutate(bad)
            error = rpc(server.upstream, '/rpc/v21/tasks/deploy', bad, status)
            checks.append({'case': role + '-' + name, 'error': error})
    assert [w['admitted_tasks'] for w in f.workers()] == before
    return checks


def configured(f, mode, restart=False):
    args = start(f, mode)
    if restart:
        stop_coordinator(f)
        args += ['--restart-attempts', '3', '--restart-delay-ms', '50']
        f.coordinator, f.endpoint = f.start(*args)
    return args


def basics(root):
    checks = []
    for mode in ['pipeline', 'durable-pipeline']:
        with fixture(root, 'basic-' + mode, workers=3, rpc_version=21) as f:
            args = configured(f, mode)
            before = f.workers()
            e = f.api('/sql/explain', {'sql': 'SELECT 1 AS n UNION ALL SELECT 2 AS n'})['plans'][0]
            assert e['execution']['layout'] == 'multi_source_stream', e
            assert len({n['id'] for n in e['nodes']}) == 3 and len(e['execution']['edges']) == 2, e
            assert [w['admitted_tasks'] for w in f.workers()] == [w['admitted_tasks'] for w in before]
            literal = f.submit('SELECT 1 AS n UNION ALL SELECT 2 AS n')
            done = wait(lambda: f.job(literal), 20)
            assert sorted(done['rows']) == [['1'], ['2']], done
            topology(done)
            out = f.root / 'out'
            job = f.submit(sql(out))
            inputs(f, job)
            point = saved(f, job, 'stop')
            stopped = wait(lambda: f.job(job, 'stopped'))
            placements = topology(stopped)
            cut = payload(point)
            if mode == 'durable-pipeline':
                initial = json.loads(json.loads(min((f.root/'state/checkpoints'/job).glob('checkpoint-*.json')).read_text())['payload'])
                assert initial['id'] == 1 and initial['stream_cut']['input_rows'] == 0, initial
                assert all(i['state']['offset'] == i['delivered'] == 0 for i in initial['stream_cut']['inputs'])
                journal = json.loads((f.root/'state/checkpoints'/job/'durable-job.json').read_text())
                assert journal['version'] == 3 and sorted(p['task_id'] for p in journal['job']['placements']) == [0, 1, 2], journal
                stop_coordinator(f)
                old = subprocess.run([str(OLD), *args], cwd=ROOT, capture_output=True, text=True, timeout=20)
                assert old.returncode != 0 and 'unknown durable job journal version' in old.stderr, old.stderr
                f.coordinator, f.endpoint = f.start(*args)
                replay = f.api('/jobs/' + job)
                assert replay['state'] == 'stopped' and topology(replay) == placements, replay
            before = hashes(out)
            resumed = f.api('/jobs/restore', {'location': point['location']}, 202)['job_ids'][0]
            done = wait(lambda: f.job(resumed), 30)
            topology(done)
            assert done['metrics']['input_rows'] == '100', done
            assert all(sha(out/n) == digest for n, digest in before.items())
            final = max(done['checkpoints'], key=lambda p: int(p['id']))
            final_cut = payload(final)
            assert all(i['ended'] for i in final_cut['stream_cut']['inputs'])
            frozen = hashes(out)
            replay = f.api('/jobs/restore', {'location': final['location']}, 202)['job_ids'][0]
            wait(lambda: f.job(replay), 20)
            assert hashes(out) == frozen
            invalid = malformed_deployments(f) if mode == 'pipeline' else []
            checks.append({'case': mode + '-stop-restore', 'explain': e, 'stopped': stopped, 'cut': cut['stream_cut'], 'done': done, 'malformed_deployments': invalid, 'physical': physical(out), **f.record()})
            print(mode, 'three PIDs, global cut, Stop/restore and exact 100 rows passed', flush=True)
    return checks


def coordinator_failure(root):
    state, held, release, lock = {'armed': False}, threading.Event(), threading.Event(), threading.Lock()
    def hook(deployment, reply, f, server):
        for frame in reply.get('receipt', reply).get('events', []):
            event = frame['event']
            p = event.get('payload', {})
            with lock:
                hit = state['armed'] and event['type'] == 'decided' and p.get('kind') == 'savepoint' and int(p.get('source_offset', 0)) > 0
                if hit:
                    state['armed'], state['point'] = False, p
            if hit:
                held.set()
                release.wait(20)
                return False
        return True
    with fixture(root, 'coordinator-kill', workers=3, rpc_version=21, on_exchange=hook) as f, contextlib.ExitStack() as releases:
        releases.callback(release.set)
        args = configured(f, 'durable-pipeline', restart=True)
        out = f.root/'out'
        job = f.submit(sql(out))
        inputs(f, job)
        created = f.api('/jobs/' + job)['created_at']
        state['armed'] = True
        op = f.api('/jobs/' + job + '/actions', {'action': 'savepoint'}, 202)
        assert held.wait(20), 'no unreported decision'
        p = payload(state['point'])
        prepared = p['prepared_sink']['handle']
        assert pathlib.Path(prepared['pending']).exists() and not pathlib.Path(prepared['published']).exists()
        stop_coordinator(f, True)
        release.set()
        f.coordinator, f.endpoint = f.start(*args)
        done = wait(lambda: f.job(job), 45)
        assert done['created_at'] == created and done['restart_count'] == 1, done
        topology(done)
        assert [p['task_id'] for p in done['restarts'][0]['previous_placements']] == [0, 1, 2], done['restarts']
        original = f.api('/operations/' + op['id'])
        assert original['state'] in ['succeeded', 'recovery_required'], original
        print('Coordinator SIGKILL before decision receipt: same Job, all graph placements recovered', flush=True)
        return {'case': 'coordinator-unreported-decision-kill', 'cut': p['stream_cut'], 'original_operation': original, 'done': done, 'physical': physical(out), **f.record()}


def worker_failures(root):
    checks = []
    for role in ['source', 'compute']:
        with fixture(root, role + '-kill', workers=3, rpc_version=21) as f:
            args = configured(f, 'durable-pipeline', restart=True)
            out = f.root/'out'
            # Leave time to kill and replace the process before the input ends.
            job = f.submit(sql(out).replace("'rows-per-second'='40'", "'rows-per-second'='20'"))
            inputs(f, job)
            point = saved(f, job)
            running = f.api('/jobs/' + job)
            pid = next(p['process_id'] for p in running['placements'] if p['role'] == role)
            server = next(s for s in f.servers if s.worker.pid == pid)
            server.worker.kill()
            server.worker.wait(timeout=10)
            worker, _ = f.start('worker', '--rpc-address', urllib.parse.urlparse(server.upstream).netloc, '--slots', '1', '--memory-bytes', '536870912', worker=True)
            server.worker = worker
            done = wait(lambda: f.job(job), 45)
            topology(done)
            assert done['restart_count'] >= 1, done
            assert pid not in [p['process_id'] for p in done['placements']], done['placements']
            checks.append({'case': role + '-sigkill-auto-restart', 'killed_pid': pid, 'replacement_pid': worker.pid, 'point': point, 'done': done, 'physical': physical(out), **f.record()})
            print(role, 'SIGKILL: old graph retired and exact output recovered', flush=True)
    return checks


def lost_receipts(root):
    dropped, lock = {}, threading.Lock()
    def hook(path, request, status, raw, f, server):
        suffix = next((s for s in ['deploy', 'initialize', 'barrier', 'pull'] if path.endswith('/' + s)), None)
        if status == 200 and path.startswith('/rpc/v21/') and suffix:
            with lock:
                if suffix not in dropped:
                    dropped[suffix] = {'path': path, 'request': request}
                    return False
        return True
    with fixture(root, 'lost-receipts', workers=3, rpc_version=21, on_rpc=hook) as f:
        configured(f, 'durable-pipeline')
        out = f.root/'out'
        job = f.submit(sql(out))
        done = wait(lambda: f.job(job), 35)
        topology(done)
        assert set(dropped) == {'deploy', 'initialize', 'barrier', 'pull'}, dropped
        assert done['restart_count'] == 0, done
        print('lost deployment/initialize/barrier/pull replies: exact idempotent retries passed', flush=True)
        return {'case': 'lost-rpc-receipts', 'dropped': dropped, 'done': done, 'physical': physical(out), **f.record()}


def malformed_frames(root):
    checks = []
    for fault in ['first-epoch', 'second-correlation', 'second-purpose', 'raw-position', 'wrong-binding', 'unfinished-batch']:
        state, lock = {'injected': False}, threading.Lock()
        def hook(request, raw, f, server):
            length = int.from_bytes(raw[:4], 'little')
            outer = json.loads(raw[4:4+length])
            packet, data = outer['packet'], raw[4+length:]
            target = 'stream-input-1' if fault.startswith('second') else 'stream-input-0'
            with lock:
                hit = not state['injected'] and packet['binding']['edge_id'] == target and (
                    packet['kind'] == 'barrier' if fault != 'unfinished-batch' else packet['kind'] == 'data' and not packet['batch_last'])
                if not hit:
                    return raw
                before = json.loads(json.dumps(outer))
                if fault == 'first-epoch': outer['barrier']['epoch'] += 1
                elif fault == 'second-correlation': outer['barrier']['snapshot']['correlation_id'] = 'wrong-operation'
                elif fault == 'second-purpose': outer['barrier']['snapshot']['kind'] = 'stop'
                elif fault == 'raw-position': packet['source']['offset'] += 1
                elif fault == 'wrong-binding': packet['binding']['producer_attempt'] = 'retired-attempt'
                elif fault == 'unfinished-batch': packet['batch_last'] = True
                assert packet['sha256'] == hashlib.sha256(data).hexdigest()
                state.update(injected=True, before=before, after=outer)
                header = json.dumps(outer, separators=(',', ':')).encode()
                return len(header).to_bytes(4, 'little') + header + data
        with fixture(root, fault, workers=3, rpc_version=21, on_pull=hook) as f:
            configured(f, 'pipeline')
            out = f.root/'out'
            operation = None
            if fault == 'unfinished-batch':
                source = f.root/'wide.json'
                source.write_text(''.join(json.dumps({'id': n, 's': '宽'*400})+'\n' for n in range(2048)))
                text = f"SET 'lume.memory.limit'='33554432';CREATE TABLE a(id BIGINT,s STRING) WITH ('connector'='filesystem','path'='{source}','format'='json');CREATE TABLE o(id BIGINT,s STRING) WITH ('connector'='filesystem','path'='{out}','format'='json');INSERT INTO o SELECT id,s FROM a UNION ALL SELECT CAST(1 AS BIGINT),'other'"
            else:
                text = f"CREATE TABLE a(id BIGINT) WITH ('connector'='datagen','rows-per-second'='40');CREATE TABLE b(id BIGINT) WITH ('connector'='datagen','rows-per-second'='40');CREATE TABLE o(id BIGINT) WITH ('connector'='filesystem','path'='{out}','format'='json');INSERT INTO o SELECT id FROM a UNION ALL SELECT id FROM b"
            job = f.submit(text)
            if fault != 'unfinished-batch':
                inputs(f, job, 20)
                operation = f.api('/jobs/'+job+'/actions', {'action': 'savepoint'}, 202)
            done = wait(lambda: f.job(job, 'failed'), 30)
            assert state['injected'], (fault, state, done)
            assert done['checkpoints'] == [] and not list(out.glob('part-*.json')), (fault, done)
            assert not list((f.root/'state/checkpoints'/job).glob('checkpoint-*.json'))
            checks.append({'case': 'reject-' + fault, 'injection': state, 'done': done, 'operation': operation, **f.record()})
            print(fault, 'rejected with no partial decision/output', flush=True)
    return checks


def ended_restore(root):
    with fixture(root, 'ended-source', workers=3, rpc_version=21) as f:
        configured(f, 'pipeline')
        source = f.root/'one.json'
        source.write_text('{"id":1000}\n')
        text = f"CREATE TABLE a(id BIGINT) WITH ('connector'='filesystem','path'='{source}','format'='json');CREATE TABLE b(id BIGINT) WITH ('connector'='datagen','number-of-rows'='120','rows-per-second'='40');SELECT id FROM a UNION ALL SELECT id FROM b"
        job = f.submit(text)
        inputs(f, job, 12)
        point = saved(f, job, 'stop')
        wait(lambda: f.job(job, 'stopped'))
        p = json.loads(json.loads(pathlib.Path(point['location']).read_text())['payload'])
        assert p['stream_cut']['inputs'][0]['ended'] and not p['stream_cut']['inputs'][1]['ended'], p
        assert p['stream_cut']['inputs'][0]['state']['offset'] != p['stream_cut']['inputs'][1]['state']['offset']
        source.unlink()
        resumed = f.api('/jobs/restore', {'location': point['location']}, 202)['job_ids'][0]
        done = wait(lambda: f.job(resumed), 30)
        assert collections.Counter(r[0] for r in done['rows']) == collections.Counter(str(i) for i in [1000, *range(1, 121)]), done
        print('unequal raw cuts: EOF Source restored without reopening removed file', flush=True)
        return {'case': 'ended-source-no-reopen', 'point': point, 'cut': p['stream_cut'], 'done': done, **f.record()}


def capability_boundary(root):
    with fixture(root, 'pre21-workers', workers=3, rpc_version=21, worker_binary=OLD) as f:
        configured(f, 'pipeline')
        missing = f.root/'not-opened.json'
        text = f"CREATE TABLE a(n BIGINT) WITH ('connector'='filesystem','path'='{missing}','format'='json');SELECT n FROM a UNION ALL SELECT CAST(1 AS BIGINT)"
        error = call(f.endpoint, '/sql/explain', {'sql': text}, 422)
        assert error['code'] == 'UnsupportedFeature' and not missing.exists(), error
        assert f.api('/jobs')['items'] == [] and not f.requests
        print('historical v20 Workers reject multi-Source admission before side effects', flush=True)
        return {'case': 'historical-v20-capability-rejection', 'historical_sha256': sha(OLD), 'error': error, **f.record()}


def partial_admission(root):
    with fixture(root, 'partial-admission', workers=3, slots=1, rpc_version=21) as f:
        configured(f, 'pipeline')
        source = f.root/'must-not-open.json'
        text = f"CREATE TABLE a(n BIGINT) WITH ('connector'='filesystem','path'='{source}','format'='json');SELECT n FROM a UNION ALL SELECT CAST(2 AS BIGINT) UNION ALL SELECT CAST(3 AS BIGINT)"
        job = f.submit(text)
        done = wait(lambda: f.job(job, 'failed'), 20)
        assert done['error']['code'] == 'ResourceExhausted', done
        assert not source.exists() and not done['checkpoints']
        roles = [r['deployment']['stage']['role'] for r in f.requests if r['status'] == 200]
        assert roles == ['source', 'source'], f.requests
        print('third Source admission failure: earlier tasks retired before any reader initialization', flush=True)
        return {'case': 'partial-admission-retirement', 'done': done, **f.record()}


def backpressure(root):
    held, release, lock = threading.Event(), threading.Event(), threading.Lock()
    state = {'held': False}
    def hook(request, raw, f, server):
        size = int.from_bytes(raw[:4], 'little')
        outer = json.loads(raw[4:4+size])
        packet = outer['packet']
        with lock:
            hit = not state['held'] and packet['binding']['edge_id'] == 'stream-input-0' and packet['kind'] == 'data'
            if hit:
                state['held'] = True
        if hit:
            state['first_fragment'] = packet
            held.set()
            assert release.wait(10), 'test did not release slow receiver'
        return raw
    with fixture(root, 'byte-backpressure', workers=3, rpc_version=21, on_pull=hook) as f, contextlib.ExitStack() as releases:
        releases.callback(release.set)
        configured(f, 'pipeline')
        source = f.root/'wide.json'
        source.write_text(''.join(json.dumps({'id': n, 's': '宽'*400})+'\n' for n in range(4096)))
        text = f"SET 'lume.memory.limit'='67108864';CREATE TABLE a(id BIGINT,s STRING) WITH ('connector'='filesystem','path'='{source}','format'='json');SELECT id FROM a UNION ALL SELECT CAST(-1 AS BIGINT)"
        job = f.submit(text)
        assert held.wait(10), 'no wide raw frame'
        blocked = wait(lambda: (lambda j: j if any(int(e['pending_bytes']) > 1_700_000 for e in j['exchanges']) else None)(f.api('/jobs/'+job)), 5)
        assert all(int(e['pending_bytes']) <= int(e['capacity_bytes']) == 2_097_152 for e in blocked['exchanges']), blocked['exchanges']
        assert not state['first_fragment']['batch_last'], state
        # Command arrival while a multi-frame raw batch is incomplete must wait
        # for the original batch boundary, never snapshot a fragment prefix.
        op = f.api('/jobs/'+job+'/actions', {'action': 'savepoint'}, 202)
        release.set()
        done = wait(lambda: f.job(job), 35)
        assert collections.Counter(int(r[0]) for r in done['rows']) == collections.Counter([-1, *range(4096)]), done['metrics']
        assert any(int(e['backpressure_ms']) > 0 for e in done['exchanges']), done['exchanges']
        operation = wait(lambda: (lambda o: o if o['state'] not in ['accepted', 'running'] else None)(f.api('/operations/'+op['id'])), 10)
        assert operation['state'] == 'succeeded', operation
        print('wide Arrow fragments: bounded 2 MiB credits, real backpressure and aligned Savepoint passed', flush=True)
        return {'case': 'fragmented-byte-backpressure', 'held': state, 'blocked_exchanges': blocked['exchanges'], 'operation': operation, 'done': done, **f.record()}


def main():
    binary, checks = sha(BIN), []
    with tempfile.TemporaryDirectory(prefix='lume-network21-') as temp:
        root = pathlib.Path(temp)
        checks += basics(root)
        checks.append(coordinator_failure(root))
        checks += worker_failures(root)
        checks.append(lost_receipts(root))
        checks += malformed_frames(root)
        checks.append(ended_restore(root))
        checks.append(backpressure(root))
        checks.append(partial_admission(root))
        checks.append(capability_boundary(root))
    assert binary == sha(BIN)
    (ROOT/'test-results/network21-acceptance.json').write_text(json.dumps({'status': 'passed', 'scope': 'v21 independent Source tasks, one Compute, globally aligned CPF9, durable journal v3; no streaming joins or stateful private branches', 'binary_sha256': binary, 'checks': checks}, ensure_ascii=False, indent=2)+'\n')
    print(len(checks), 'multi-Source network scenarios passed', flush=True)


if __name__ == '__main__':
    main()
