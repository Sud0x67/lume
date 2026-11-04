#!/usr/bin/env python3
"""Actual v3 receiver faults with valid bindings, sequences and payload hashes."""
import hashlib
import json
import os
import pathlib
import signal
import subprocess
import tempfile
import threading
import urllib.parse
from concurrent_relational_acceptance import ROOT, fixture, wait
from explain_acceptance import start
from disposal_acceptance import saved
from interval_acceptance import sql as interval_sql, physical as interval_physical, manifest as interval_manifest


def sha(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def main():
    binary, checks = sha(ROOT / 'target/debug/lume'), []
    faults = ['barrier-position-jump', 'early-batch-last', 'moving-batch-position', 'progress-splits-batch', 'eof-splits-batch', 'duplicate-ready']
    with tempfile.TemporaryDirectory(prefix='lume-input-gate-') as temp:
        root = pathlib.Path(temp)
        data = root / 'wide.json'
        data.write_text(''.join(json.dumps({'id': n, 'payload': '宽' * 400}) + '\n' for n in range(1, 2049)))
        for fault in faults:
            lock = threading.Lock()
            state = {'injected': False, 'saw_fragment': False}
            def on_pull(request, raw, f, server):
                length = int.from_bytes(raw[:4], 'little')
                outer = json.loads(raw[4:4 + length])
                packet = outer['packet']
                payload = raw[4 + length:]
                with lock:
                    hit = not state['injected'] and ((fault == 'barrier-position-jump' and packet['kind'] == 'barrier') or (fault == 'early-batch-last' and packet['kind'] == 'data' and not packet['batch_last']) or (fault not in ['barrier-position-jump', 'early-batch-last'] and packet['kind'] == 'data' and state['saw_fragment']))
                    if packet['kind'] == 'data' and not packet['batch_last']:
                        state['saw_fragment'] = True
                    if not hit:
                        return raw
                    before = json.loads(json.dumps(outer))
                    if fault in ['barrier-position-jump', 'moving-batch-position']:
                        packet['source']['offset'] += 1
                    elif fault == 'early-batch-last':
                        packet['batch_last'] = True
                    else:
                        packet['kind'] = {'progress-splits-batch': 'progress', 'eof-splits-batch': 'end', 'duplicate-ready': 'ready'}[fault]
                        packet['batch_last'] = True
                        payload = b''
                        packet['payload_bytes'] = 0
                        packet['sha256'] = hashlib.sha256(payload).hexdigest()
                    assert packet['binding'] == before['packet']['binding'] and packet['sequence'] == before['packet']['sequence']
                    assert packet['sha256'] == hashlib.sha256(payload).hexdigest()
                    state.update(injected=True, before=before, after=json.loads(json.dumps(outer)))
                    header = json.dumps(outer, separators=(',', ':')).encode()
                    return len(header).to_bytes(4, 'little') + header + payload

            with fixture(root, fault, rpc_version=3, on_pull=on_pull) as f:
                start(f, 'pipeline')
                out = f.root / 'out'
                source = "CREATE TABLE s(id BIGINT,payload STRING) WITH ('connector'='datagen','rows-per-second'='40');" if fault == 'barrier-position-jump' else f"CREATE TABLE s(id BIGINT,payload STRING) WITH ('connector'='filesystem','path'='{data}','format'='json');"
                sql = "SET 'lume.memory.limit'='16777216';" + source + f"CREATE TABLE o(id BIGINT,payload STRING) WITH ('connector'='filesystem','path'='{out}','format'='json');INSERT INTO o SELECT id,payload FROM s"
                job = f.submit(sql)
                operation = None
                if fault == 'barrier-position-jump':
                    wait(lambda: int(f.api('/jobs/' + job)['metrics']['input_rows']) >= 20)
                    operation = f.api('/jobs/' + job + '/actions', {'action': 'savepoint'}, 202)
                done = wait(lambda: f.job(job, 'failed'), 30)
                assert state['injected'], (fault, state, done)
                expected = 'control event advances record position' if fault == 'barrier-position-jump' else 'differs from delivered batch rows' if fault in ['early-batch-last', 'moving-batch-position'] else 'duplicate input Ready' if fault == 'duplicate-ready' else 'splits an unfinished Source batch'
                assert expected in done['error']['message'], (fault, done)
                assert done['checkpoints'] == [] and list(out.glob('part-*.json')) == [], (fault, done)
                assert list((f.root/'state/checkpoints'/job).glob('checkpoint-*.json')) == [], fault
                if operation:
                    operation = wait(lambda: (lambda op: op if op['state'] not in ['accepted', 'running'] else None)(f.api('/operations/' + operation['id'])))
                    assert operation['state'] in ['failed', 'superseded'], operation
                if fault == 'eof-splits-batch':
                    subprocess.run(['npm','exec','--','playwright','test','input-gate.spec.ts','--output',str(ROOT/'test-results/input-gate-browser-artifacts')],cwd=ROOT/'web/lume-console',env={**os.environ,'LUME_TEST_URL':f.endpoint,'LUME_INPUT_GATE_JOB':job},check=True,timeout=90)
                checks.append({'case': fault, 'injection': state, 'job': done, 'operation': operation, 'published_files': [], 'checkpoint_files': [], **f.record()})
                print(fault, 'rejected without a partial checkpoint or published output', flush=True)
        old = ROOT / 'test-results/lume-pre-input-gate'
        for new_index in [1, 0]:
            with fixture(root, 'mixed-' + str(new_index), rpc_version=19, worker_binary=old) as f:
                server = f.servers[new_index]
                server.worker.send_signal(signal.SIGINT)
                server.worker.wait(timeout=15)
                current, address = f.start('worker','--rpc-address',urllib.parse.urlparse(server.upstream).netloc,'--slots','1','--memory-bytes','536870912',worker=True)
                server.worker = current
                start(f, 'pipeline')
                out = f.root / 'out'
                job = f.submit(interval_sql(out))
                running = wait(lambda: (lambda j: j if int(j['metrics']['input_rows']) >= 12 else None)(f.api('/jobs/' + job)))
                assert next(p['process_id'] for p in running['placements'] if p['role'] == ('compute' if new_index == 1 else 'source')) == current.pid, running['placements']
                point = saved(f, job, 'stop')
                wait(lambda: f.job(job, 'stopped'))
                cut = interval_manifest(point)
                restored = f.api('/jobs/restore',{'location':point['location']},202)['job_ids'][0]
                wait(lambda: f.job(restored),35)
                checks.append({'case':'historical-source-current-compute' if new_index==1 else 'current-source-historical-compute','historical_sha256':sha(old),'placements':running['placements'],'normalized':cut,'physical':interval_physical(out),**f.record()})
                print('Actual historical/current Worker pair',new_index,'Stop/restore with 480 exact windows passed',flush=True)
    assert binary == sha(ROOT / 'target/debug/lume')
    (ROOT / 'test-results/input-gate-acceptance.json').write_text(json.dumps({'status': 'passed', 'scope': 'core multi-input gate is integrated into existing single-input v3 receiver; actual malformed-frame rejection, not multi-input SQL deployment', 'binary_sha256': binary, 'checks': checks}, ensure_ascii=False, indent=2) + '\n')
    print(len(checks), 'input-gate protocol scenarios passed', flush=True)


if __name__ == '__main__':
    main()
