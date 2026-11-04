#!/usr/bin/env python3
"""Owned OS processes, production data31, RowOp replay and rescale.
This fixture is not public Worker SQL admission or a real Source checkpoint.
"""
import collections
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'
QUERIES = [
    'SELECT k,COUNT(*) AS n,SUM(v) AS total FROM a GROUP BY k',
    'SELECT a.k AS ak,a.v AS av,b.k AS bk,b.v AS bv FROM a FULL JOIN b ON a.k=b.k',
    'SELECT x.k,COUNT(*) AS n,SUM(x.v) AS total FROM(SELECT k,CAST(100/v AS BIGINT) AS v FROM a WHERE v<>0 UNION ALL SELECT k,v FROM b)x GROUP BY x.k',
]
SETUP = "CREATE TABLE a(k BIGINT,v BIGINT) WITH('connector'='datagen');CREATE TABLE b(k BIGINT,v BIGINT) WITH('connector'='datagen');"

def sha(path):
    return hashlib.file_digest(Path(path).open('rb'), 'sha256').hexdigest()

def read(path):
    return json.loads(Path(path).read_text())

def wait(fn, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = fn()
        if result:
            return result
        time.sleep(.015)
    raise AssertionError(('observation timeout; process status must be inspected', fn))

def row(values):
    return tuple(None if v == 'Null' else v['Int'] for v in values)

def events(query):
    result = []
    def emit(port, k, v, op='+I'):
        result.append({'port': port, 'change': {'version': 1, 'op': op, 'values': ['Null' if k is None else {'Int': k}, {'Int': v}]}})
    ports = [0] if query == QUERIES[0] else [0, 1]
    for i in range(24):
        for p in ports:
            emit(p, None if i % 9 == 0 else i % 7, 0 if i % 8 == 0 else i + 1 + p)
    for i in range(12):
        for p in ports:
            k, v = None if i % 9 == 0 else i % 7, 0 if i % 8 == 0 else i + 1 + p
            emit(p, k, v, '-U')
            emit(p, (i+3) % 11, 0 if i % 5 == 0 else -i-2-p, '+U')
    return result

def live_input(es):
    tables = [collections.Counter(), collections.Counter()]
    for e in es:
        ch = e['change']; tables[e['port']][row(ch['values'])] += 1 if ch['op'].startswith('+') else -1
        assert min(tables[e['port']].values()) >= 0
    return tables

def expected(query, es):
    a, b = live_input(es)
    result = collections.Counter()
    if query == QUERIES[1]:
        for (ak, av), an in a.items():
            if not an: continue
            found = False
            for (bk, bv), bn in b.items():
                if bn and ak is not None and ak == bk:
                    result[(ak, av, bk, bv)] += an * bn; found = True
            if not found: result[(ak, av, None, None)] += an
        for (bk, bv), bn in b.items():
            if bn and not any(an and ak is not None and ak == bk for (ak, _), an in a.items()):
                result[(None, None, bk, bv)] += bn
    else:
        groups = collections.defaultdict(list)
        for p, table in enumerate([a] if query == QUERIES[0] else [a, b]):
            for (k, v), n in table.items():
                if n and (query == QUERIES[0] or p or v != 0):
                    transformed = int(100 / v) if query == QUERIES[2] and p == 0 else v
                    groups[k].extend([transformed] * n)
        for k, vs in groups.items(): result[(k, len(vs), sum(vs))] += 1
    return +result

def physical(data):
    view = collections.Counter()
    for line in data.splitlines():
        c = json.loads(line); key = row(c['values']); view[key] += 1 if c['op'].startswith('+') else -1
        assert view[key] >= 0, ('invalid output retract', c)
    return +view

def cut(path):
    e = read(path)
    assert e['version'] == 1 and hashlib.sha256(e['payload'].encode()).hexdigest() == e['sha256']
    c = json.loads(e['payload']); assert c['profile'] == 'owner_exchange_fixture'
    return c

def proof(path, driver, parent=None):
    p = read(path); pid = p['pid']; proc = Path(f'/proc/{pid}')
    assert proc.exists() and p['sha256'] == driver and sha(proc / 'exe') == driver
    actual = (proc / 'cmdline').read_bytes().rstrip(b'\0').decode().split('\0')
    assert actual == p['cmdline'], (actual, p)
    if parent is not None:
        assert int((proc / 'stat').read_text().split(') ', 1)[1].split()[1]) == parent
    return p

def terminate(case, attempt, process, driver, owner=None):
    paths = [attempt / 'process.json'] if owner is None else [attempt / f'owner-{owner}/process.json']
    # Pin kernel process handles while the verified parent and children are live.
    # After the parent dies, owners may exit on TCP failure before cleanup runs.
    targets = [proof(path, driver, None if owner is None else process.pid) for path in paths]
    children = [proof(path, driver, process.pid) for path in attempt.glob('owner-*/process.json')] if owner is None else []
    handles = [(p, os.pidfd_open(p['pid'])) for p in targets + children]
    killed = []
    try:
        for p, fd in handles:
            try:
                signal.pidfd_send_signal(fd, signal.SIGKILL)
                killed.append(p)
            except ProcessLookupError:
                # The pinned process exited; never look up or kill a reused PID.
                pass
        if owner is None:
            process.wait(timeout=10)
    finally:
        for _, fd in handles:
            os.close(fd)
    return killed

def state_files(image):
    refs = {image['ledger']['path']: image['ledger']['sha256']}
    for g in image['groups']:
        assert g['owner'] == g['key_group'] * image['parallelism'] // 8
        assert g['state']['version'] == 3 and g['routed'] == g['state']['flows']['inputs']
        refs[g['state']['ledger']['path']] = g['state']['ledger']['sha256']
        for op in g['state']['operators'].values():
            s = next(iter(op.values()))['state']; refs[s['path']] = s['sha256']
    for p, h in refs.items(): assert sha(p) == h
    return refs

def invoke(driver, case, req, name):
    request = case / f'{name}-request.json'; request.write_text(json.dumps(req)+'\n')
    log = (case / f'{name}.log').open('w')
    return subprocess.Popen([str(driver), 'run', str(case), str(request)], cwd=ROOT, stdout=log, stderr=log), log

def main():
    root = Path(tempfile.mkdtemp(prefix='owner-exchange-', dir=OUT)).resolve()
    driver = root / 'owner-driver'; driver.write_bytes((ROOT / 'target/debug/examples/owner_exchange_process').read_bytes()); driver.chmod(0o700)
    binary = sha(driver); checks = []; all_states = {}
    scenarios = [(0,'memory','prepared'),(0,'disk','owner'),(1,'memory','committed'),(1,'disk','prepared'),(2,'memory','inflight'),(2,'disk','committed')]
    for q, backend, phase in scenarios:
        name = f'q{q}-{backend}-{phase}'; case = root / name; case.mkdir(); es = events(QUERIES[q]); (case/'events.json').write_text(json.dumps(es)+'\n')
        hold = 'inflight' if phase == 'owner' else phase
        request = {'sql': SETUP+QUERIES[q], 'backend': backend, 'parallelism': 3, 'cut_after':24, 'hold':hold, 'hold_after':36 if hold=='inflight' else len(es)}
        process, log = invoke(driver,case,request,'first')
        def gate():
            if process.poll() is not None: raise AssertionError((name,process.returncode,(case/'first.log').read_text()))
            if not (case/'ATTEMPT').exists(): return None
            attempt = Path((case/'ATTEMPT').read_text())
            return attempt if (attempt/'gate.json').exists() else None
        attempt = wait(gate)
        proofs = [proof(attempt/'process.json',binary)] + [proof(attempt/f'owner-{i}/process.json',binary,process.pid) for i in range(3)]
        assert len({p['pid'] for p in proofs})==4
        observed = cut(case/(case/'LATEST').read_text()); assert observed['processed'] == (len(es) if phase=='committed' else 24)
        if phase=='owner':
            killed = terminate(case,attempt,process,binary,owner=1); (attempt/'CONTINUE').write_text('continue')
            wait(lambda: process.poll() is not None,15); assert process.returncode != 0
        else: killed = terminate(case,attempt,process,binary)
        log.close()
        # Any uncommitted output is deliberately extended; restoration must retain only the proven prefix.
        with (case/'output.jsonl').open('ab') as f: f.write(b'uncommitted output to discard\n')
        preserved = state_files(observed['image']); all_states.update(preserved)
        next_p = 5 if backend=='memory' else 2
        request.update(sql=None,backend='disk' if backend=='memory' else 'memory',parallelism=next_p,hold=None,hold_after=None)
        resumed, resumed_log = invoke(driver,case,request,'resumed')
        wait(lambda: resumed.poll() is not None,240); resumed_log.close()
        assert resumed.returncode==0,(name,(case/'resumed.log').read_text(),list(case.glob('attempt-*/owner-*.log')))
        result=read(case/'result.json'); assert not result['public_parallel_sql_delivered'] and result['processed']==len(es)
        actual=physical((case/'output.jsonl').read_bytes()); assert actual==expected(QUERIES[q],es),(name,actual,expected(QUERIES[q],es))
        assert len({o for _,o in result['groups']})>1
        assert all(c['released'] and c['pending_bytes']==0 and c['sequence']==c['acknowledged'] for c in result['channels'])
        final_attempt=Path(result['attempt']); owner_proofs=[]
        for owner in range(next_p):
            p=read(final_attempt/f'owner-{owner}/process.json'); owner_proofs.append(p)
            done=read(final_attempt/f'owner-{owner}/done.json'); assert done['channel']['released'] and done['channel']['pending_bytes']==0
        cuts=[]
        for path in sorted(case.glob('cut-*.json')):
            c=cut(path); data=(case/'output.jsonl').read_bytes()[:c['output_bytes']]; assert hashlib.sha256(data).hexdigest()==c['output_sha256']
            assert physical(data)==expected(QUERIES[q],es[:c['processed']])
            all_states.update(state_files(c['image'])); cuts.append({'path':str(path),'sha256':sha(path),'processed':c['processed'],'id':c['id']})
        for p,h in preserved.items(): assert sha(p)==h
        # Retry from a final cut with a second reassignment and no remaining input.
        request.update(parallelism=7,backend=backend)
        replay, replay_log=invoke(driver,case,request,'final-replay');wait(lambda:replay.poll() is not None,240);replay_log.close();assert replay.returncode==0,(case/'final-replay.log').read_text()
        assert physical((case/'output.jsonl').read_bytes())==actual
        final=cut(case/(case/'LATEST').read_text()); all_states.update(state_files(final['image']))
        checks.append({'case':name,'query':QUERIES[q],'first_processes':proofs,'killed':killed,'selected_cut':observed,'restored_owner_processes':owner_proofs,'result':result,'cuts':cuts,'final_cut':str(case/(case/'LATEST').read_text()),'output_sha256':sha(case/'output.jsonl'),'events_sha256':sha(case/'events.json'),'backend_migration':request['backend']})
        print('owner exchange passed:',name,flush=True)
    report={'status':'passed','scope':'independent local Owner OS processes over production bounded data31; typed RowOp fixture, not public SQL deployment or Source checkpoint','full_goal_complete':False,'public_parallel_sql_delivered':False,'driver_path':str(driver),'driver_sha256':binary,'evidence_root':str(root),'checks':checks,'state_artifacts_sha256':all_states,'script_sha256':sha(__file__)}
    (OUT/'owner-exchange-acceptance.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps({'status':'passed','cases':len(checks),'state_artifacts':len(all_states),'root':str(root)}),flush=True)

if __name__=='__main__':main()
