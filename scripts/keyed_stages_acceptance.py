#!/usr/bin/env python3
"""Real file buffers, immutable group state and owned process failure/rescale.
This validates the keyed execution component; it does not claim Worker SQL routing.
"""
import collections
import json
from pathlib import Path
import subprocess
import tempfile
import time
from change_task_acceptance import ROOT, OUT, sha, physical, scalar

DRIVER = ROOT / 'target/debug/examples/keyed_stages_process'
QUERIES = [
    'WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) SELECT COALESCE(q.k,b.k) AS k,COUNT(*) AS n,SUM(q.n) AS total FROM q FULL JOIN b ON q.k=b.k GROUP BY COALESCE(q.k,b.k)',
    'SELECT x.k,COUNT(*) AS n,SUM(x.v) AS total FROM(SELECT k,CAST(100/v AS BIGINT) AS v FROM a WHERE v<>0 UNION ALL SELECT k,v FROM b)x GROUP BY x.k',
]


def wait(fn, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(.02)
    raise AssertionError(('observation deadline', fn))


def cut(path):
    envelope = json.loads(Path(path).read_text())
    import hashlib
    assert envelope['version'] == 1 and hashlib.sha256(envelope['payload'].encode()).hexdigest() == envelope['sha256']
    value = json.loads(envelope['payload'])
    assert value['profile'] == 'keyed_stages_process_fixture'
    assert value['state']['profile'] == 'keyed_change_stages'
    return value


def states(snapshot):
    refs = {}
    for stage in snapshot['stages']:
        refs[stage['ledger']['path']] = stage['ledger']['sha256']
        for group in stage['groups']:
            assert group['state']['version'] == 3
            refs[group['state']['ledger']['path']] = group['state']['ledger']['sha256']
            for op in group['state']['operators'].values():
                state = next(iter(op.values()))['state']
                refs[state['path']] = state['sha256']
    for p, h in refs.items():
        assert sha(p) == h
    return refs


def invoke(root, request, name, hold=False):
    path = root / f'{name}-request.json'
    path.write_text(json.dumps(request) + '\n')
    log = (root / f'{name}.log').open('w')
    process = subprocess.Popen([str(DRIVER), str(root), str(path)], cwd=ROOT, stdout=log, stderr=log)
    return process, log, path


def finish(root, process, log):
    wait(lambda: process.poll() is not None, 60)
    log.close()
    assert process.returncode == 0, (process.args, root, list(root.glob('*.log')))
    return json.loads((root / 'result.json').read_text())


def main():
    global DRIVER
    root = Path(tempfile.mkdtemp(prefix='keyed-stages-', dir=OUT)).resolve()
    frozen = root / 'keyed-driver'
    frozen.write_bytes(DRIVER.read_bytes())
    frozen.chmod(0o700)
    DRIVER = frozen
    binary = sha(frozen)
    inputs = {
        'a': [{'k': None if i % 7 == 0 else i % 5, 'v': 0 if i % 6 == 0 else i + 1} for i in range(14)],
        'b': [{'k': None if i % 5 == 0 else (i * 2) % 6, 'v': i - 3} for i in range(12)],
    }
    checks = []
    for backend in ['memory', 'disk']:
        for phase in ['inflight', 'prepared', 'committed', 'final']:
            case = root / f'{backend}-{phase}'
            case.mkdir()
            setup = []
            for name, rows in inputs.items():
                path = case / f'{name}.json'
                path.write_text(''.join(json.dumps(row) + '\n' for row in rows))
                setup.append(f"CREATE TABLE {name}(k BIGINT,v BIGINT) WITH('connector'='filesystem','path'='{path}','format'='json');")
            query = QUERIES[phase == 'final']
            request = {'sql': ''.join(setup) + query, 'backend': backend,
                       'parallelism': 3, 'phase': phase, 'cut_after': 7}
            p, log, _ = invoke(case, request, 'first')
            try:
                def gate_ready():
                    assert p.poll() is None, (case, (case / 'first.log').read_text())
                    path = case / 'gate.json'
                    return json.loads(path.read_text()) if path.exists() else None
                gate = wait(gate_ready)
                observed = cut(gate['location'])
                (case / 'observed-cut.json').write_bytes(Path(gate['location']).read_bytes())
                selected = cut(case / (case / 'LATEST').read_text())
                immutable = states(selected['state'])
                assert gate['pid'] == p.pid
                proc = Path('/proc') / str(p.pid)
                assert sha(proc / 'exe') == binary
                assert (proc / 'cmdline').read_bytes().split(b'\0')[:-1] == [str(a).encode() for a in p.args]
                p.kill()
                assert p.wait(timeout=15) == -9
                killed = {'pid': p.pid, 'argv': p.args, 'executable_sha256': binary}
            finally:
                if p.poll() is None:
                    assert sha(Path('/proc') / str(p.pid) / 'exe') == binary
                    p.kill()
                    p.wait(timeout=15)
                log.close()
            if phase in ['inflight', 'prepared']:
                assert selected['processed'] == 0 and gate['processed'] > 0
            elif phase == 'committed':
                assert selected['processed'] == gate['processed'] > 0
                assert any(s['pending'] for s in selected['sources'])
                assert any(s['state']['offset'] > s['delivered'] for s in selected['sources'])
            else:
                assert selected['final_cut'] and all(s['ended'] for s in selected['sources'])
                for name in inputs:
                    (case / f'{name}.json').unlink()
            working = list(case.rglob('*.redb'))
            assert bool(working) == (backend == 'disk')
            for path in working:
                path.write_bytes(b'discarded uncommitted working cache')
            later = {'backend': 'disk' if backend == 'memory' else 'memory', 'parallelism': 5}
            new, output, _ = invoke(case, later, 'resume')
            result = finish(case, new, output)
            assert result['processed'] == sum(map(len, inputs.values()))
            materialized, count = physical([result['output']])
            rows = collections.Counter(tuple(map(scalar, row)) for row in result['rows'])
            assert materialized == rows and count == result['changes']
            assert all(sha(p) == h for p, h in immutable.items())
            final = cut(result['latest'])
            states(final['state'])
            assert all(s['parallelism'] in [1, 3 if phase == 'final' else 5] for s in final['state']['stages'])
            assert any(len({owner for _, owner in groups}) > 1 for groups in result['group_owners'])
            for stage, groups in zip(final['state']['stages'], result['group_owners']):
                for group, owner in groups:
                    assert owner == (group * 5 // 8 if stage['parallelism'] > 1 else 0)
            before = sha(result['output'])
            replay, output, _ = invoke(case, {'backend': backend, 'parallelism': 2}, 'replay')
            repeated = finish(case, replay, output)
            assert repeated['rows'] == result['rows'] and sha(result['output']) == before
            assert repeated['latest'] == result['latest']
            checks.append({'case': f'{backend}-{phase}', 'scope': 'keyed component fixture', 'query': query,
                           'gate': gate, 'observed': observed, 'selected': selected, 'killed': killed,
                           'working_caches_discarded': [str(p) for p in working], 'result': result,
                           'final': final, 'replay': repeated, 'immutable_states_sha256': immutable})
            print('keyed component failure/rescale passed:', backend, phase, flush=True)
    report = {'status': 'passed', 'scope': 'keyed state component only; no public SQL/Worker parallel execution claim',
              'full_goal_complete': False, 'driver_sha256': binary, 'driver_path':str(frozen), 'evidence_root': str(root), 'inputs': inputs, 'checks': checks}
    (OUT / 'keyed-stages-acceptance.json').write_text(json.dumps(report, indent=2) + '\n')


if __name__ == '__main__':
    main()
