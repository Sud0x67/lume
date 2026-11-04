#!/usr/bin/env python3
"""Real Source positions and decided change-log publication across SIGKILL."""
import collections
import hashlib
import json
import subprocess
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'
DRIVER = ROOT / 'target/debug/examples/change_task_process'
PHASES = ('initial', 'inflight', 'decided', 'committed', 'stop_decided', 'final_decided')


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def scalar(value):
    if value == 'Null':
        return None
    if isinstance(value, dict) and set(value) == {'Int'}:
        return value['Int']
    raise AssertionError(value)


def physical(files):
    data = collections.Counter()
    count = 0
    for path in files:
        for line in Path(path).read_text().splitlines():
            record = json.loads(line)
            assert record['version'] == 1
            assert record['op'] in ('+I', '-U', '+U', '-D')
            row = tuple(map(scalar, record['values']))
            data[row] += 1 if record['op'] in ('+I', '+U') else -1
            assert data[row] >= 0, (row, record)
            count += 1
    return +data, count


def expected(a, b):
    """Independent finite full join followed by COUNT(*) and SUM(b.v)."""
    rows = []
    matched = set()
    for key, _ in a:
        partners = [(j, row) for j, row in enumerate(b) if key is not None and row[0] == key]
        if partners:
            for j, partner in partners:
                matched.add(j)
                rows.append((key, partner[1]))
        else:
            rows.append((key, None))
    rows.extend((None, value) for j, (_, value) in enumerate(b) if j not in matched)
    groups = {}
    for key, value in rows:
        count, total, values = groups.get(key, (0, 0, 0))
        groups[key] = count + 1, total + (value or 0), values + (value is not None)
    return collections.Counter({(key, count, total if values else None): 1
                                for key, (count, total, values) in groups.items()})


def kill_at_gate(directory, kind, phase, binary, driver=DRIVER):
    log = directory / 'run.log'
    argv = [str(driver), 'run', str(directory), kind, phase]
    with log.open('w') as output:
        process = subprocess.Popen(argv, cwd=ROOT, stdout=output, stderr=output)
        try:
            deadline = time.monotonic() + 60
            gate = None
            while time.monotonic() < deadline:
                assert process.poll() is None, log.read_text()
                try:
                    gate = json.loads((directory / 'gate.json').read_text())
                    break
                except (FileNotFoundError, json.JSONDecodeError):
                    time.sleep(.025)
            assert gate is not None, ('owned process never reached its fault gate', directory)
            assert gate['pid'] == process.pid and gate['phase'] == phase
            proc = Path('/proc') / str(process.pid)
            assert (proc / 'cmdline').read_bytes().split(b'\0')[:-1] == [s.encode() for s in argv]
            assert sha(proc / 'exe') == binary
            process.kill()
            process.wait(timeout=10)
            assert process.returncode == -9
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=10)
    return gate


def restore(directory, point, log, driver=DRIVER):
    with log.open('w') as output:
        result = subprocess.run([str(driver), 'restore', str(directory), str(point)],
                                cwd=ROOT, stdout=output, stderr=output, timeout=60)
    assert result.returncode == 0, (directory, log.read_text())
    return json.loads((directory / 'result.json').read_text())


def main():
    binary = sha(DRIVER)
    main_sha = sha(ROOT / 'target/debug/lume')
    checks = []
    # Retain immutable decisions, inputs, physical logs and process logs for audit.
    evidence = Path(tempfile.mkdtemp(prefix='change-task-process-', dir=OUT))
    print('Evidence:', evidence, flush=True)
    for phase in PHASES:
        directory = evidence / phase
        directory.mkdir()
        kind = 'files' if phase in ('initial', 'inflight', 'final_decided') else 'datagen'
        if kind == 'files':
            a = [(i, i * 2) for i in range(1, 25)] + [(1, 2), (None, 9)]
            b = [(i, i * 3) for i in range(1, 25)] + [(3, 9), (None, 10)]
            for table, rows in [('a', a), ('b', b)]:
                (directory / table).mkdir()
                (directory / table / 'one.json').write_text(''.join(
                    json.dumps({'k': key, 'v': value}) + '\n' for key, value in rows))
        else:
            a = b = [(i, i) for i in range(1, 61)]
        gate = kill_at_gate(directory, kind, phase, binary)
        point = Path(gate['location'])
        envelope = json.loads(point.read_text())
        assert hashlib.sha256(envelope['payload'].encode()).hexdigest() == envelope['sha256']
        cut = json.loads(envelope['payload'])
        assert cut['profile'] == 'local_change_task' and cut['version'] == 1
        for raw, relation in zip(cut['sources']['inputs'], cut['relation']['ports'], strict=True):
            assert raw['state']['offset'] == raw['delivered'] == relation['sequence']
        before = None
        if phase in ('initial', 'inflight'):
            assert cut['id'] == 1 and cut['sources']['input_rows'] == 0 and not cut['files']
        else:
            assert cut['sources']['input_rows'] > 0 and cut['prepared']
            before = {name: Path(cut['prepared'][name]).exists() for name in ('pending', 'published')}
            assert before == {'pending': phase != 'committed', 'published': phase == 'committed'}
            assert cut['kind'] == {'stop_decided': 'stop', 'final_decided': 'final'}.get(phase, 'checkpoint')
        if phase == 'initial':
            for table in ('a', 'b'):
                (directory / table / 'later.json').write_text('{"k":999,"v":999}\n')
        if phase == 'final_decided':
            assert all(raw['ended'] for raw in cut['sources']['inputs'])
            for table in ('a', 'b'):
                for path in (directory / table).glob('*.json'):
                    path.unlink()
        rejected = []
        if phase == 'final_decided':
            for name, executable in [('current', ROOT / 'target/debug/lume'),
                                     ('historical', OUT / 'lume-pre-change-task')]:
                rejection_log = directory / f'{name}-cli-rejection.log'
                with rejection_log.open('w') as output:
                    response = subprocess.run([str(executable), 'job', 'restore', '--from', str(point)],
                                              cwd=ROOT, stdout=output, stderr=output, timeout=15)
                assert response.returncode != 0, ('legacy CLI admitted a native task profile', name)
                assert {key: Path(cut['prepared'][key]).exists() for key in ('pending', 'published')} == before
                rejected.append({'client': name, 'binary_sha256': sha(executable),
                                 'returncode': response.returncode, 'log': str(rejection_log),
                                 'log_sha256': sha(rejection_log)})
        restored = restore(directory, point, directory / 'restore.log')
        published = {str(p) for p in Path(cut['sink_root']).glob('part-*.json')}
        assert published == set(restored['output_files']), ('undeclared physical output', published, restored)
        for stage in Path(cut['sink_root']).glob('.lume-staging-*'):
            assert not list(stage.glob('.pending-*')), ('unreferenced staging remains', stage)
        actual, count = physical(restored['output_files'])
        want = expected(a, b)
        assert actual == want, (phase, actual - want, want - actual)
        assert count == restored['changes'] and restored['input_rows'] == len(a) + len(b)
        hashes = {p: sha(p) for p in restored['output_files']}
        for index in range(2):
            replay = restore(directory, restored['latest'], directory / f'final-replay-{index}.log')
            assert replay == restored
            assert {p: sha(p) for p in replay['output_files']} == hashes
            assert {str(p) for p in Path(cut['sink_root']).glob('part-*.json')} == published
        checks.append({
            'phase': phase, 'source_kind': kind, 'killed_pid': gate['pid'],
            'gate_decision': str(point), 'gate_decision_sha256': sha(point),
            'prepared_paths_before_recovery': before, 'legacy_cli_rejections': rejected,
            'raw_cut': cut['sources'], 'relation_cut': cut['relation'], 'decision_kind': cut['kind'],
            'result': restored, 'physical_files_sha256': hashes, 'physical_changes': count,
            'expected_materialized': [{'row': row, 'count': n} for row, n in want.items()],
            'run_log': str(directory / 'run.log'), 'run_log_sha256': sha(directory / 'run.log'),
            'restore_log': str(directory / 'restore.log'), 'restore_log_sha256': sha(directory / 'restore.log'),
        })
        print(phase, 'SIGKILL: exact physical changelog and two Final replays passed', flush=True)
    assert sha(DRIVER) == binary and sha(ROOT / 'target/debug/lume') == main_sha
    (OUT / 'change-task-acceptance.json').write_text(json.dumps({
        'status': 'passed', 'scope': 'local Rust task API, append file/datagen Sources and native typed RowOp logs',
        'evidence_root': str(evidence), 'driver_sha256': binary, 'main_binary_sha256': main_sha,
        'checks': checks,
    }, indent=2) + '\n')


if __name__ == '__main__':
    main()
