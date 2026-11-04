#!/usr/bin/env python3
"""SIGKILL public SQL tasks, audit real physical changes and old-reader refusal."""
import json
import subprocess
import tempfile
from pathlib import Path
from change_task_acceptance import PHASES, expected, physical, kill_at_gate, restore, sha

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'
DRIVER = ROOT / 'target/debug/examples/change_sql_process'
OLD = OUT / 'lume-pre-change-sql'


def main():
    binary, driver = sha(ROOT / 'target/debug/lume'), sha(DRIVER)
    evidence = Path(tempfile.mkdtemp(prefix='change-sql-process-', dir=OUT))
    checks = []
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
                (directory / table / 'one.json').write_text(''.join(json.dumps({'k': k, 'v': v}) + '\n' for k, v in rows))
        else:
            a = b = [(i, i) for i in range(1, 61)]
        gate = kill_at_gate(directory, kind, phase, driver, DRIVER)
        point = Path(gate['location'])
        cut = json.loads(json.loads(point.read_text())['payload'])
        assert cut['profile'] == 'sql_change_task' and cut['version'] == 2
        assert cut['submission']['plan']['wire_version'] == 9
        for raw, rel in zip(cut['sources']['inputs'], cut['relation']['ports'], strict=True):
            assert raw['state']['offset'] == raw['delivered'] == rel['sequence']
        before = {name: Path(cut['prepared'][name]).exists() for name in ('pending', 'published')} if cut['prepared'] else None
        if phase in ('initial', 'inflight'):
            assert cut['id'] == 1 and cut['sources']['input_rows'] == 0 and not cut['files']
        else:
            assert before == {'pending': phase != 'committed', 'published': phase == 'committed'}
        if phase == 'initial':
            for table in ('a', 'b'):
                (directory / table / 'later.json').write_text('{"k":999,"v":999}\n')
        if phase == 'final_decided':
            for table in ('a', 'b'):
                for path in (directory / table).glob('*.json'):
                    path.unlink()
            with (directory / 'old-cli-rejection.log').open('w') as log:
                old = subprocess.run([str(OLD), 'job', 'restore', '--from', str(point)], cwd=ROOT, stdout=log, stderr=log, timeout=15)
            assert old.returncode != 0
            assert {name: Path(cut['prepared'][name]).exists() for name in ('pending', 'published')} == before
        result = restore(directory, point, directory / 'restore.log', DRIVER)
        actual, count = physical(result['output_files'])
        assert actual == expected(a, b), (phase, actual, expected(a, b))
        assert result['input_rows'] == len(a) + len(b) and result['changes'] == count
        root = Path(cut['sink_root'])
        assert {str(p) for p in root.glob('part-*.json')} == set(result['output_files'])
        assert not list(root.glob('.lume-staging-*/.pending-*'))
        hashes = {p: sha(p) for p in result['output_files']}
        for index in range(2):
            replay = restore(directory, result['latest'], directory / f'final-replay-{index}.log', DRIVER)
            assert replay == result and {p: sha(p) for p in replay['output_files']} == hashes
        if phase == 'final_decided':
            with (directory / 'current-cli-final.log').open('w') as log:
                subprocess.run([str(ROOT / 'target/debug/lume'), 'job', 'restore', '--from', result['latest']], cwd=ROOT, stdout=log, stderr=log, timeout=30, check=True)
            assert {p: sha(p) for p in result['output_files']} == hashes
        checks.append({'phase': phase, 'killed_pid': gate['pid'], 'gate_decision': str(point),
                       'gate_sha256': sha(point), 'cut': cut, 'prepared_paths_before_recovery': before,
                       'result': result, 'physical_changes': count, 'physical_files_sha256': hashes,
                       'expected_rows': [{'row': row, 'count': n} for row, n in expected(a, b).items()]})
        print(phase, 'public SQL SIGKILL: exact materialization and two Final replays passed', flush=True)
    assert sha(ROOT / 'target/debug/lume') == binary and sha(DRIVER) == driver
    (OUT / 'change-sql-process-acceptance.json').write_text(json.dumps({
        'status': 'passed', 'binary_sha256': binary, 'driver_sha256': driver,
        'historical_binary_sha256': sha(OLD), 'evidence_root': str(evidence), 'checks': checks,
    }, indent=2) + '\n')


if __name__ == '__main__':
    main()
