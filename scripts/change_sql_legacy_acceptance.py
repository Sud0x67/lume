#!/usr/bin/env python3
"""Actual pre-SQL v1 writer -> current native reader -> historical reader."""
import json
import subprocess
import tempfile
from pathlib import Path
from change_task_acceptance import expected, physical, kill_at_gate, restore, sha
ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'
OLD = OUT / 'change-task-v1-driver'
NEW = ROOT / 'target/debug/examples/change_task_process'


def main():
    binary = sha(ROOT / 'target/debug/lume')
    directory = Path(tempfile.mkdtemp(prefix='change-sql-v1-', dir=OUT))
    a = [(1, 2), (1, 2), (2, 4), (None, 5)]
    b = [(1, 3), (3, 9), (None, 6)]
    for name, rows in [('a', a), ('b', b)]:
        (directory / name).mkdir()
        (directory / name / 'one.json').write_text(''.join(json.dumps({'k': k, 'v': v}) + '\n' for k, v in rows))
    gate = kill_at_gate(directory, 'files', 'stop_decided', sha(OLD), OLD)
    point = Path(gate['location'])
    before = sha(point)
    cut = json.loads(json.loads(point.read_text())['payload'])
    assert cut['version'] == 1 and cut['profile'] == 'local_change_task' and 'submission' not in cut
    result = restore(directory, point, directory / 'current-restore.log', NEW)
    actual, count = physical(result['output_files'])
    assert actual == expected(a, b) and count == result['changes']
    latest = json.loads(json.loads(Path(result['latest']).read_text())['payload'])
    assert latest['version'] == 1 and 'submission' not in latest and sha(point) == before
    hashes = {p: sha(p) for p in result['output_files']}
    replay = restore(directory, result['latest'], directory / 'historical-final.log', OLD)
    assert replay == result and {p: sha(p) for p in result['output_files']} == hashes
    assert sha(ROOT / 'target/debug/lume') == binary
    (OUT / 'change-sql-legacy-acceptance.json').write_text(json.dumps({
        'status': 'passed', 'binary_sha256': binary, 'writer_sha256': sha(OLD), 'reader_sha256': sha(NEW),
        'evidence_root': str(directory), 'killed_pid': gate['pid'], 'old_point': str(point), 'old_point_sha256': before,
        'current_final': result['latest'], 'current_final_sha256': sha(result['latest']),
        'result': result, 'physical_files_sha256': hashes,
    }, indent=2) + '\n')
    print('Actual historical native v1 writer -> current reader -> historical Final replay passed', flush=True)


if __name__ == '__main__':
    main()
