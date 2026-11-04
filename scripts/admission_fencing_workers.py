#!/usr/bin/env python3
"""Real native30 Source/Compute process replacement and durable whole-job recovery."""
import json
from pathlib import Path
import tempfile

from durable_stages_acceptance import DurableFleet, owned_kill
from worker_stages_acceptance import Api, sql, wait, verify, ROOT, OUT
from change_task_acceptance import sha


def main():
    root = Path(tempfile.mkdtemp(prefix='admission-workers-', dir=OUT)).resolve()
    checks = []
    for role, task_id in [('source', 0), ('compute', 3)]:
        f = DurableFleet(root / role / 'fleet')
        try:
            state = root / role / 'coordinator'
            _, url = f.coordinator(state, profile=30)
            api = Api(url)
            job = api.submit(sql(24, 8, 400))
            current = wait(lambda: api.job(job) if int(api.job(job)['metrics']['input_rows']) >= 8 else None)
            assert len(current['placements']) == 5
            placement = next(p for p in current['placements'] if p['task_id'] == task_id)
            index = next(i for i, p in enumerate(f.worker_processes) if p.pid == placement['process_id'])
            killed = owned_kill(f.worker_processes[index], f.main_sha)
            replacement, endpoint = f.start('worker', '--rpc-address', f.urls[index].split('://')[1], '--slots', '2')
            assert endpoint == f.urls[index]
            f.worker_processes[index] = replacement
            done = wait(lambda: api.job(job, 'succeeded'), 150)
            verify(done)
            assert done['metrics']['input_rows'] == '48' and done['restart_count'] >= 1
            assert any(p['process_id'] == replacement.pid for p in done['placements'])
            assert all(p['attempt_id'].startswith('a30-') for p in done['placements'])
            assert set(p['attempt_id'] for p in done['placements']).isdisjoint(p['attempt_id'] for p in current['placements'])
            journal = state / 'checkpoints' / job / 'durable-job.json'
            record = json.loads(journal.read_text())
            assert record['version'] == 7 and record['job']['admission_profile'] == 30
            assert len(record['job']['restarts'][0]['previous_placements']) == 5
            idle = f.idle()
            checks.append({'case': 'automatic-' + role, 'killed': killed, 'replacement_pid': replacement.pid,
                           'before': current, 'done': done, 'journal': record, 'journal_path': str(journal), 'idle': idle})
            print('native30 automatic', role, 'passed', flush=True)
        finally:
            f.close()
    report = {'status': 'passed', 'binary_sha256': sha(ROOT / 'target/debug/lume'),
              'evidence_root': str(root), 'checks': checks}
    (OUT / 'admission-fencing-workers.json').write_text(json.dumps(report, indent=2) + '\n')


if __name__ == '__main__':
    main()
