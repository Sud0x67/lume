#!/usr/bin/env python3
"""Actual pre-native30 binaries, root pinning and version fences; no mocked caps."""
import json
from pathlib import Path
import select
import signal
import subprocess
import tempfile

from worker_stages_acceptance import Api, sql, wait, verify, request, ROOT, OUT
from durable_stages_acceptance import DurableFleet, journals
from durable_stages_interop import HistoricalFleet
import durable_stages_interop
from change_task_acceptance import sha

OLD = OUT / 'lume-pre-admission-fencing'


def old_coordinator(f, state, reject=False):
    args = [str(OLD), 'start', '--change-stages', '--durable-jobs', '--data-dir', str(state),
            '--web-address', '127.0.0.1:0', *[a for url in f.urls for a in ['--worker', url]]]
    if reject:
        before = {str(p): sha(p) for p in state.rglob('*.json')}
        result = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=30)
        assert result.returncode != 0 and 'version' in result.stderr, result
        assert before == {str(p): sha(p) for p in state.rglob('*.json')}
        return {'argv': args, 'returncode': result.returncode, 'stderr': result.stderr, 'json_sha256': before}
    index = len(f.processes)
    log = (f.root / f'process-{index}.log').open('w')
    f.logs.append(log)
    p = subprocess.Popen(args, cwd=ROOT, stdout=subprocess.PIPE, stderr=log, text=True)
    f.processes.append(p)
    assert select.select([p.stdout], [], [], 25)[0], ('startup', args, p.poll())
    line = p.stdout.readline().strip()
    assert line.startswith('Lume Console '), line
    assert sha(Path('/proc') / str(p.pid) / 'exe') == sha(OLD)
    (f.root / f'process-{index}.json').write_text(json.dumps({'pid': p.pid, 'argv': args, 'sha256': sha(OLD)}))
    return p, line.split('Lume Console ')[1]


def shutdown(p):
    assert p.poll() is None
    p.send_signal(signal.SIGINT)
    assert p.wait(timeout=20) == 0


def main():
    root = Path(tempfile.mkdtemp(prefix='admission-interop-', dir=OUT)).resolve()
    checks = []
    assert sha(OLD) == json.loads((OUT / 'durable-stages-summary.json').read_text())['binary_sha256']
    f = DurableFleet(root / 'fleet')
    try:
        state = root / 'historical-root'
        old, url = old_coordinator(f, state)
        api = Api(url)
        job = api.submit(sql(120, 16))
        wait(lambda: api.job(job) if int(api.job(job)['metrics']['input_rows']) >= 8 else None)
        api.saved(job, 'stop')
        stopped = wait(lambda: api.job(job, 'stopped'))
        verify(stopped)
        f.idle()
        before = journals(state, job)
        shutdown(old)
        _, newer = f.coordinator(state, profile=30)
        api = Api(newer)
        assert not api('/cluster')['capabilities']['admission_fencing']
        assert api.job(job)['state'] == 'stopped'
        restored = api('/jobs/restore', {'location': stopped['checkpoints'][-1]['location']}, 202)
        resumed = wait(lambda: api.job(restored['job_ids'][0], 'succeeded'))
        verify(resumed)
        assert all(not p['attempt_id'].startswith('a30-') for p in resumed['placements'])
        after = journals(state, resumed['id'])
        f.idle()
        checks.append({'case': 'actual-old-root-stays-legacy29-on-new-default', 'old_sha256': sha(OLD),
                       'old': stopped, 'before': before, 'resumed': resumed, 'after': after})

        fresh = root / 'new-root'
        coor, url = f.coordinator(fresh, profile=30)
        api = Api(url)
        job = api.submit(sql(8, 16))
        done = wait(lambda: api.job(job, 'succeeded'))
        verify(done)
        f.idle()
        shutdown(coor)
        rejection = old_coordinator(f, fresh, reject=True)
        checks.append({'case': 'actual-old-coordinator-rejects-job7', 'job': done, 'rejection': rejection})

        empty = root / 'new-sql-only'
        coor, url = f.coordinator(empty, profile=30)
        session = Api(url)('/sql/sessions', {})
        shutdown(coor)
        rejection = old_coordinator(f, empty, reject=True)
        checks.append({'case': 'actual-old-coordinator-rejects-sql6-before-job', 'session': session, 'rejection': rejection})
    finally:
        f.close()

    # The accepted D91 binary is a genuine Worker29-only implementation.
    durable_stages_interop.OLD = OLD
    f = HistoricalFleet(root / 'old-workers')
    try:
        args = [str(ROOT / 'target/debug/lume'), 'start', '--change-stages', '--worker', f.urls[0]]
        rejection = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=20)
        assert rejection.returncode != 0 and request(f.urls[0] + '/rpc/v1/info')['active_tasks'] == 0
        _, url = f.coordinator(root / 'explicit-legacy', profile=29)
        api = Api(url)
        job = api.submit(sql(8, 16))
        done = wait(lambda: api.job(job, 'succeeded'))
        verify(done)
        f.idle()
        checks.append({'case': 'actual-old-workers-need-explicit-legacy-selection', 'old_sha256': sha(OLD),
                       'rejection': {'argv': args, 'stderr': rejection.stderr, 'returncode': rejection.returncode}, 'done': done})
    finally:
        f.close()
    report = {'status': 'passed', 'binary_sha256': sha(ROOT / 'target/debug/lume'),
              'evidence_root': str(root), 'checks': checks}
    (OUT / 'admission-fencing-interop.json').write_text(json.dumps(report, indent=2) + '\n')
    print('admission fencing historical interoperability passed:', len(checks), flush=True)


if __name__ == '__main__':
    main()
