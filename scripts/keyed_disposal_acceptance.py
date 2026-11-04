#!/usr/bin/env python3
"""Keyed global decision retention, manual disposal and gapped recovery."""
import collections
import json
import signal
import tempfile
import time
from pathlib import Path

from keyed_worker_acceptance import Fleet, Api, ROOT, OUT, ObservationExpired, wait, sql, verify, decision, request, sha
from durable_keyed_acceptance import ObservedApi, journal


def coordinator(f, data, attempts=5, address='127.0.0.1:0'):
    args = ['start', '--keyed-stages', '--key-groups', '8', '--durable-jobs',
            '--restart-attempts', str(attempts), '--restart-delay-ms', '100',
            '--web-address', address, '--data-dir', str(data)]
    for url in f.urls:
        args += ['--worker', url]
    p, url = f.start(*args)
    return p, ObservedApi(url, p)


def lineage_dir(data, job):
    return data / 'checkpoints' / job / 'keyed-change-task'


def decisions(directory):
    found = []
    for path in sorted(directory.glob('keyed-sql-*.json')):
        # Release receipts share the keyed-sql- prefix but are not decisions;
        # identity is a pointer file as well.
        if path.name.startswith(('keyed-sql-release-', 'keyed-sql-identity')):
            continue
        d = decision(str(path))
        found.append((d['round']['epoch'], d['round']['kind'], path))
    return found


def tombstones(directory):
    found = {}
    for path in sorted(directory.glob('keyed-retired-*.json')):
        envelope = json.loads(path.read_text())
        r = json.loads(envelope['payload'])
        assert envelope['version'] == 1 and r['version'] == 1
        assert r['profile'] == 'sql_keyed_change_stages_retired'
        assert r['kind'] in ('checkpoint', 'savepoint', 'stop')
        assert r['epoch'] == int(path.stem.split('-')[-1])
        found[r['epoch']] = r
    return found


def snapshot_location(operation):
    """Control receipts carry the completed snapshot in a nested object."""
    assert operation.get('snapshot'), operation
    return operation['snapshot']['location']


def state_files(directory):
    return [p for p in directory.rglob('state-*.jsonl')]


def disposed_receipts(directory):
    return sorted(directory.glob('keyed-disposal-*.complete.json'))


def main():
    root = Path(tempfile.mkdtemp(prefix='keyed-disposal-', dir=OUT))
    print('acceptance_root', root, flush=True)
    f = None
    checks = []
    try:
        f = Fleet(root)
        data = root / 'data'
        coor, api = coordinator(f, data)
        session = api('/sql/sessions', {})['id']
        text = sql(root, 'memory', generated=True).replace("'number-of-rows'='200',", '')
        text = text.replace("SET 'lume.memory.limit'='201326592';",
                            "SET 'lume.memory.limit'='201326592';SET 'execution.checkpointing.interval'='300 ms';")
        reply = api('/sql/sessions/' + session + '/statements', {'sql': text}, 202)
        assert len(reply['job_ids']) == 1, reply
        job = reply['job_ids'][0]
        directory = lineage_dir(data, job)

        wait(lambda: api.job(job) if int(api.job(job)['metrics']['input_rows']) >= 10 else None)
        # Periodic retention keeps the newest three checkpoints plus every
        # manual decision; retired epochs leave strict tombstones behind.
        wait(lambda: tombstones(directory) if len(tombstones(directory)) >= 2 else None, 90)
        live = decisions(directory)
        periodic = [e for e, kind, _ in live if kind == 'checkpoint']
        assert periodic and all(e > max(tombstones(directory)) for e in periodic), (live, tombstones(directory))
        for epoch in tombstones(directory):
            assert not (directory / f'keyed-sql-{epoch:020}.json').exists()
            assert not (directory / f'keyed-sql-release-{epoch:020}.json').exists()
        # The tombstone is written just before the runtime reports the cleanup
        # to the view, so the view converges a moment later; wait for it instead
        # of sampling once. Periodic checkpoints every 300 ms also keep adding
        # new live decisions, so both sets are read in the same predicate.
        def view_after_retention():
            current = api.job(job)
            listed = {p['location'] for p in current['checkpoints']}
            live = {str(p) for _, _, p in decisions(directory)}
            return current if listed <= live else None
        view = wait(view_after_retention, 30)
        listed = {p['location'] for p in view['checkpoints']}
        live_locations = {str(p) for _, _, p in decisions(directory)}
        assert listed <= live_locations, {
            'extra': sorted(listed - live_locations),
            'live': sorted(live_locations),
            'view': [(p['id'], p['kind'], p['location']) for p in view['checkpoints']],
        }
        checkpoint_cleanup = view['checkpoint_cleanup']
        assert checkpoint_cleanup and int(checkpoint_cleanup['unlinked_files']) > 0, checkpoint_cleanup
        wait(lambda: api.job(job) if int(api.job(job)['metrics']['input_rows']) > 20 else None)
        checks.append({'case': 'periodic-retention-with-tombstones-and-live-view',
                       'live': [(e, k, str(p)) for e, k, p in live],
                       'tombstones': {str(k): v for k, v in tombstones(directory).items()},
                       'cleanup': checkpoint_cleanup})
        print('passed', checks[-1]['case'], flush=True)

        first = api.snapshot(job, 'savepoint')
        second = api.snapshot(job, 'savepoint')
        latest_before = max(decisions(directory))[0]
        assert first['snapshot_id'] < second['snapshot_id'] <= latest_before
        # Live manual disposal of a non-latest savepoint under the lineage
        # maintenance lock while the keyed writer keeps running.
        receipt = request(api.url + '/api/v1/checkpoints/dispose', {'location': snapshot_location(first)}, 200, 'release-first')
        assert receipt['checkpoint_id'] == str(first['snapshot_id'])
        assert int(receipt['reclaimed_files']) >= 1
        first_dir = Path(snapshot_location(first)).parent
        assert first_dir == directory
        assert not Path(snapshot_location(first)).exists()
        assert tombstones(directory)[first['snapshot_id']]['kind'] == 'savepoint'
        replay = request(api.url + '/api/v1/checkpoints/dispose', {'location': snapshot_location(first)}, 200, 'release-first')
        assert replay['completed_at'] == receipt['completed_at']
        # Only the latest decision is protected; wait for the next periodic
        # checkpoint so the second savepoint is no longer the newest decision.
        wait(lambda: max(decisions(directory))[0] > second['snapshot_id'], 30)
        request(api.url + '/api/v1/checkpoints/dispose', {'location': snapshot_location(second)}, 200, 'release-second')
        # A key is bound to one decision; the latest decision and periodic
        # kinds are never disposable.
        request(api.url + '/api/v1/checkpoints/dispose', {'location': snapshot_location(second)}, 409, 'release-first')
        latest_location = str((directory / f'keyed-sql-{max(decisions(directory))[0]:020}.json'))
        request(api.url + '/api/v1/checkpoints/dispose', {'location': latest_location}, 409, 'deny-latest')
        periodic_location = str(directory / f'keyed-sql-{sorted(e for e, k, _ in decisions(directory) if k == "checkpoint")[0]:020}.json')
        request(api.url + '/api/v1/checkpoints/dispose', {'location': periodic_location}, 400, 'deny-periodic')
        view = api.job(job)
        assert snapshot_location(first) not in {p['location'] for p in view['checkpoints']}
        assert snapshot_location(second) not in {p['location'] for p in view['checkpoints']}
        wait(lambda: api.job(job) if int(api.job(job)['metrics']['input_rows']) > 30 else None)
        checks.append({'case': 'live-manual-disposal-receipts-and-refusals',
                       'first': first, 'second': second, 'receipt': receipt,
                       'receipts': [str(p) for p in disposed_receipts(directory)]})
        print('passed', checks[-1]['case'], flush=True)

        # Coordinator loss recovers the same Job across the maintained gaps.
        journal(data, job)
        before = api.job(job)
        old_url = api.url
        f.signal(coor, signal.SIGKILL)
        coor.wait(timeout=10)
        coor, api = coordinator(f, data, address=old_url.split('://', 1)[1])
        assert api.url == old_url
        after = wait(lambda: api.job(job) if api.job(job)['state'] == 'running' and
                     int(api.job(job)['metrics']['input_rows']) > int(before['metrics']['input_rows']) else None, 120)
        assert after['restart_count'] == 1
        checks.append({'case': 'same-job-recovery-across-retired-epochs',
                       'before': before, 'after': after})
        print('passed', checks[-1]['case'], flush=True)

        # One manual savepoint survives until the job stops, then the offline
        # CLI reclaims it through the local writer lease: no live maintenance
        # handle owns the lineage of a terminal job.
        third = api.snapshot(job, 'savepoint')
        stop = api.snapshot(job, 'stop')
        stopped = wait(lambda: api.job(job, 'stopped'), 90)
        verify(stopped, True)
        import subprocess
        result = subprocess.run([str(f.binary), 'checkpoint', 'dispose', '--from', snapshot_location(third),
                                 '--request-key', 'offline-third'], cwd=ROOT, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, (result.stdout, result.stderr)
        payload = json.loads(result.stdout)
        assert payload['state'] == 'disposed' and payload['checkpoint_id'] == str(third['snapshot_id'])
        assert not Path(snapshot_location(third)).exists()
        assert tombstones(directory)[third['snapshot_id']]['kind'] == 'savepoint'
        # The terminal job view keeps its history minus the disposed point.
        history = api.job(job)
        assert snapshot_location(third) not in {p['location'] for p in history['checkpoints']}
        verify(history, True)
        checks.append({'case': 'offline-cli-disposal-after-stop', 'decision': third,
                       'receipt': payload, 'job': history,
                       'tombstones': {str(k): v for k, v in tombstones(directory).items()}})
        print('passed', checks[-1]['case'], flush=True)
        summary = {'status': 'passed',
                   'scope': 'keyed retention and manual disposal; not complete P0-P7',
                   'root': str(root), 'checks': checks,
                   'fleet': json.loads((root / 'fleet.json').read_text())}
        (ROOT / 'test-results/keyed-disposal-summary.json').write_text(json.dumps(summary, indent=2))
        print(json.dumps({'status': 'passed',
                          'scope': 'keyed retention and manual disposal; not complete P0-P7',
                          'checks': [c['case'] for c in checks]}, indent=2), flush=True)
    finally:
        if f is not None:
            f.close()
        print('fleet closed', flush=True)


if __name__ == '__main__':
    try:
        main()
    except ObservationExpired as expired:
        print('observation expired; fleet kept for diagnosis:', expired, flush=True)
        raise
