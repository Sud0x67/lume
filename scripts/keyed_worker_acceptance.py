#!/usr/bin/env python3
"""Public SQL through frozen Worker32 processes, cuts, rescale and real death.

An observation deadline keeps the owned fleet alive for diagnosis. It never
restarts an unobserved process. STOP explicitly ends such a diagnostic hold.
"""
import collections
import hashlib
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

from change_task_acceptance import ROOT, OUT, physical, sha
from worker_stages_acceptance import expected


class ObservationExpired(Exception):
    pass


def wait(fn, seconds=60):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        value = fn()
        if value:
            return value
        time.sleep(.05)
    raise ObservationExpired(str(fn))


def request(url, body=None, status=200, key=None):
    headers = {'Content-Type': 'application/json'}
    if key:
        headers['Idempotency-Key'] = key
    req = urllib.request.Request(url, data=None if body is None else json.dumps(body).encode(), headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=15) as response:
            value = json.load(response)
            assert response.status == status, (url, response.status, value)
            return value
    except urllib.error.HTTPError as error:
        value = json.load(error)
        assert error.code == status, (url, error.code, value)
        return value


class Fleet:
    def __init__(self, root):
        self.root = root
        self.binary = root / 'lume'
        self.binary.write_bytes((ROOT / 'target/debug/lume').read_bytes())
        self.binary.chmod(0o700)
        self.digest = sha(self.binary)
        self.processes, self.records, self.logs, self.urls = [], [], [], []
        self.workers = []
        for _ in range(4):
            p, url = self.start('worker', '--rpc-address', '127.0.0.1:0', '--slots', '8', '--memory-bytes', '2147483648')
            self.workers.append(p)
            self.urls.append(url)

    def start(self, *args):
        log = (self.root / f'process-{len(self.processes)}.log').open('w')
        self.logs.append(log)
        argv = [str(self.binary), *args]
        p = subprocess.Popen(argv, cwd=ROOT, stdout=subprocess.PIPE, stderr=log, text=True)
        self.processes.append(p)
        if not select.select([p.stdout], [], [], 25)[0]:
            raise ObservationExpired(f'startup {p.pid}')
        line = p.stdout.readline().strip()
        prefix = 'Lume Worker ' if args[0] == 'worker' else 'Lume Console '
        assert line.startswith(prefix), (line, p.poll(), argv)
        url = line[len(prefix):]
        record = {'pid': p.pid, 'url': url, 'argv': argv, 'sha256': self.digest,
                  'start_ticks': Path(f'/proc/{p.pid}/stat').read_text().rsplit(')', 1)[1].split()[19]}
        self.records.append(record)
        self.save()
        return p, url

    def save(self):
        (self.root / 'fleet.json').write_text(json.dumps(self.records, indent=2))

    def coordinator(self, data):
        args = ['start', '--keyed-stages', '--key-groups', '8', '--data-dir', str(data), '--web-address', '127.0.0.1:0']
        for url in self.urls:
            args += ['--worker', url]
        p, url = self.start(*args)
        return p, Api(url)

    def signal(self, p, sig):
        if p.poll() is not None:
            return
        record = next(r for r in self.records if r['pid'] == p.pid)
        fd = os.pidfd_open(p.pid)
        try:
            proc = Path('/proc') / str(p.pid)
            assert sha(proc / 'exe') == record['sha256']
            assert (proc / 'cmdline').read_bytes().split(b'\0')[:-1] == [s.encode() for s in record['argv']]
            assert (proc / 'stat').read_text().rsplit(')', 1)[1].split()[19] == record['start_ticks']
            signal.pidfd_send_signal(fd, sig)
            record.setdefault('signals', []).append(int(sig))
            self.save()
        finally:
            os.close(fd)

    def idle(self):
        def poll():
            infos = [request(u + '/rpc/v32/info')['worker'] for u in self.urls]
            return infos if all(i['active_tasks'] == 0 and i['reserved_bytes'] == 0 for i in infos) else None
        return wait(poll, 40)

    def close(self):
        for p in reversed(self.processes):
            self.signal(p, signal.SIGINT)
        for p in self.processes:
            try:
                p.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.signal(p, signal.SIGKILL)
                p.wait(timeout=10)
        for record in self.records:
            record['exit_code'] = next(p.returncode for p in self.processes if p.pid == record['pid'])
        self.save()
        for log in self.logs:
            log.close()


class Api:
    def __init__(self, url):
        self.url = url

    def __call__(self, path, body=None, status=200, key=None):
        return request(self.url + '/api/v1' + path, body, status, key)

    def submit(self, sql):
        session = self('/sql/sessions', {})
        reply = self('/sql/sessions/' + session['id'] + '/statements', {'sql': sql}, 202)
        assert len(reply['job_ids']) == 1, reply
        return reply['job_ids'][0]

    def job(self, job_id, state=None):
        job = self('/jobs/' + job_id)
        if state != 'failed':
            assert job['state'] != 'failed', job
        return job if state is None or job['state'] == state else None

    def operation(self, op_id):
        def poll():
            op = self('/operations/' + op_id)
            assert op['state'] not in ('failed', 'cancelled'), op
            return op if op['state'] in ('succeeded', 'completed') else None
        return wait(poll, 90)

    def snapshot(self, job_id, action):
        reply = self('/jobs/' + job_id + '/actions', {'action': action}, 202)
        return self.operation(reply['id'])


QUERY = ('WITH q AS(SELECT k,SUM(v) AS n FROM a GROUP BY k) '
         'SELECT COALESCE(q.k,b.k) AS k,COUNT(*) AS n,SUM(q.n) AS total '
         'FROM q FULL JOIN b ON q.k=b.k GROUP BY COALESCE(q.k,b.k)')


def sql(root, backend='memory', parallelism=3, generated=False):
    settings = (f"SET 'parallelism.default'='{parallelism}';SET 'lume.memory.limit'='201326592';"
                f"SET 'lume.state.backend'='{backend}';SET 'lume.state.cache.bytes'='65536';")
    if generated:
        ddl = ''.join(f"CREATE TABLE {n}(id BIGINT,k AS id%4,v AS CAST(1 AS BIGINT)) WITH('connector'='datagen','number-of-rows'='200','rows-per-second'='8');" for n in ('a', 'b'))
    else:
        (root / 'a.json').write_text('{"k":1,"v":10}\n{"k":1,"v":20}\n{"k":2,"v":7}\n{"k":null,"v":0}\n')
        (root / 'b.json').write_text('{"k":1,"v":3}\n{"k":3,"v":4}\n{"k":null,"v":9}\n')
        ddl = ''.join(f"CREATE TABLE {n}(k BIGINT,v BIGINT) WITH('connector'='filesystem','path'='{root}/{n}.json','format'='json');" for n in ('a', 'b'))
    return settings + ddl + QUERY


def decision(location):
    envelope = json.loads(Path(location).read_text())
    assert envelope['profile'] == 'sql_keyed_change_stages_manifest'
    assert hashlib.sha256(envelope['payload'].encode()).hexdigest() == envelope['sha256']
    d = json.loads(envelope['payload'])
    assert d['profile'] == 'sql_keyed_change_stages'
    assert len(d['prepared']) == len(d['round']['participants'])
    groups = collections.defaultdict(list)
    owners = collections.defaultdict(set)
    for p in d['prepared']:
        assert p['participant'] == d['round']['participants'][p['participant']['task_id']]
        if 'owner' in p['state']:
            s = p['state']['owner']
            owner = s['state']['owner']
            par = s['state']['parallelism']
            owners[s['stage']].add(owner)
            for group in s['state']['groups']:
                g = group['key_group']
                assert group['owner'] == owner == g * par // 8
                groups[s['stage']].append(g)
    # Untouched groups have no state artifact. Their ownership is still fixed
    # by the complete canonical owner set, including owners with empty state.
    par = d['round']['parallelism']
    assert owners and all(ids == set(range(par)) for ids in owners.values())
    assert all(len(gs) == len(set(gs)) for gs in groups.values())
    return d


def verify(job, generated=False):
    point = job['checkpoints'][-1]
    d = decision(point['location'])
    sources = [p['state']['source']['cut'] for p in d['prepared'] if 'source' in p['state']]
    assert all(s['state']['offset'] == s['delivered'] for s in sources)
    a, b = [s['delivered'] for s in sources]
    rows, count = physical(job['output_files'])
    want = expected(a, b) if generated else collections.Counter({(None, 2, 0): 1, (2, 1, 7): 1, (3, 1, None): 1, (1, 1, 30): 1})
    assert rows == want, (rows, want, a, b)
    assert collections.Counter(tuple(None if v is None else int(v) for v in row) for row in job['rows']) == rows
    output = next(p['state']['stage']['output'] for p in d['prepared'] if 'stage' in p['state'] and p['state']['stage']['output'])
    assert count == int(job['metrics']['output_rows']) == output['flow']['count']
    assert int(job['metrics']['input_rows']) == a + b
    assert job['key_groups'] == 8 and job['checkpoint_scope'] == 'keyed_stage_aligned'
    assert Path(point['location']).with_name(f"keyed-sql-release-{d['round']['epoch']:020}.json").is_file()
    return d


def main():
    root = Path(tempfile.mkdtemp(prefix='keyed-worker-', dir=OUT))
    print('acceptance_root', root, flush=True)
    f, checks = None, []
    try:
        f = Fleet(root)
        coordinator, api = f.coordinator(root / 'data')
        cap = api('/cluster')['capabilities']
        assert cap['execution_layout'] == 'keyed_stages' and cap['key_groups'] == 8
        assert cap['distributed'] and cap['admission_fencing'] and not cap['durable_jobs']
        for backend, p in [('memory', 3), ('disk', 5)]:
            text = sql(root, backend, p)
            before = [request(u + '/rpc/v32/info')['worker'] for u in f.urls]
            explain = api('/sql/explain', {'sql': text})['plans'][0]
            assert explain['execution']['layout'] == 'keyed_stages'
            assert len([n for n in explain['nodes'] if 'Owner' in n['label']]) == p * 3
            assert [request(u + '/rpc/v32/info')['worker'] for u in f.urls] == before
            job_id = api.submit(text)
            job = wait(lambda: api.job(job_id, 'succeeded'), 90)
            (root / f'file-{backend}-p{p}.json').write_text(json.dumps(job, indent=2))
            d = verify(job)
            assert len(job['placements']) == 2 + 3 * (p + 1)
            assert len({t['process_id'] for t in job['placements']}) == 4
            assert d['round']['parallelism'] == p
            assert job['metrics']['state_logical_bytes'] != '0'
            if backend == 'disk':
                assert job['metrics']['state_disk_bytes'] != '0'
            checks.append({'case': f'public-file-{backend}-p{p}', 'job': job})
            f.idle()
            print('passed', checks[-1]['case'], flush=True)

        job_id = api.submit(sql(root, 'disk', generated=True))
        wait(lambda: api.job(job_id) if int(api.job(job_id)['metrics']['input_rows']) >= 10 else None)
        savepoint = api.snapshot(job_id, 'savepoint')
        stop = api.snapshot(job_id, 'stop')
        job = wait(lambda: api.job(job_id, 'stopped'), 90)
        d = verify(job, True)
        assert d['round']['kind'] == 'stop'
        assert savepoint['snapshot_id'] and stop['snapshot_id'] and savepoint['snapshot_id'] != stop['snapshot_id']
        f.idle()
        location = job['checkpoints'][-1]['location']
        body = {'location': location, 'parallelism': 5}
        restore = api('/jobs/restore', body, 202, 'rescale-3-to-5')
        assert api('/jobs/restore', body, 202, 'rescale-3-to-5')['id'] == restore['id']
        api('/jobs/restore', {'location': location, 'parallelism': 3}, 409, 'rescale-3-to-5')
        resumed = restore['job_id']
        api.operation(restore['id'])
        wait(lambda: api.job(resumed) if int(api.job(resumed)['metrics']['input_rows']) > int(job['metrics']['input_rows']) else None)
        api.snapshot(resumed, 'stop')
        after = wait(lambda: api.job(resumed, 'stopped'), 90)
        restored = verify(after, True)
        assert restored['round']['parallelism'] == 5
        assert len(after['placements']) == 20
        assert not {t['attempt_id'] for t in job['placements']} & {t['attempt_id'] for t in after['placements']}
        checks.append({'case': 'public-stop-restore-rescale-3-to-5', 'before': job, 'after': after,
                       'savepoint': savepoint, 'stop': stop, 'restore': restore})
        f.idle()
        print('passed', checks[-1]['case'], flush=True)

        # Default restore must now use P5 from the actual decision, not P3
        # from the immutable original SQL submission/configuration.
        restore = api('/jobs/restore', {'location': after['checkpoints'][-1]['location']}, 202)
        api.operation(restore['id'])
        victim_job = restore['job_id']
        live = wait(lambda: api.job(victim_job) if len(api.job(victim_job)['placements']) == 20 else None)
        api.snapshot(victim_job, 'savepoint')
        saved = api.job(victim_job)['checkpoints'][-1]['location']
        victim = f.workers[3]
        assert victim.pid in {p['process_id'] for p in live['placements']}
        f.signal(victim, signal.SIGKILL)
        victim.wait(timeout=10)
        failed = wait(lambda: api.job(victim_job, 'failed'), 60)
        replacement, _ = f.start('worker', '--rpc-address', f.urls[3].split('://', 1)[1], '--slots', '8', '--memory-bytes', '2147483648')
        f.workers[3] = replacement
        f.idle()
        restore = api('/jobs/restore', {'location': saved, 'parallelism': 3}, 202)
        api.operation(restore['id'])
        api.snapshot(restore['job_id'], 'stop')
        after_failure = wait(lambda: api.job(restore['job_id'], 'stopped'), 90)
        verify(after_failure, True)
        checks.append({'case': 'owned-worker-death-and-whole-graph-restore', 'failed': failed, 'restored': after_failure})
        f.idle()
        print('passed', checks[-1]['case'], flush=True)

        restore = api('/jobs/restore', {'location': after_failure['checkpoints'][-1]['location']}, 202)
        api.operation(restore['id'])
        api.snapshot(restore['job_id'], 'savepoint')
        before_death = api.job(restore['job_id'])
        latest = before_death['checkpoints'][-1]['location']
        f.signal(coordinator, signal.SIGKILL)
        coordinator.wait(timeout=10)
        idle_after_lease = f.idle()
        coordinator, api = f.coordinator(root / 'replacement-coordinator')
        assert api('/jobs')['items'] == []
        restore = api('/jobs/restore', {'location': latest, 'parallelism': 5}, 202)
        api.operation(restore['id'])
        api.snapshot(restore['job_id'], 'stop')
        after_death = wait(lambda: api.job(restore['job_id'], 'stopped'), 90)
        verify(after_death, True)
        checks.append({'case': 'owned-coordinator-death-explicit-restore', 'before': before_death,
                       'after': after_death, 'idle_after_lease': idle_after_lease})
        f.idle()
        print('passed', checks[-1]['case'], flush=True)
        (root / 'checks.json').write_text(json.dumps(checks, indent=2))
        summary = {'status': 'passed', 'root': str(root), 'binary_sha256': f.digest,
                   'cases': [c['case'] for c in checks], 'public_parallel_sql_delivered': True,
                   'automatic_restart_delivered': False, 'durable_coordinator_delivered': False,
                   'full_goal_complete': False}
        (root / 'summary.json').write_text(json.dumps(summary, indent=2))
        print(json.dumps(summary), flush=True)
    except ObservationExpired as error:
        (root / 'observation-expired.json').write_text(json.dumps({'error': str(error)}))
        print('LIVE diagnostic hold; inspect fleet.json; create STOP after diagnosis', root, flush=True)
        while not (root / 'STOP').exists():
            time.sleep(1)
        raise
    finally:
        (root / 'checks.json').write_text(json.dumps(checks, indent=2))
        if f:
            f.close()


if __name__ == '__main__':
    main()
