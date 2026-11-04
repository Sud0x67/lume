#!/usr/bin/env python3
"""Actual native30 processes: delayed admission, held restore I/O and owner recovery."""
import copy
import http.server
import json
import os
from pathlib import Path
import select
import subprocess
import tempfile
import threading
import urllib.error
import urllib.request

from worker_stages_acceptance import Fleet, Api, request, sql, wait, verify, payload, ROOT, OUT
from durable_stages_acceptance import DurableFleet, owned_kill
from change_task_acceptance import sha

VALIDATION_BYTES = 64 * 1024 * 1024


class DelayedDeployment:
    """A real HTTP interposer; never changes a request or an upstream response."""
    def __init__(self, upstream, hold=True, lose_prepare=False):
        self.upstream = upstream
        self.entered = threading.Event()
        self.release = threading.Event()
        self.forwarded = threading.Event()
        self.lock = threading.Lock()
        self.old_id = None
        self.prepares = []
        self.responses = []
        self.prepare_replies = []
        self.lose_prepare = lose_prepare
        proxy = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                self.forward()

            def do_POST(self):
                self.forward()

            def forward(self):
                data = self.rfile.read(int(self.headers.get('Content-Length', 0))) if self.command == 'POST' else None
                body = json.loads(data) if data else None
                held = False
                with proxy.lock:
                    if self.path == '/rpc/v30/tasks/prepare':
                        proxy.prepares.append(body)
                    if self.path == '/rpc/v30/tasks/deploy':
                        d = body['task']
                        attempt = d['placement']['participants'][d['task_id']]['attempt_id']
                        if proxy.old_id is None:
                            proxy.old_id = attempt
                            proxy.deployment = body
                        held = hold and attempt == proxy.old_id
                if held:
                    proxy.entered.set()
                    assert proxy.release.wait(90), 'held deployment was not released'
                try:
                    req = urllib.request.Request(proxy.upstream + self.path, data=data,
                                                 headers={'Content-Type': 'application/json'})
                    with urllib.request.urlopen(req, timeout=30) as reply:
                        code, raw = reply.status, reply.read()
                except urllib.error.HTTPError as error:
                    code, raw = error.code, error.read()
                if self.path == '/rpc/v30/tasks/prepare':
                    with proxy.lock:
                        proxy.prepare_replies.append({'status': code, 'reply': json.loads(raw)})
                        lose = proxy.lose_prepare
                        proxy.lose_prepare = False
                    if lose:
                        self.close_connection = True
                        return
                if held:
                    with proxy.lock:
                        proxy.responses.append({'status': code, 'reply': json.loads(raw)})
                    proxy.forwarded.set()
                try:
                    self.send_response(code)
                    self.send_header('Content-Type', 'application/json')
                    self.send_header('Content-Length', str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                except OSError:
                    pass

        self.server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.server.daemon_threads = True
        self.url = f'http://127.0.0.1:{self.server.server_port}'
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        self.release.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=10)


def identity(d):
    p = d['placement']['participants'][d['task_id']]
    return {'worker_instance': p['worker_instance'], 'coordinator_id': d['placement']['coordinator_id']}


def delayed_retirement(root):
    f = Fleet(root / 'fleet')
    upstream = f.urls[0]
    proxy = DelayedDeployment(upstream)
    try:
        f.urls[0] = proxy.url
        coor, url = f.coordinator(root / 'coordinator', profile=30)
        api = Api(url)
        job = api.submit(sql(8, 16))
        assert proxy.entered.wait(20), 'deployment did not reach proxy'
        assert request(upstream + '/rpc/v1/info')['active_tasks'] == 0
        killed = owned_kill(coor, f.main_sha)
        d = proxy.deployment['task']
        ticket_id = proxy.old_id
        who = identity(d)
        foreign = {**who, 'coordinator_id': 'foreign-owner'}
        request(upstream + f'/rpc/v30/tasks/{ticket_id}/retire', foreign, 409)
        retired = request(upstream + f'/rpc/v30/tasks/{ticket_id}/retire', who)
        assert retired == {'version': 30, 'fenced': True, 'done': True, 'validating': False}, retired
        # A retry may receive a new capability, but the old canonical ID never revives.
        newer = request(upstream + '/rpc/v30/tasks/prepare', proxy.prepares[0])
        assert newer['attempt_id'] != ticket_id
        request(upstream + '/rpc/v30/tasks/deploy', proxy.deployment, 409)
        request(upstream + '/rpc/v29/tasks/deploy', d, 422)
        proxy.release.set()
        assert proxy.forwarded.wait(15)
        assert all(r['status'] == 409 for r in proxy.responses), proxy.responses
        assert not list(Path(d['directory']).rglob('source-genesis/**/*.json'))
        assert request(upstream + '/rpc/v1/info')['active_tasks'] == 0
        # Actual wall-clock expiry, followed by a late heartbeat, cannot renew it.
        wait(lambda: request(upstream + '/rpc/v30/info')['tickets'] == 0, 12)
        late = request(upstream + '/rpc/v30/heartbeat', {'identity': who, 'attempts': [newer['attempt_id']]})
        assert late['renewed'] == 0
        request(upstream + '/rpc/v30/tasks/deploy', proxy.deployment, 409)
        f.idle()
        return {'case': 'retired-ticket-fences-delayed-deploy', 'job': job, 'killed': killed,
                'deployment': proxy.deployment, 'prepare': proxy.prepares[0], 'replacement': newer,
                'retirement': retired, 'late_responses': proxy.responses, 'expired_heartbeat': late}
    finally:
        proxy.close()
        f.close()


# Block the Worker task thread only after a real read of the selected immutable
# manifest. HTTP and lease threads continue. Cancellation cannot fake thread exit.
READ_GATE = r'''
#define _GNU_SOURCE
#include <dlfcn.h>
#include <unistd.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <stdatomic.h>
static _Thread_local int inside;
static atomic_int taken;
static void gate(int fd, ssize_t n) {
 if(n <= 0 || inside || !getenv("LUME_ADMISSION_ARM")) return;
 inside=1;
 char descriptor[80], path[4096], target[4096];
 snprintf(descriptor,sizeof(descriptor),"/proc/self/fd/%d",fd);
 ssize_t size=readlink(descriptor,path,sizeof(path)-1);
 if(size>0){
  path[size]=0;
  int armed=open(getenv("LUME_ADMISSION_ARM"),O_RDONLY);
  ssize_t length=armed<0?-1:read(armed,target,sizeof(target)-1);
  if(armed>=0)close(armed);
  if(length>0){target[length]=0;
   if(strcmp(path,target)==0 && !atomic_exchange(&taken,1)){
    int marker=open(getenv("LUME_ADMISSION_MARKER"),O_WRONLY|O_CREAT|O_TRUNC,0600);
    if(marker>=0){write(marker,path,size);close(marker);}
    while(access(getenv("LUME_ADMISSION_RELEASE"),F_OK)!=0)usleep(10000);
   }
  }
 }
 inside=0;
}
ssize_t read(int fd,void *buf,size_t len){
 ssize_t(*real)(int,void*,size_t)=dlsym(RTLD_NEXT,"read");
 ssize_t n=real(fd,buf,len);gate(fd,n);return n;
}
ssize_t pread64(int fd,void *buf,size_t len,off64_t off){
 ssize_t(*real)(int,void*,size_t,off64_t)=dlsym(RTLD_NEXT,"pread64");
 ssize_t n=real(fd,buf,len,off);gate(fd,n);return n;
}
'''


class ValidationFleet(Fleet):
    def __init__(self, root, hook):
        self.gate_root = root
        self.hook = hook
        super().__init__(root)

    def start(self, *args):
        if args[0] != 'worker':
            return super().start(*args)
        index = len(self.processes)
        log = (self.root / f'process-{index}.log').open('w')
        self.logs.append(log)
        env = {**os.environ, 'LD_PRELOAD': str(self.hook),
               'LUME_ADMISSION_ARM': str(self.root / 'arm'),
               'LUME_ADMISSION_MARKER': str(self.root / f'marker-{index}'),
               'LUME_ADMISSION_RELEASE': str(self.root / 'release')}
        argv = [str(ROOT / 'target/debug/lume'), *args]
        p = subprocess.Popen(argv, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=log, text=True)
        self.processes.append(p)
        assert select.select([p.stdout], [], [], 20)[0], ('startup', argv, p.poll())
        line = p.stdout.readline().strip()
        assert line.startswith('Lume Worker '), line
        url = line.split('Lume Worker ')[1]
        (self.root / f'process-{index}.json').write_text(json.dumps({'pid': p.pid, 'argv': argv, 'url': url, 'environment': env}))
        return p, url


def restore_validation(root, hook):
    f = ValidationFleet(root / 'fleet', hook)
    try:
        coor, url = f.coordinator(root / 'coordinator', profile=30)
        api = Api(url)
        job = api.submit(sql(120, 16))
        wait(lambda: api.job(job) if int(api.job(job)['metrics']['input_rows']) >= 8 else None)
        api.saved(job, 'stop')
        stopped = wait(lambda: api.job(job, 'stopped'))
        decision = verify(stopped)
        f.idle()
        location = Path(stopped['checkpoints'][-1]['location'])
        source_files = {str(p): sha(p) for p in location.parent.rglob('source-genesis/**/*.json')}
        who = {'worker_instance': request(f.urls[0] + '/rpc/v1/info')['instance_id'],
               'coordinator_id': 'validation-owner'}
        spec = decision['spec']
        # Capture the exact production spec hash from a normal prepare, without
        # copying the Rust serialization into this harness.
        proxy = DelayedDeployment(f.urls[0])
        try:
            _, capture_url = f.coordinator(root / 'capture', urls=[proxy.url, *f.urls[1:]], profile=30)
            capture_api = Api(capture_url)
            restore = capture_api('/jobs/restore', {'location': str(location)}, 202)
            assert proxy.entered.wait(20)
            d = copy.deepcopy(proxy.deployment['task'])
            r = copy.deepcopy(proxy.prepares[0])
            # Cancel before the held request can arrive, then wait for true retirement.
            op = capture_api('/jobs/' + restore['job_ids'][0] + '/actions', {'action': 'cancel'}, 202)
            cancelled = wait(lambda: capture_api.job(restore['job_ids'][0], 'cancelled'))
            proxy.release.set()
            assert proxy.forwarded.wait(15)
            assert all(v['status'] == 409 for v in proxy.responses)
            f.idle()
        finally:
            proxy.close()
        assert d['spec'] == spec
        r.update(identity=who, request_id='validation-request')
        ticket = request(f.urls[0] + '/rpc/v30/tasks/prepare', r)
        d['placement']['coordinator_id'] = who['coordinator_id']
        d['placement']['participants'][0].update(worker_instance=who['worker_instance'], attempt_id=ticket['attempt_id'])
        (f.root / 'arm').write_text(str(location))
        accepted = request(f.urls[0] + '/rpc/v30/tasks/deploy', {'version': 30, 'task': d})
        wait(lambda: (f.root / 'marker-0').exists(), 15)
        cap = request(f.urls[0] + '/rpc/v30/info')
        assert cap['validating_tasks'] == 1 and cap['validation_reserved_bytes'] == VALIDATION_BYTES, cap
        assert accepted['active_tasks'] == 1 and accepted['reserved_bytes'] >= VALIDATION_BYTES
        ticket_id = ticket['attempt_id']
        status_request = {'identity': who, 'ack': 0, 'cancel': False}
        status = request(f.urls[0] + f'/rpc/v30/tasks/{ticket_id}/status', status_request)
        assert status['validating'] and not status['task']['ready']
        assert not status['task']['report']['events'], status
        request(f.urls[0] + f'/rpc/v29/tasks/{ticket_id}/status', status_request, 422)
        request(f.urls[0] + '/rpc/v29/heartbeat', {'identity': who, 'attempts': [ticket_id]}, 409)
        request(f.urls[0] + f'/rpc/v6/tasks/{ticket_id}/retire', who, 422)
        exchange = {'identity': who, 'ack': 0, 'cancel': False, 'command': None, 'callback_error': None}
        request(f.urls[0] + f'/rpc/v1/tasks/{ticket_id}/exchange', exchange, 422)
        request(f.urls[0] + f'/rpc/v3/tasks/{ticket_id}/exchange', {'request': exchange, 'command': None}, 422)
        graph = payload(str(location))
        assert graph['spec'] == spec
        foreign = {**who, 'coordinator_id': 'foreign-owner'}
        request(f.urls[0] + f'/rpc/v30/tasks/{ticket_id}/retire', foreign, 409)
        retiring = request(f.urls[0] + f'/rpc/v30/tasks/{ticket_id}/retire', who)
        assert retiring['fenced'] and not retiring['done'] and retiring['validating'], retiring
        assert request(f.urls[0] + '/rpc/v1/info')['active_tasks'] == 1
        assert source_files == {str(p): sha(p) for p in location.parent.rglob('source-genesis/**/*.json')}
        (f.root / 'release').touch()
        retired = wait(lambda: (v if (v := request(f.urls[0] + f'/rpc/v30/tasks/{ticket_id}/retire', who))['done'] else None))
        f.idle()
        request(f.urls[0] + '/rpc/v30/tasks/deploy', {'version': 30, 'task': d}, 409)
        assert source_files == {str(p): sha(p) for p in location.parent.rglob('source-genesis/**/*.json')}
        # A bad saved manifest is rejected by the reserved task, before Started
        # or source initialization, and its slot is released after real exit.
        malformed = location.parent / 'malformed-admission.json'
        malformed.write_text('{"version":999}')
        r['request_id'] = 'malformed-request'
        bad_ticket = request(f.urls[0] + '/rpc/v30/tasks/prepare', r)
        bad = copy.deepcopy(d)
        bad['placement']['participants'][0]['attempt_id'] = bad_ticket['attempt_id']
        bad['restore_from'] = str(malformed)
        request(f.urls[0] + '/rpc/v30/tasks/deploy', {'version': 30, 'task': bad})
        def failed():
            value = request(f.urls[0] + f"/rpc/v30/tasks/{bad_ticket['attempt_id']}/status", status_request)
            events = value['task']['report']['events']
            assert all(e['event']['type'] != 'started' for e in events), events
            return value if any(e['event']['type'] == 'failed' for e in events) else None
        invalid = wait(failed)
        request(f.urls[0] + f"/rpc/v30/tasks/{bad_ticket['attempt_id']}/retire", who)
        f.idle()
        assert source_files == {str(p): sha(p) for p in location.parent.rglob('source-genesis/**/*.json')}
        # Expire a second real validating task, on a Worker whose read gate has
        # not fired. Late heartbeats must not revive either ticket or kernel.
        (f.root / 'release').unlink()
        expired_who = {**who, 'worker_instance': request(f.urls[1] + '/rpc/v1/info')['instance_id']}
        r.update(identity=expired_who, request_id='expiry-during-validation')
        expiring_ticket = request(f.urls[1] + '/rpc/v30/tasks/prepare', r)
        expiring = copy.deepcopy(d)
        expiring['placement']['participants'][0].update(worker_instance=expired_who['worker_instance'],
                                                       attempt_id=expiring_ticket['attempt_id'])
        expiring['endpoints'][0] = f.urls[1]
        request(f.urls[1] + '/rpc/v30/tasks/deploy', {'version': 30, 'task': expiring})
        wait(lambda: (f.root / 'marker-1').exists(), 15)
        wait(lambda: request(f.urls[1] + '/rpc/v30/info')['tickets'] == 0, 12)
        late = request(f.urls[1] + '/rpc/v30/heartbeat', {'identity': expired_who,
                        'attempts': [expiring_ticket['attempt_id']]})
        assert late['renewed'] == 0
        expired_retire = request(f.urls[1] + f"/rpc/v30/tasks/{expiring_ticket['attempt_id']}/retire", expired_who)
        assert expired_retire['fenced'] and expired_retire['validating'] and not expired_retire['done']
        assert request(f.urls[1] + '/rpc/v1/info')['active_tasks'] == 1
        replacement = request(f.urls[1] + '/rpc/v30/tasks/prepare', r)
        assert replacement['attempt_id'] != expiring_ticket['attempt_id']
        request(f.urls[1] + '/rpc/v30/tasks/deploy', {'version': 30, 'task': expiring}, 409)
        request(f.urls[1] + f"/rpc/v30/tasks/{replacement['attempt_id']}/retire", expired_who)
        (f.root / 'release').touch()
        wait(lambda: request(f.urls[1] + f"/rpc/v30/tasks/{expiring_ticket['attempt_id']}/retire", expired_who)['done'])
        f.idle()
        assert source_files == {str(p): sha(p) for p in location.parent.rglob('source-genesis/**/*.json')}
        return {'case': 'validation-reservation-and-honest-retirement', 'stopped': stopped, 'cancelled': cancelled,
                'cancel_operation': op, 'validation_status': status, 'capabilities': cap,
                'accepted': accepted, 'retiring': retiring, 'retired': retired, 'source_files': source_files,
                'gate': str(f.root / 'marker-0'), 'coordinator_pid': coor.pid,
                'malformed_restore_status': invalid, 'expired_retirement': expired_retire,
                'expired_heartbeat': late, 'expired_replacement': replacement}
    finally:
        (f.root / 'release').touch()
        f.close()


def durable_delayed_recovery(root):
    f = DurableFleet(root / 'fleet')
    upstream = f.urls[0]
    proxy = DelayedDeployment(upstream)
    try:
        f.urls[0] = proxy.url
        coor, url = f.coordinator(root / 'coordinator', profile=30)
        api = Api(url)
        assert api('/cluster')['capabilities']['admission_fencing']
        job = api.submit(sql(8, 16))
        assert proxy.entered.wait(20)
        journal = root / 'coordinator' / 'checkpoints' / job / 'durable-job.json'
        journal = wait(lambda: next((root / 'coordinator').rglob('durable-job.json'), None))
        frozen = json.loads(journal.read_text())
        registry = next((root / 'coordinator').rglob('sql-registry.json'))
        sql_registry = json.loads(registry.read_text())
        assert frozen['version'] == 7 and frozen['job']['admission_profile'] == 30
        assert sql_registry['version'] == 6 and sql_registry['registry']['admission_profile'] == 30
        assert frozen['job']['intents'][0]['attempt'] == proxy.old_id
        killed = owned_kill(coor, f.main_sha)
        replacement, newer_url = f.coordinator(root / 'coordinator', profile=30)
        newer_api = Api(newer_url)
        done = wait(lambda: newer_api.job(job, 'succeeded'), 60)
        verify(done)
        assert proxy.old_id not in [p['attempt_id'] for p in done['placements']]
        proxy.release.set()
        assert proxy.forwarded.wait(15)
        assert all(r['status'] == 409 for r in proxy.responses)
        f.idle()
        return {'case': 'durable-owner-retires-in-transit-attempt', 'job': job,
                'killed': killed, 'replacement_pid': replacement.pid, 'admitted': frozen,
                'sql_registry': sql_registry, 'recovered': done, 'late_responses': proxy.responses}
    finally:
        proxy.close()
        f.close()


def preflight_no_side_effect(root):
    f = Fleet(root / 'fleet', workers=1, slots=1)
    try:
        _, url = f.coordinator(root / 'coordinator', profile=30)
        api = Api(url)
        before = request(f.urls[0] + '/rpc/v1/info')
        job = api.submit(sql(8, 16))
        failed = wait(lambda: api.job(job, 'failed'))
        assert 'slots/bytes' in json.dumps(failed), failed
        assert request(f.urls[0] + '/rpc/v30/info')['tickets'] == 0
        assert request(f.urls[0] + '/rpc/v1/info') == before
        assert not list((root / 'coordinator').rglob('source-genesis/**/*.json'))
        f.idle()
        return {'case': 'whole-graph-preflight-before-ticket-or-source', 'failed': failed, 'worker': before}
    finally:
        f.close()


def lost_prepare_response(root):
    f = Fleet(root / 'fleet')
    proxy = DelayedDeployment(f.urls[0], hold=False, lose_prepare=True)
    try:
        f.urls[0] = proxy.url
        _, url = f.coordinator(root / 'coordinator', profile=30)
        api = Api(url)
        job = api.submit(sql(8, 16))
        done = wait(lambda: api.job(job, 'succeeded'))
        verify(done)
        f.idle()
        assert len(proxy.prepare_replies) >= 2 and proxy.prepares[0] == proxy.prepares[1]
        assert proxy.prepare_replies[0] == proxy.prepare_replies[1]
        assert proxy.prepare_replies[0]['reply']['attempt_id'] == done['placements'][0]['attempt_id']
        assert len({p['attempt_id'] for p in done['placements']}) == 5
        assert all(request(u + '/rpc/v30/info')['tickets'] == 0 for u in f.urls)
        return {'case': 'lost-prepare-response-retries-same-ticket', 'done': done,
                'requests': proxy.prepares, 'replies': proxy.prepare_replies}
    finally:
        proxy.close()
        f.close()


def main():
    root = Path(tempfile.mkdtemp(prefix='admission-fencing-', dir=OUT)).resolve()
    source, hook = root / 'read-gate.c', root / 'read-gate.so'
    source.write_text(READ_GATE)
    subprocess.run(['cc', '-shared', '-fPIC', '-O2', '-Wall', '-Wextra', '-Werror', '-o', str(hook), str(source), '-ldl'], check=True)
    checks = []
    for name, fn in [('delayed', delayed_retirement), ('validation', lambda p: restore_validation(p, hook)),
                     ('durable', durable_delayed_recovery), ('preflight', preflight_no_side_effect),
                     ('prepare-loss', lost_prepare_response)]:
        p = root / name
        p.mkdir()
        print('running', name, str(p), flush=True)
        check = fn(p)
        checks.append(check)
        (root / f'{name}.json').write_text(json.dumps(check, indent=2) + '\n')
        print('passed', name, flush=True)
    report = {'status': 'passed', 'binary_sha256': sha(ROOT / 'target/debug/lume'),
              'evidence_root': str(root), 'read_gate_sha256': sha(hook), 'checks': checks}
    (OUT / 'admission-fencing-acceptance.json').write_text(json.dumps(report, indent=2) + '\n')
    print('native30 admission fencing passed:', len(checks), flush=True)


if __name__ == '__main__':
    main()
