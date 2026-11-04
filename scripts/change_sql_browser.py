#!/usr/bin/env python3
"""Isolated real Console workflow for local changing-relation SQL."""
import json
import os
import subprocess
import tempfile
import threading
import signal
import urllib.parse
from pathlib import Path
from concurrent_relational_acceptance import ROOT, fixture
from explain_acceptance import start
from change_task_acceptance import sha
OUT = ROOT / 'test-results'


def main():
    binary = sha(ROOT / 'target/debug/lume')
    layout = os.environ.get('LUME_CHANGE_SQL_LAYOUT', 'local')
    assert layout in ['local', 'whole', 'durable', 'durable-pipeline']
    prefix = 'network-changes' if layout == 'durable-pipeline' else 'durable-changes' if layout == 'durable' else 'worker-changes' if layout == 'whole' else 'change-sql'
    screenshot = 'console-' + prefix
    evidence = Path(tempfile.mkdtemp(prefix=prefix+'-browser-', dir=OUT))
    restart_proof = {}
    with fixture(evidence, 'console', workers=3 if layout == 'durable-pipeline' else 1, rpc_version=27 if layout == 'durable-pipeline' else 26 if layout == 'durable' else 25 if layout == 'whole' else 24) as f:
        if layout in ['durable', 'durable-pipeline']:
            from multi_source_network_acceptance import configured
            args = configured(f, layout, restart=True)
            port = urllib.parse.urlsplit(f.endpoint).port
            args[args.index('--web-address') + 1] = f'127.0.0.1:{port}'
        else:
            start(f, layout)
        extra = {'LUME_CHANGE_SQL_SCREENSHOT': screenshot}
        if layout not in ['local', 'durable-pipeline']:
            extra['LUME_CHANGE_SQL_WORKER_PID'] = str(f.servers[0].worker.pid)
        if layout == 'durable-pipeline':
            extra['LUME_CHANGE_SQL_NETWORK_PIDS'] = json.dumps([s.worker.pid for s in f.servers])
        stop_thread = threading.Event()
        watcher = None
        if layout in ['durable', 'durable-pipeline']:
            from worker_changes_acceptance import owned_kill
            marker = evidence / 'restart.json'
            extra['LUME_CHANGE_SQL_REBOOT'] = str(marker)
            def restart():
                try:
                    while not stop_thread.wait(.02):
                        if marker.exists():
                            restart_proof['request'] = json.loads(marker.read_text())
                            restart_proof['killed'] = owned_kill(f, f.coordinator)
                            old_endpoint = f.endpoint
                            f.coordinator, f.endpoint = f.start(*args)
                            assert f.endpoint == old_endpoint
                            restart_proof['new_instance_id'] = f.api('/cluster')['instance_id']
                            marker.with_name(marker.name+'.done').write_text(json.dumps(restart_proof))
                            return
                except BaseException as error:
                    restart_proof['error'] = repr(error)
            watcher = threading.Thread(target=restart)
            watcher.start()
        try:
            subprocess.run(['npm','exec','--','playwright','test','change-sql.spec.ts','--output',str(evidence/'browser')],
                           cwd=ROOT/'web/lume-console', env={**os.environ,'LUME_TEST_URL':f.endpoint,'LUME_CHANGE_SQL_BROWSER':'1',**extra},check=True,timeout=100)
        finally:
            stop_thread.set()
            if watcher:
                watcher.join(timeout=20)
                assert not watcher.is_alive() and 'error' not in restart_proof, restart_proof
        if layout in ['durable', 'durable-pipeline']: assert 'killed' in restart_proof
        jobs = f.api('/jobs')['items']
        assert len(jobs) == 2 and all(j['state'] == 'stopped' for j in jobs)
        views = [f.api('/jobs/' + j['id']) for j in jobs]
        assert all(j['checkpoint_scope'] == ('multi_source_change_aligned' if layout == 'durable-pipeline' else 'sql_change_task') for j in views)
        worker = f.record()
    assert sha(ROOT / 'target/debug/lume') == binary
    (OUT/(prefix+'-browser-acceptance.json')).write_text(json.dumps({
        'status':'passed','binary_sha256':binary,'evidence_root':str(evidence),'jobs':views,
        'screenshots_sha256':{name:sha(OUT/name) for name in [screenshot+'.png',screenshot+'-mobile.png']},
        'worker_evidence':worker,'restart':restart_proof,
    },indent=2)+'\n')
    print('Console outer SQL Savepoint/Stop/restore and desktop/mobile results passed',flush=True)


if __name__=='__main__':main()
