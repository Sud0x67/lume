#!/usr/bin/env python3
"""An actual pre-network Worker writes a nonterminal native cut for new Source tasks."""
import json
import signal
import tempfile
import urllib.parse
from pathlib import Path
from concurrent_relational_acceptance import ROOT, fixture, wait
from multi_source_network_acceptance import configured
from worker_changes_acceptance import active
from change_sql_acceptance import SQL, verify
from disposal_acceptance import saved
from change_task_acceptance import sha

OUT = ROOT/'test-results'


def main():
    binary, old = sha(ROOT/'target/debug/lume'), OUT/'lume-pre-network-changes'
    root = Path(tempfile.mkdtemp(prefix='network-changes-historical-', dir=OUT))
    with fixture(root, 'old-writer', workers=3, rpc_version=27, additional_rpc_versions=(25,), worker_binary=old) as f:
        configured(f, 'whole')
        writers = []
        for s in f.servers:
            p = Path('/proc')/str(s.worker.pid)
            assert sha(p/'exe') == sha(old)
            writers.append({'pid':s.worker.pid,'exe_sha256':sha(p/'exe'),
                'start_ticks':p.joinpath('stat').read_text().split(') ',1)[1].split()[19]})
        job = f.submit(SQL)
        active(f, job, 24)
        point = saved(f, job, 'stop')
        stopped = wait(lambda:f.job(job,'stopped'))
        cut = verify(stopped)
        assert 0 < cut['sources']['input_rows'] < 240
        assert len(f.requests) == 1 and f.requests[0]['deployment']['version'] == 25
        frozen = {str(p):sha(p) for p in Path(point['location']).parent.glob('change-task-*.json')}
        f.coordinator.send_signal(signal.SIGINT)
        assert f.coordinator.wait(timeout=15) == 0
        for s in f.servers:
            address = '127.0.0.1:'+str(urllib.parse.urlsplit(s.upstream).port)
            s.worker.send_signal(signal.SIGINT)
            assert s.worker.wait(timeout=15) == 0
            s.worker, endpoint = f.start('worker','--rpc-address',address,worker=True)
            assert endpoint == s.upstream and sha(Path('/proc')/str(s.worker.pid)/'exe') == binary
        configured(f, 'pipeline')
        receipt = f.api('/jobs/restore', {'location':point['location']}, 202)
        done = wait(lambda:f.job(receipt['job_ids'][0]), 90)
        verify(done)
        assert done['metrics']['input_rows'] == '240'
        assert sorted(p['task_id'] for p in done['placements']) == [0,1,2]
        assert len({p['process_id'] for p in done['placements']}) == 3
        assert all(sha(p) == expected for p,expected in frozen.items())
        assert f.api('/operations/'+receipt['id'])['state'] == 'succeeded'
        report = {'status':'passed','binary_sha256':binary,'historical_binary_sha256':sha(old),
            'evidence_root':str(root),'script_sha256':sha(Path(__file__)),'writers':writers,'stopped':stopped,'done':done,
            'historical_decisions_sha256':frozen,**f.record()}
    assert sha(ROOT/'target/debug/lume') == binary
    (OUT/'network-changes-historical-acceptance.json').write_text(json.dumps(report,indent=2)+'\n')
    print('Actual historical Worker25 nonterminal cut restored on independent Source/Compute processes')


if __name__ == '__main__': main()
