#!/usr/bin/env python3
"""v21 durable terminal/cancellation decisions reconcile without Source tasks."""
import collections
import contextlib
import json
import pathlib
import tempfile
import threading

from concurrent_relational_acceptance import ROOT, fixture, wait
from multi_source_network_acceptance import configured
from stream_union_acceptance import BIN, sha, sql, inputs, payload, stop_coordinator


def main():
    binary, checks = sha(BIN), []
    with tempfile.TemporaryDirectory(prefix='lume-network-controls-') as temp:
        for action in ['stop', 'cancel']:
            held, release, lock = threading.Event(), threading.Event(), threading.Lock()
            state = {'armed': False}
            def hook(deployment, reply, f, server):
                for frame in reply.get('receipt', reply).get('events', []):
                    e = frame['event']
                    p = e.get('payload', {})
                    with lock:
                        hit = state['armed'] and e['type'] == 'decided' and p.get('kind') == ('stop' if action == 'stop' else 'savepoint')
                        if hit:
                            state['armed'], state['point'] = False, p
                    if hit:
                        held.set()
                        release.wait(20)
                        return False
                return True
            with fixture(pathlib.Path(temp), action, workers=3, rpc_version=21, on_exchange=hook) as f, contextlib.ExitStack() as releases:
                releases.callback(release.set)
                args = configured(f, 'durable-pipeline', restart=True)
                out = f.root/'out'
                job = f.submit(sql(out).replace("'200 ms'", "'60 s'"))
                inputs(f, job)
                state['armed'] = True
                operation = f.api('/jobs/'+job+'/actions', {'action': 'stop' if action == 'stop' else 'savepoint'}, 202)
                assert held.wait(20)
                p = payload(state['point'])
                if action == 'cancel':
                    operation = f.api('/jobs/'+job+'/actions', {'action': 'cancel'}, 202)
                stop_coordinator(f, True)
                release.set()
                before = len(f.requests)
                f.coordinator, f.endpoint = f.start(*args)
                def terminal():
                    j = f.api('/jobs/'+job)
                    assert j['state'] != 'failed', {k: j[k] for k in ['state','error','placements','durable_recovery','restarts']}
                    return j if j['state'] == ('stopped' if action == 'stop' else 'cancelled') else None
                done = wait(terminal, 30)
                assert len(f.requests) == before, 'recovery reopened a v21 Source graph'
                assert len(done['placements']) == 1 and done['placements'][0]['role'] == 'compute' and done['placements'][0]['task_id'] is None, done['placements']
                cuts = p['stream_cut']['inputs']
                expected = collections.Counter([(n, 1) for n in range(1, cuts[0]['state']['offset']+1) if n%2 == 0] + [(n, 2) for n in range(1, cuts[1]['state']['offset']+1) if n%3 == 0])
                actual = collections.Counter((int(r['id']), int(r['src'])) for file in out.glob('part-*.json') for line in file.read_text().splitlines() if (r := json.loads(line)))
                assert actual == expected, (actual-expected, expected-actual)
                original = f.api('/operations/'+operation['id'])
                assert original['state'] == 'succeeded', original
                # A second cold start reconstructs terminal facts unchanged.
                stop_coordinator(f)
                f.coordinator, f.endpoint = f.start(*args)
                replay = f.api('/jobs/'+job)
                assert replay['state'] == done['state'] and replay['placements'] == done['placements']
                assert len(f.requests) == before
                checks.append({'case': action+'-decided-coordinator-sigkill', 'cut': p['stream_cut'], 'done': done, 'operation': original, 'physical_rows': sum(actual.values()), 'no_source_redeployment': True, **f.record()})
                print(action, 'decided cut: sole commit reconciliation, exact prefix and immutable terminal replay passed', flush=True)
    assert sha(BIN) == binary
    (ROOT/'test-results/network21-control-recovery.json').write_text(json.dumps({'status': 'passed', 'binary_sha256': binary, 'checks': checks}, indent=2)+'\n')


if __name__ == '__main__':
    main()
