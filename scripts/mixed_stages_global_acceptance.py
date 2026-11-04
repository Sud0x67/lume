#!/usr/bin/env python3
"""Independent on-disk audit of global staged-SQL decisions after real SIGKILL.
Includes persisted release receipts and a real cross-process token import.
No public multi-Compute deployment is enabled by this acceptance harness.
"""
import collections
import datetime
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'test-results'
PHASES = {'input', 'before_publish', 'decided', 'external_commit', 'reported'}


def sha(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for data in iter(lambda: f.read(65536), b''):
            h.update(data)
    return h.hexdigest()


def digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()


def flow(changes):
    value = {'count': 0, 'sha256': [0]*32}
    for op, row in changes:
        count = value['count']+1
        h = digest([1, 'change_flow', count, value['sha256'], op, row])
        value = {'count': count, 'sha256': list(bytes.fromhex(h))}
    return value


def main():
    cargo = shutil.which('cargo') or str(Path.home()/'.cargo/bin/cargo')
    build = subprocess.run([cargo, 'test', '-p', 'lume-engine', '--test', 'global_change_stages', '--no-run', '--locked', '--message-format=json'], cwd=ROOT, capture_output=True, text=True, check=True)
    (OUT/'mixed-stages-global-test-build.log').write_text(build.stdout+build.stderr)
    artifacts = [json.loads(line) for line in build.stdout.splitlines() if line.startswith('{')]
    exe = Path(next(x['executable'] for x in artifacts if x.get('reason') == 'compiler-artifact' and x['target']['name'] == 'global_change_stages' and x.get('executable')))
    binary = sha(exe)
    root = Path(tempfile.mkdtemp(prefix='mixed-stages-global-', dir=OUT)).resolve()
    log = OUT/'mixed-stages-global-retained-tests.log'
    with log.open('w') as output:
        subprocess.run([str(exe), '--nocapture', '--test-threads=1'], cwd=ROOT, env={**os.environ, 'LUME_GLOBAL_STAGES_EVIDENCE_ROOT': str(root)}, stdout=output, stderr=output, check=True)
    assert '11 passed; 0 failed' in log.read_text() and sha(exe) == binary
    checks = []
    states = {}
    decisions = {}
    for path in sorted(root.rglob('scenario.json')):
        scenario = json.loads(path.read_text())
        assert scenario['status'] == 'passed' and scenario['phase'] in PHASES
        case_root = path.parent
        current = None
        for p in sorted((case_root/'lineage').glob('change-stages-[0-9]*.json')):
            envelope = json.loads(p.read_text())
            assert envelope['version'] == 1 and envelope['profile'] == 'sql_change_stages_manifest'
            assert hashlib.sha256(envelope['payload'].encode()).hexdigest() == envelope['sha256']
            d = json.loads(envelope['payload'])
            assert d['version'] == 1 and d['profile'] == 'sql_change_stages'
            assert d['round']['epoch'] == (current['round']['epoch']+1 if current else 1)
            assert p.name == f"change-stages-{d['round']['epoch']:020}.json"
            spec = digest([1, 'sql_change_stages', d['spec']])
            identity = digest([1, 'change_stages_round', spec, d['round']])
            participants = d['round']['participants']
            assert [s['task_id'] for s in participants] == list(range(5))
            assert len({s['attempt_id'] for s in participants}) == 5
            assert len(d['sources']) == 2 and len(d['stages']) == 3
            for i, source in enumerate(d['sources']):
                assert source['round_sha256'] == identity and source['participant'] == participants[i]
                cut = source['cut']
                assert cut['delivered'] == cut['state']['offset']
                for f in cut['state']['files']:
                    assert sha(f['path']) == f['sha256']
            for i, stage in enumerate(d['stages']):
                assert stage['round_sha256'] == identity and stage['participant'] == participants[i+2]
                assert (stage['output'] is not None) == (i == 2)
                s = stage['state']
                assert s['version'] == 2 and s['flows']['output']['count'] == s['emitted']
                refs = [s['ledger']] + [next(iter(v.values()))['state'] for v in s['operators'].values()]
                for ref in refs:
                    f = Path(ref['path'])
                    assert f.resolve() == f and f.is_relative_to(case_root/'lineage')
                    assert f.stat().st_size == ref['bytes'] and sha(f) == ref['sha256']
                    states[str(f)] = ref['sha256']
            s0, s1, s2 = [s['state'] for s in d['stages']]
            # These are the three canonical stages of the frozen test query:
            # source0 -> SUM -> FULL JOIN(source1) -> COUNT/SUM.
            assert s0['flows']['output'] == s1['flows']['inputs'][0]
            assert s1['flows']['output'] == s2['flows']['inputs'][0]
            for raw, state, port, name in [(0, s0, 0, 'a'), (1, s1, 1, 'b')]:
                cut = d['sources'][raw]['cut']
                assert state['ports'][port]['sequence'] == cut['state']['offset'] and state['ports'][port]['ended'] == cut['ended']
                source_rows = [json.loads(line) for line in (case_root/f'{name}.json').read_text().splitlines()]
                assert state['flows']['inputs'][port] == flow((0, [{'Int': r['k']}, {'Int': r['v']}]) for r in source_rows[:cut['delivered']])
            output = d['stages'][2]['output']
            records = []
            materialized = collections.Counter()
            for f in output['files']:
                target = Path(f['path'])
                if not target.exists():
                    assert output['prepared']['published'] == f['path']
                    target = Path(output['prepared']['pending'])
                assert sha(target) == f['sha256']
                for line in target.read_text().splitlines():
                    record = json.loads(line)
                    assert record['version'] == 1
                    opcode = {'+I': 0, '-U': 1, '+U': 2, '-D': 3}[record['op']]
                    records.append((opcode, record['values']))
                    row = tuple(None if v == 'Null' else v['Int'] for v in record['values'])
                    materialized[row] += 1 if opcode in (0, 2) else -1
                    assert materialized[row] >= 0
            assert flow(records) == output['flow'] == s2['flows']['output']
            if current:
                assert current['spec'] == d['spec']
                old_files = current['stages'][2]['output']['files']
                assert old_files == output['files'][:len(old_files)]
            else:
                assert d['round']['kind'] == 'checkpoint' and not records
                assert all(s['cut']['state']['offset'] == 0 for s in d['sources'])
            decisions[str(p)] = sha(p)
            current = d
        assert current['round']['kind'] == 'final' and all(s['cut']['ended'] for s in current['sources'])
        expected = collections.Counter({(1, 1, 30): 1, (2, 1, 7): 1, (3, 1, None): 1})
        assert +materialized == expected
        assert current['stages'][2]['output']['flow'] == scenario['output_flow']
        checks.append({**scenario, 'scenario': str(path), 'scenario_sha256': sha(path)})
    assert {(c['backend'], c['phase']) for c in checks} == {(b, p) for b in ['memory', 'disk'] for p in PHASES}
    assert len(checks) == 10
    receipts = {}
    for path in root.rglob('change-stage-release-*.json'):
        # Some rejection tests deliberately retain an occupied receipt while
        # their task is retired. Only receipts attached to the ten completed
        # process scenarios are part of this committed-history audit.
        if not any(path.is_relative_to(Path(c['scenario']).parent) for c in checks):
            continue
        envelope=json.loads(path.read_text())
        assert hashlib.sha256(envelope['payload'].encode()).hexdigest()==envelope['sha256']
        value=json.loads(envelope['payload'])
        assert value['profile']=='sql_change_stages_release' and value['version']==1
        decision=path.parent/f"change-stages-{value['epoch']:020}.json"
        assert sha(decision)==value['decision_sha256']
        d=json.loads(json.loads(decision.read_text())['payload'])
        assert digest([1,'change_stages_round',digest([1,'sql_change_stages',d['spec']]),d['round']])==value['round_sha256']
        assert all(Path(f['path']).is_file() for f in d['stages'][-1]['output']['files'])
        receipts[str(path)]=sha(path)
    assert len(receipts)==len(decisions)
    report = {'status': 'passed', 'scope': 'global staged-SQL decision and root log components; independently prepared programs and real coordinator SIGKILL; no public multi-Compute deployment',
              'full_goal_complete': False, 'distributed_change_stages_enabled': False,
              'accepted_at': datetime.datetime.now(datetime.UTC).isoformat(), 'test_binary': str(exe), 'test_binary_sha256': binary,
              'rust_test_cases': 11, 'scenario_count': 10, 'evidence_root': str(root), 'checks': checks,
              'decisions_sha256': decisions, 'release_receipts_sha256': receipts, 'state_sha256': states, 'log': str(log), 'log_sha256': sha(log),
              'source_sha256': {str(p.relative_to(ROOT)): sha(p) for p in sorted((ROOT/'crates').rglob('*.rs'))},
              'script_sha256': sha(Path(__file__))}
    (OUT/'mixed-stages-global-acceptance.json').write_text(json.dumps(report, indent=2)+'\n')
    print(json.dumps({k: report[k] for k in ['status', 'rust_test_cases', 'scenario_count', 'test_binary_sha256', 'evidence_root']}), flush=True)
    print(f'Independently audited {len(decisions)} global decisions and {len(states)} state files', flush=True)


if __name__ == '__main__':
    main()
