#!/usr/bin/env python3
"""Real Worker20 Console execution, independent cuts and Stop/restore."""
import hashlib
import json
import os
import pathlib
import subprocess
import tempfile
from concurrent_relational_acceptance import ROOT, fixture
from explain_acceptance import start

if __name__ == '__main__':
    network = os.environ.get('LUME_MULTI_SOURCE_BROWSER') == '1'
    binary = hashlib.sha256((ROOT / 'target/debug/lume').read_bytes()).hexdigest()
    with tempfile.TemporaryDirectory(prefix='lume-stream-union-browser-') as directory:
        with fixture(pathlib.Path(directory), 'console', workers=3 if network else 2, rpc_version=21 if network else 20) as f:
            start(f, 'durable-pipeline' if network else 'whole')
            subprocess.run(['npm', 'exec', '--', 'playwright', 'test', 'stream-union.spec.ts', '--output', str(ROOT / 'test-results/stream-union-browser-artifacts')], cwd=ROOT / 'web/lume-console', env={**os.environ, 'LUME_TEST_URL': f.endpoint, 'LUME_STREAM_UNION_BROWSER': '1'}, check=True, timeout=100)
            report = {'status': 'passed', 'binary_sha256': binary, 'screenshot': 'test-results/console-multi-source-network.png' if network else 'test-results/console-stream-union.png', 'worker_evidence': f.record()}
    assert hashlib.sha256((ROOT / 'target/debug/lume').read_bytes()).hexdigest() == binary
    (ROOT / ('test-results/network21-browser.json' if network else 'test-results/stream-union-browser.json')).write_text(json.dumps(report, indent=2) + '\n')
