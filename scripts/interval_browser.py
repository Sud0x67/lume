#!/usr/bin/env python3
"""Current SQL frontend with actual pre-interval Source/Compute Workers."""
import os
import pathlib
import subprocess
import tempfile
from concurrent_relational_acceptance import ROOT, fixture
from explain_acceptance import start

if __name__ == '__main__':
    with tempfile.TemporaryDirectory(prefix='lume-interval-browser-') as directory:
        with fixture(pathlib.Path(directory), 'console', rpc_version=19, worker_binary=ROOT / 'test-results/lume-pre-interval') as f:
            start(f, 'pipeline')
            subprocess.run(['npm', 'exec', '--', 'playwright', 'test', 'interval.spec.ts', '--output', str(ROOT / 'test-results/interval-browser-artifacts')], cwd=ROOT / 'web/lume-console', env={**os.environ, 'LUME_TEST_URL': f.endpoint, 'LUME_INTERVAL_BROWSER': '1'}, check=True, timeout=100)
            f.record()
