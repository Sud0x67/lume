#!/usr/bin/env python3
"""Run the real Console suite against an isolated ephemeral engine process."""
import os
import pathlib
import select
import signal
import subprocess
import tempfile
ROOT=pathlib.Path(__file__).resolve().parents[1]
with tempfile.TemporaryDirectory(prefix='lume-browser-') as directory:
    process=subprocess.Popen([str(ROOT/'target/debug/lume'),'start','--local','--web-address','127.0.0.1:0','--data-dir',directory],cwd=ROOT,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    try:
        assert select.select([process.stdout],[],[],20)[0],'engine startup timed out'
        first=process.stdout.readline().strip()
        assert first.startswith('Lume Console http://'),first
        endpoint=first.split('Lume Console ')[1]
        environment={**os.environ,'LUME_TEST_URL':endpoint}
        subprocess.run(['npm','exec','--','playwright','test','--output',str(pathlib.Path(directory)/'browser-artifacts')],cwd=ROOT/'web/lume-console',env=environment,check=True,timeout=120)
    finally:
        process.send_signal(signal.SIGINT)
        try:process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise AssertionError('engine did not gracefully shut down')
