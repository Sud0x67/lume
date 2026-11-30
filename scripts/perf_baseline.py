#!/usr/bin/env python3
"""Local performance baseline for Lume (implementation-plan section 7).

Measures a small, reproducible matrix on the current machine:

  batch     bounded datagen -> group/aggregate/order -> blackhole (wall time,
            peak RSS of the engine process)
  streaming unbounded datagen -> blackhole: sustained input rows/s observed
            through the native API metrics, plus final source rows
  control   native API latency over GET /api/v1/jobs and /api/v1/cluster

The numbers are a *baseline*, not an SLO: they include a debug or release build
as selected by --binary, the local disk, and the current load. Results are
written to test-results/perf-baseline.json with machine, build and commit
metadata so later runs can be compared like for like.

Usage:
  cargo build --release --workspace --bins
  python3 scripts/perf_baseline.py --binary target/release/lume
  python3 scripts/perf_baseline.py --rows 200000 --stream-seconds 5
"""
import argparse
import hashlib
import json
import os
import select
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "test-results"


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def git_commit():
    return subprocess.run(
        ["git", "-C", str(ROOT), "rev-parse", "--short", "HEAD"],
        capture_output=True,
        text=True,
    ).stdout.strip()


def machine():
    cpu = "unknown"
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.startswith("model name"):
            cpu = line.split(":", 1)[1].strip()
            break
    memory = "unknown"
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemTotal:"):
            memory = f"{int(line.split()[1]) // 1024} MiB"
            break
    return {
        "cpu": cpu,
        "logical_cpus": os.cpu_count(),
        "memory": memory,
        "kernel": os.uname().release,
        "python": sys.version.split()[0],
    }


class RssSampler(threading.Thread):
    """Poll VmHWM/VmRSS for a child process until stopped."""

    def __init__(self, pid):
        super().__init__(daemon=True)
        self.pid = pid
        self.peak_kib = 0
        self.stop = threading.Event()

    def _read(self, key):
        try:
            for line in Path(f"/proc/{self.pid}/status").read_text().splitlines():
                if line.startswith(key + ":"):
                    return int(line.split()[1])
        except OSError:
            pass
        return None

    def run(self):
        while not self.stop.wait(0.02):
            peak = self._read("VmHWM")
            if peak is not None:
                self.peak_kib = max(self.peak_kib, peak)


def wait_line(process, timeout):
    assert select.select([process.stdout], [], [], timeout)[0], "process startup timed out"
    line = process.stdout.readline().strip()
    assert line.startswith("Lume Console "), line
    return line.split("Lume Console ", 1)[1]


def call(url, body=None, method=None, expected=200):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(
        url,
        data=data,
        method=method or ("GET" if body is None else "POST"),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            assert response.status == expected, (url, response.status)
            return json.load(response)
    except urllib.error.HTTPError as error:
        assert error.code == expected, (url, error.code, error.read()[:300])
        return json.load(error)


def wait_until(fn, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(0.02)
    raise AssertionError("condition not reached in time")


def batch(binary, rows, work):
    sql = (
        "SET 'execution.runtime-mode'='batch';"
        "SET 'parallelism.default'='1';"
        "CREATE TABLE src(id BIGINT, v BIGINT) WITH ("
        "'connector'='datagen','number-of-rows'='{rows}','rows-per-second'='1000000000');"
        "CREATE TABLE out(id BIGINT, total BIGINT, n BIGINT) WITH ('connector'='blackhole');"
        "INSERT INTO out SELECT id % 64 AS g, SUM(v) AS total, COUNT(*) AS n "
        "FROM src GROUP BY id % 64 ORDER BY g;"
    ).format(rows=rows)
    script = work / "batch.sql"
    script.write_text(sql)
    started = time.monotonic()
    process = subprocess.Popen(
        [str(binary), "sql", "--file", str(script)],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    sampler = RssSampler(process.pid)
    sampler.start()
    try:
        stdout, stderr = process.communicate(timeout=900)
    finally:
        sampler.stop.set()
        sampler.join(timeout=2)
    elapsed = time.monotonic() - started
    assert process.returncode == 0, stderr[-2000:]
    return {
        "rows": rows,
        "wall_s": round(elapsed, 3),
        "rows_per_s": round(rows / elapsed, 1),
        "peak_rss_mib": round(sampler.peak_kib / 1024, 1),
    }


def control_latency(endpoint, requests=100):
    """Idle native-API latency, one fresh TCP connection per request."""
    samples = []
    for _ in range(requests):
        started = time.monotonic()
        call(endpoint + "/api/v1/jobs")
        samples.append((time.monotonic() - started) * 1000)
    ordered = sorted(samples)
    return {
        "requests": requests,
        "p50_ms": round(statistics.median(samples), 3),
        "p95_ms": round(ordered[int(len(ordered) * 0.95) - 1], 3),
        "max_ms": round(max(samples), 3),
    }


def streaming(binary, seconds, work):
    data = work / "stream-data"
    server = subprocess.Popen(
        [str(binary), "start", "--local", "--web-address", "127.0.0.1:0", "--data-dir", str(data)],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        endpoint = wait_line(server, 30)
        # Measure idle control-plane latency before any job is submitted.
        latency = control_latency(endpoint)
        session = call(endpoint + "/api/v1/sql/sessions", {})["id"]
        sql = (
            "SET 'execution.runtime-mode'='streaming';"
            "CREATE TABLE src(id BIGINT, v BIGINT) WITH ("
            "'connector'='datagen','rows-per-second'='200000');"
            "CREATE TABLE out(id BIGINT, v BIGINT) WITH ('connector'='blackhole');"
            "INSERT INTO out SELECT id % 16 AS id, v FROM src;"
        )
        receipt = call(
            endpoint + "/api/v1/sql/sessions/" + session + "/statements", {"sql": sql}, expected=202
        )
        assert not receipt.get("error") and receipt["job_ids"], receipt
        job = receipt["job_ids"][0]

        def rows():
            view = call(endpoint + "/api/v1/jobs/" + job)
            assert view["state"] != "failed", view.get("error")
            return int(view["metrics"]["input_rows"])

        wait_until(lambda: rows() > 0, 60)
        t0, r0 = time.monotonic(), rows()
        time.sleep(seconds)
        t1, r1 = time.monotonic(), rows()
        call(endpoint + "/api/v1/jobs/" + job + "/actions", {"action": "cancel"}, expected=202)
        wait_until(lambda: call(endpoint + "/api/v1/jobs/" + job)["state"] == "cancelled", 60)

        return {
            "seconds": seconds,
            "rows_delta": r1 - r0,
            "rows_per_s": round((r1 - r0) / (t1 - t0), 1),
            "idle_control_latency": latency,
        }
    finally:
        server.terminate()
        try:
            server.wait(timeout=15)
        except subprocess.TimeoutExpired:
            server.kill()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="target/release/lume")
    parser.add_argument("--rows", type=int, default=200000)
    parser.add_argument("--stream-seconds", type=float, default=5.0)
    parser.add_argument("--output", default=str(OUT / "perf-baseline.json"))
    args = parser.parse_args()
    binary = (ROOT / args.binary).resolve()
    assert binary.is_file(), f"missing engine binary {binary}; build it first"
    OUT.mkdir(exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="lume-perf-") as tmp:
        work = Path(tmp)
        print(f"[perf] binary={binary}")
        batch_result = batch(binary, args.rows, work)
        print(f"[perf] batch: {batch_result}")
        stream_result = streaming(binary, args.stream_seconds, work)
        print(f"[perf] streaming: {stream_result}")

    report = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "purpose": "implementation-plan section 7 baseline; not an SLO",
        "build": {
            "binary": str(binary),
            "sha256": sha256(binary),
            "profile": "release" if "release" in binary.parts else "debug",
            "commit": git_commit(),
        },
        "machine": machine(),
        "batch": batch_result,
        "streaming": stream_result,
    }
    Path(args.output).write_text(json.dumps(report, indent=2) + "\n")
    print(f"[perf] wrote {args.output}")
    print(json.dumps({"batch": batch_result, "streaming": stream_result}, indent=2))


if __name__ == "__main__":
    main()
