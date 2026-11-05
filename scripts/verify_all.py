#!/usr/bin/env python3
"""Full local verification driver for Lume.

Runs the project's own verification matrix in tiers and records one JSON row per
suite in ``test-results/verify-all.jsonl``:

  static    formatting, clippy, Rust tests, architecture rules, console build
  standard  scripts/run_local_acceptance.sh (non-Kafka, non-Flink suites)
  kafka     real isolated Docker Kafka broker across the documented SQL matrix
  flink     fixed Flink 2.0.0 differential suites (Java/Maven oracle)
  browser   default Playwright console suite

Usage:
  python3 scripts/verify_all.py                 # all tiers, sequential
  python3 scripts/verify_all.py --tier static   # one tier (repeatable)
  python3 scripts/verify_all.py --list          # show the matrix

Exit code is 0 only when every selected suite passed. Individual suite output is
captured in test-results/verify-<tier>-<name>.log and only kept for failures.
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "test-results"
LOG = OUT / "verify-all.jsonl"
SUMMARY = OUT / "verify-all-summary.json"


def cargo() -> str:
    return shutil.which("cargo") or str(Path.home() / ".cargo" / "bin" / "cargo")


def base_env() -> dict:
    env = dict(os.environ)
    env["PATH"] = f"{Path.home() / '.cargo' / 'bin'}:{env.get('PATH', '')}"
    env.setdefault("RUST_BACKTRACE", "1")
    return env


def preflight() -> list:
    """Return human-readable warnings for optional tooling."""
    warnings = []
    tools = {
        "cargo": cargo(),
        "python3": shutil.which("python3") or sys.executable,
        "node": shutil.which("node"),
        "npm": shutil.which("npm"),
        "java": shutil.which("java"),
        "mvn": shutil.which("mvn"),
        "docker": shutil.which("docker"),
    }
    for name, path in tools.items():
        if not path:
            warnings.append(f"missing tool: {name}")
    if tools["docker"]:
        probe = subprocess.run([tools["docker"], "info"], capture_output=True, text=True)
        if probe.returncode != 0:
            warnings.append("docker daemon is not reachable (Kafka tier will fail)")
    if tools["java"] and "21" not in subprocess.run([tools["java"], "-version"], capture_output=True, text=True).stderr:
        warnings.append("Flink oracle expects Java 21")
    return warnings


STATIC = [
    ("fmt", [cargo(), "fmt", "--all", "--check"]),
    ("clippy", [cargo(), "clippy", "--workspace", "--all-targets", "--", "-D", "warnings"]),
    ("rust-tests", [cargo(), "test", "--workspace"]),
    ("architecture", [sys.executable, "scripts/check_architecture.py"]),
    ("console-build", ["npm", "--prefix", "web/lume-console", "run", "build"]),
]

# Curated fast subset for local iteration and PR CI: the single-node chain,
# recovery/control, batch, CTE/UNION and streaming Join paths.
SMOKE = [
    "acceptance.py",
    "recovery_acceptance.py",
    "control_acceptance.py",
    "batch_acceptance.py",
    "cte_acceptance.py",
    "explain_acceptance.py",
    "sql_session_acceptance.py",
    "union_acceptance.py",
    "using_join_acceptance.py",
    "shared_cte_acceptance.py",
    "stream_join_acceptance.py",
]

KAFKA_MATRIX = [
    ("base", {}),
    ("pipeline", {"LUME_KAFKA_PIPELINE": "1"}),
    ("pipeline-restart", {"LUME_KAFKA_PIPELINE": "1", "LUME_KAFKA_RESTART": "1"}),
    ("pipeline-coordinator", {"LUME_KAFKA_PIPELINE": "1", "LUME_KAFKA_COORDINATOR": "1"}),
    ("pipeline-computed", {"LUME_KAFKA_PIPELINE": "1", "LUME_KAFKA_COMPUTED": "1"}),
    ("batch", {"LUME_KAFKA_BATCH": "1"}),
    ("batch-hash", {"LUME_KAFKA_BATCH": "1", "LUME_KAFKA_HASH": "1"}),
    ("batch-hash-parallel", {"LUME_KAFKA_BATCH": "1", "LUME_KAFKA_HASH": "1", "LUME_KAFKA_PARALLEL": "1"}),
    (
        "batch-hash-parallel-auto",
        {"LUME_KAFKA_BATCH": "1", "LUME_KAFKA_HASH": "1", "LUME_KAFKA_PARALLEL": "1", "LUME_KAFKA_AUTO": "1"},
    ),
    ("disposal", {"LUME_KAFKA_DISPOSAL": "1"}),
    ("cumulate", {"LUME_KAFKA_CUMULATE": "1"}),
    ("cumulate-interval", {"LUME_KAFKA_CUMULATE": "1", "LUME_KAFKA_INTERVAL": "1"}),
    ("stream-union", {"LUME_KAFKA_STREAM_UNION": "1"}),
    ("rel-time", {"LUME_KAFKA_REL_TIME": "1"}),
    ("batch-rel-time", {"LUME_KAFKA_BATCH_REL_TIME": "1"}),
    ("stream-join", {"LUME_KAFKA_STREAM_JOIN": "1"}),
    ("join", {"LUME_KAFKA_JOIN": "1"}),
    ("using-join", {"LUME_KAFKA_USING_JOIN": "1"}),
    ("shared-cte", {"LUME_KAFKA_SHARED_CTE": "1"}),
    ("cte", {"LUME_KAFKA_CTE": "1"}),
    ("union", {"LUME_KAFKA_UNION": "1"}),
    ("parallel-distinct", {"LUME_KAFKA_PARALLEL_DISTINCT": "1"}),
    ("join-parallel4", {"LUME_KAFKA_JOIN_PARALLEL": "4"}),
    ("join-broadcast", {"LUME_KAFKA_JOIN_BROADCAST": "1"}),
    ("sql-sessions", {"LUME_KAFKA_SQL_SESSIONS": "1"}),
    ("keyed-kafka", "scripts/keyed_kafka_acceptance.py"),
]

FLINK = sorted(p.name for p in (ROOT / "scripts").glob("flink_*_acceptance.py"))


def run_suite(tier: str, name: str, argv, env=None, timeout=3600, cwd=None) -> dict:
    OUT.mkdir(exist_ok=True)
    log = OUT / f"verify-{tier}-{name}.log"
    started = time.time()
    print(f"[verify] {tier}/{name}: {' '.join(argv)}", flush=True)
    log.write_text("")
    with log.open("w") as output:
        try:
            code = subprocess.run(
                argv,
                cwd=cwd or ROOT,
                env={**base_env(), **(env or {})},
                stdout=output,
                stderr=subprocess.STDOUT,
                timeout=timeout,
            ).returncode
        except subprocess.TimeoutExpired:
            code = 124
        except FileNotFoundError as error:
            output.write(str(error))
            code = 127
    duration = int(time.time() - started)
    status = "passed" if code == 0 else "failed"
    if status == "passed":
        log.unlink(missing_ok=True)
    row = {"tier": tier, "suite": name, "status": status, "rc": code, "duration_s": duration}
    if status == "failed":
        row["log"] = str(log.relative_to(ROOT))
        print(f"[verify] {tier}/{name}: FAILED rc={code} log={row['log']}", flush=True)
    else:
        print(f"[verify] {tier}/{name}: passed ({duration}s)", flush=True)
    with LOG.open("a") as rows:
        rows.write(json.dumps(row) + "\n")
    return row


def tier_static(rows):
    rows += [run_suite("static", name, argv) for name, argv in STATIC]


def tier_smoke(rows):
    for script in SMOKE:
        rows.append(
            run_suite(
                "smoke",
                script.removesuffix(".py"),
                [sys.executable, f"scripts/{script}"],
                timeout=1800,
            )
        )


def tier_standard(rows):
    row = run_suite("standard", "all", ["bash", "scripts/run_local_acceptance.sh"], timeout=10800)
    rows.append(row)
    evidence = ROOT / "test-results" / "local-acceptance-run.jsonl"
    if evidence.is_file():
        for line in evidence.read_text().splitlines():
            if line.strip():
                detail = json.loads(line)
                print(f"[standard] {detail['script']}: {detail['status']}", flush=True)


def tier_kafka(rows):
    for name, spec in KAFKA_MATRIX:
        if isinstance(spec, str):
            rows.append(run_suite("kafka", name, [sys.executable, spec]))
        else:
            rows.append(run_suite("kafka", name, [sys.executable, "scripts/kafka_acceptance.py"], env=spec))


def tier_flink(rows):
    for script in FLINK:
        rows.append(run_suite("flink", script.removesuffix(".py"), [sys.executable, f"scripts/{script}"]))


def tier_browser(rows):
    """Start a throwaway local console server and run the default specs."""
    binary = ROOT / "target" / "debug" / "lume"
    server = subprocess.Popen(
        [str(binary), "start", "--local", "--web-address", "127.0.0.1:0"],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        ready = server.stdout.readline().strip()
        if not ready.startswith("Lume Console "):
            raise RuntimeError(f"local console did not start: {ready}")
        url = ready.removeprefix("Lume Console ")
        rows.append(
            run_suite(
                "browser",
                "default",
                ["npx", "playwright", "test"],
                env={"LUME_TEST_URL": url},
                cwd=ROOT / "web" / "lume-console",
            )
        )
    finally:
        server.terminate()
        try:
            server.wait(timeout=15)
        except subprocess.TimeoutExpired:
            server.kill()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--tier",
        action="append",
        choices=["static", "smoke", "standard", "kafka", "flink", "browser"],
    )
    parser.add_argument("--list", action="store_true")
    args = parser.parse_args()
    if args.list:
        print("static:", ", ".join(name for name, _ in STATIC))
        print("smoke:", ", ".join(SMOKE))
        print("standard: scripts/run_local_acceptance.sh")
        print("kafka:", ", ".join(name for name, _ in KAFKA_MATRIX))
        print("flink:", ", ".join(FLINK))
        print("browser: npx playwright test (web/lume-console)")
        return 0

    tiers = args.tier or ["static", "standard", "kafka", "flink", "browser"]
    OUT.mkdir(exist_ok=True)
    LOG.write_text("")
    warnings = preflight()
    for warning in warnings:
        print(f"[verify] warning: {warning}", flush=True)

    rows = []
    for tier in tiers:
        if tier == "static":
            tier_static(rows)
        elif tier == "smoke":
            tier_smoke(rows)
        elif tier == "standard":
            tier_standard(rows)
        elif tier == "kafka":
            tier_kafka(rows)
        elif tier == "flink":
            tier_flink(rows)
        elif tier == "browser":
            tier_browser(rows)

    passed = [r for r in rows if r["status"] == "passed"]
    failed = [r for r in rows if r["status"] != "passed"]
    summary = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "tiers": tiers,
        "warnings": warnings,
        "passed": len(passed),
        "failed": len(failed),
        "failures": failed,
    }
    summary["git"] = subprocess.run(
        ["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True, text=True
    ).stdout.strip()
    binary = ROOT / "target" / "debug" / "lume"
    if binary.is_file():
        import hashlib

        summary["binary_sha256"] = hashlib.sha256(binary.read_bytes()).hexdigest()
    SUMMARY.write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps({k: summary[k] for k in ("passed", "failed", "git", "binary_sha256")}, indent=2))
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
