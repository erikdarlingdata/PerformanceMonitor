#!/usr/bin/env python3
"""Checks for the runner-fault retry of a test chunk (#10399). Run: python -I .github/scripts/tests/chunk-retry-test.py

The scripts start a fake test host (a .cmd that runs fake_runner.py) in place of Darling.Tests.exe, through run-darling-pg-shard.ps1
itself, so the retry is checked the way CI reaches it: the host exit code, the result files and the shard's own exit code. The fake
host exits with 0xC0000142 or writes a failed test on the calls a scenario names. Windows only (a .cmd host and a status code that
only a Windows process returns), and it needs pwsh: elsewhere it prints what it skipped and passes."""
import json
import os
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
scripts = os.path.normpath(os.path.join(here, ".."))
shard_script = os.path.join(scripts, "run-darling-pg-shard.ps1")
retry_script = os.path.join(scripts, "chunk-retry.ps1")
failures = []
FAULT = 0xC0000142


def check(name, actual, expected):
    if actual != expected:
        failures.append(f"{name}: expected {expected!r}, got {actual!r}")


def check_true(name, condition, detail=""):
    if not condition:
        failures.append(f"{name}: {detail}")


FAKE_RUNNER = r'''
import json, os, sys
d = os.path.dirname(os.path.abspath(__file__))
scenario = json.load(open(os.path.join(d, "scenario.json")))
calls = os.path.join(d, "calls.log")
n = sum(1 for _ in open(calls)) + 1 if os.path.exists(calls) else 1
args = sys.argv[1:]
def value(flag):
    return args[args.index(flag) + 1]
with open(calls, "a") as fh:
    fh.write(json.dumps({"n": n, "trx": value("-trx"), "xml": value("-xml")}) + "\n")
def write_results(failed):
    for flag in ("-trx", "-xml"):
        path = value(flag)
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(path, "w") as fh:
            if failed:
                fh.write('<assembly failed="1" errors="0"><test name="X" result="Fail"/></assembly>')
            else:
                fh.write('<assembly failed="0" errors="0"><test name="X" result="Pass"/></assembly>')
if n in scenario.get("fault_with_failed_results", []):
    write_results(True)
    sys.exit(0xC0000142)
if n in scenario.get("fault", []):
    sys.exit(0xC0000142)
if n in scenario.get("fail", []):
    write_results(True)
    print("  X [FAIL]")
    sys.exit(1)
if str(n) in scenario.get("exit", {}):
    sys.exit(scenario["exit"][str(n)])
write_results(False)
sys.exit(0)
'''


def run_scenario(scenario, classes_expr):
    """Runs the shard script over the fake host. Returns (exit code, stdout, calls, summary text)."""
    root = tempfile.mkdtemp(prefix="chunk-retry-test-")
    try:
        host_dir = os.path.join(root, "host")
        work = os.path.join(root, "work")
        os.makedirs(host_dir)
        os.makedirs(work)
        with open(os.path.join(host_dir, "fake_runner.py"), "w") as fh:
            fh.write(FAKE_RUNNER)
        with open(os.path.join(host_dir, "scenario.json"), "w") as fh:
            json.dump({k: v for k, v in scenario.items()}, fh)
        runner = os.path.join(host_dir, "runner.cmd")
        with open(runner, "w") as fh:
            fh.write(f'@echo off\r\n"{sys.executable}" -I "%~dp0fake_runner.py" %*\r\nexit /b %errorlevel%\r\n')
        summary = os.path.join(root, "summary.md")
        env = dict(os.environ)
        env.pop("CI_CHUNK_RETRIES_USED", None)
        env["GITHUB_STEP_SUMMARY"] = summary
        command = (f"& '{shard_script}' -Shard 0 -ShardCount 1 -ResultPrefix t -TestRunner '{runner}' "
                   f"-ClassList ({classes_expr}); exit $LASTEXITCODE")
        done = subprocess.run(["pwsh", "-NoProfile", "-NonInteractive", "-Command", command], cwd=work, env=env,
                              capture_output=True, text=True, timeout=300)
        calls_file = os.path.join(host_dir, "calls.log")
        calls = [json.loads(line) for line in open(calls_file)] if os.path.exists(calls_file) else []
        text = open(summary).read() if os.path.exists(summary) else ""
        return done.returncode, done.stdout + done.stderr, calls, text
    finally:
        shutil.rmtree(root, ignore_errors=True)


def main():
    if not os.path.exists(retry_script):
        failures.append("chunk-retry.ps1 does not exist, so none of the checks below can pass")
        return
    if os.name != "nt" or shutil.which("pwsh") is None:
        print("chunk-retry-test: skipped, it needs Windows and pwsh")
        return

    one = "'ClassA'"
    # Three chunks: each class name is about 15,500 characters, and a chunk holds under 30,000.
    three = "1..3 | ForEach-Object { 'C' + ('x' * 15500) + $_ }"

    # A host fault with no failed test: one retry into its own -r1 files, a green leg, and the retry stays visible.
    code, out, calls, summary = run_scenario({"fault": [1]}, one)
    check("fault once: the leg is green", code, 0)
    check("fault once: the host ran twice", len(calls), 2)
    check_true("fault once: the retry wrote its own result and timing files",
               len(calls) == 2 and calls[1]["trx"].endswith("t-0-1-r1.trx") and calls[1]["xml"].endswith("-a1-r1.xml")
               and not calls[0]["trx"].endswith("-r1.trx"), str(calls))
    check_true("fault once: the leg log names the retry and its reason", "Running it once more" in out and "0xC0000142" in out, out[-600:])
    check_true("fault once: the job summary names the retry and its result",
               summary.count("- Retry:") == 1 and "- Retry result:" in summary and "passed" in summary, summary)

    # A failed test: no retry, and a red leg.
    code, out, calls, summary = run_scenario({"fail": [1]}, one)
    check("failed test: the leg is red", code, 1)
    check("failed test: the host ran once", len(calls), 1)
    check("failed test: no summary line", summary, "")

    # A host fault whose first attempt already left a failed test: never retried.
    code, out, calls, summary = run_scenario({"fault_with_failed_results": [1]}, one)
    check("fault beside a failed test: the leg is red", code, 1)
    check("fault beside a failed test: the host ran once", len(calls), 1)
    check_true("fault beside a failed test: the log says why", "results hold a failed test" in out, out[-600:])

    # Any other non-zero exit is not a runner fault.
    code, out, calls, summary = run_scenario({"exit": {"1": 3}}, one)
    check("other exit code: the leg is red", code, 1)
    check("other exit code: the host ran once", len(calls), 1)

    # A host that faults again on the retry: one retry only, and the chunk is red.
    code, out, calls, summary = run_scenario({"fault": [1, 2]}, one)
    check("fault twice: the leg is red", code, 1)
    check("fault twice: the host ran twice, not three times", len(calls), 2)

    # The cap per leg: faults on the first run of each of three chunks. Two retries pass, the third chunk is not retried.
    code, out, calls, summary = run_scenario({"fault": [1, 3, 5]}, three)
    check("cap: the leg is red", code, 1)
    check("cap: five host runs (two retries only)", len(calls), 5)
    check_true("cap: the log says the third chunk was not retried", "already retried 2 chunks" in out, out[-800:])
    check("cap: two retries in the summary", summary.count("- Retry:"), 2)

    # Three chunks with one fault: one retry, green.
    code, out, calls, summary = run_scenario({"fault": [3]}, three)
    check("one fault among three chunks: the leg is green", code, 0)
    check("one fault among three chunks: four host runs", len(calls), 4)


main()
if failures:
    print("\n".join(failures))
    sys.exit(1)
print("chunk-retry-test: ok")
