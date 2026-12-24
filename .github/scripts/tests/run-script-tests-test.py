#!/usr/bin/env python3
"""The script-tests job's runner runs every listed Python test and fails the job when any failed (#10698). Run: python -I .github/scripts/tests/run-script-tests-test.py

run-script-tests.ps1 is what pr.yml's script-tests job runs on the plan's script-tests.txt. Leg 1 used to run these tests one after
another before its own test processes, so the run waited for them. The job must keep what leg 1 had:
  - a test that fails does not hide the tests after it, and the job fails naming the failed test
  - a list that is missing or empty fails the job, because the workflow names the file only when the plan says the tests run
Each case runs the real script on a temp list of tiny tests.

The job runs as 3 shards (#10908): -Shard K -ShardCount N cuts the list by weight, the same cut on every shard, so the job must keep:
  - every listed test, including one the weights table does not know, runs on exactly one shard
  - the heaviest shard's planned seconds stay within the heaviest single test of the total divided by the shard count
  - a list shorter than the shard count leaves a shard empty, which prints one line and exits 0
  - tests of equal weight go to the shards by name, whatever the list order
  - a weights file that is missing, or lists no weights, warns and still runs every test once across the shards
  - a failing test fails its own shard only

Each test file has a time limit, -TestTimeoutSeconds (#12290): a test that never ends is ended with the process it started, is named
in the failed list with the limit, and the test after it still runs. The stand-in that never ends blocks on a pipe it holds itself, and
it and its helper hold a connection to this check, so the connections closing shows both processes ended, with no wait on the clock."""
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
# RUN_SCRIPT_TESTS_RUNNER names another copy of the script, so a copy with one rule broken can be run through these checks
# to see them fail. The copy sits beside the script, where the real weights table is.
runner = os.path.abspath(os.environ.get("RUN_SCRIPT_TESTS_RUNNER") or os.path.normpath(os.path.join(here, "..", "run-script-tests.ps1")))
pwsh = shutil.which("pwsh")
if not pwsh:
    print("FAIL pwsh is not on the PATH: run-script-tests.ps1 needs PowerShell 7")
    sys.exit(1)
failures = []


def check(name, ok, detail=""):
    if not ok:
        failures.append(f"{name}: {detail}")


def write(path, text):
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)


def run_list(tests_file, *extra, timeout=120):
    done = subprocess.run([pwsh, "-NoProfile", "-File", runner, "-ScriptTestsFile", tests_file, *extra],
                          capture_output=True, text=True, timeout=timeout)
    return done.returncode, done.stdout + done.stderr


def run_shard(tests_file, weights_file, shard, count):
    return run_list(tests_file, "-Shard", str(shard), "-ShardCount", str(count), "-WeightsFile", weights_file)


def greedy(weights, count):
    """The planned seconds of each shard when the weights go heaviest first onto the shard with the least so far."""
    totals = [0.0] * count
    for w in sorted(weights, reverse=True):
        totals[totals.index(min(totals))] += w
    return sorted(totals)


def planned(out):
    """The planned seconds of every shard, from the line each shard prints: {shard: seconds}."""
    line = re.search(r"planned seconds of every shard: (.*)", out)
    return {int(k): float(v) for k, v in re.findall(r"shard (\d+) ([\d.]+) s", line.group(1))} if line else {}


def run_all_shards(tests_file, weights_file, names, count=3):
    """Run every shard of the list: {shard: (exit code, output, [the listed tests that ran there, a repeat counted])}."""
    result = {}
    for shard in range(1, count + 1):
        code, out = run_shard(tests_file, weights_file, shard, count)
        result[shard] = (code, out, [n for n in names for _ in range(out.count(f"ran {n} here"))])
    return result


tmp = tempfile.mkdtemp(prefix="run-script-tests-")
try:
    first = os.path.join(tmp, "first-test.py")
    broken = os.path.join(tmp, "broken-test.py")
    last = os.path.join(tmp, "last-test.py")
    write(first, "print('ran first')\n")
    write(broken, "import sys\nprint('ran broken')\nsys.exit(3)\n")
    write(last, "print('ran last')\n")

    # A failing test in the middle: the one after it still runs, and the job fails naming it.
    listed = os.path.join(tmp, "some-fail.txt")
    write(listed, "\n".join([first, broken, last]) + "\n")
    code, out = run_list(listed)
    check("a failing test fails the job", code == 1, f"exit {code}: {out[-400:]}")
    check("the tests after a failing one still run", "ran first" in out and "ran broken" in out and "ran last" in out, out[-400:])
    check("the failed test is named", "Script tests failed::" in out and "broken-test.py (exit 3)" in out, out[-400:])
    check("a passing test is not named as failed", "first-test.py (exit" not in out and "last-test.py (exit" not in out, out[-400:])
    check("each test has its own log group", out.count("::group::Script test ") == 3 and out.count("::endgroup::") == 3, out[-400:])
    check("the count of passes is reported", "script tests: 2 of 3 passed" in out, out[-400:])

    # Every test passes: the job passes.
    listed = os.path.join(tmp, "all-pass.txt")
    write(listed, "\n".join([first, last]) + "\n\n")
    code, out = run_list(listed)
    check("all passing tests pass the job", code == 0 and "script tests: 2 of 2 passed" in out, f"exit {code}: {out[-400:]}")

    # A listed test that is not there fails: python cannot open it.
    listed = os.path.join(tmp, "absent-test.txt")
    write(listed, os.path.join(tmp, "no-such-test.py") + "\n")
    code, out = run_list(listed)
    check("a listed test that does not exist fails the job", code == 1 and "no-such-test.py (exit" in out, f"exit {code}: {out[-400:]}")

    # Broken plumbing: the list is not there, or lists nothing.
    code, out = run_list(os.path.join(tmp, "no-such-list.txt"))
    check("a missing list fails the job", code == 1 and "is missing" in out, f"exit {code}: {out[-400:]}")
    listed = os.path.join(tmp, "empty.txt")
    write(listed, "\n\n")
    code, out = run_list(listed)
    check("an empty list fails the job", code == 1 and "lists no test" in out, f"exit {code}: {out[-400:]}")

    # The time limit per test file (#12290). A normal list under an explicit limit passes with the same summary line.
    listed = os.path.join(tmp, "limit-pass.txt")
    write(listed, "\n".join([first, last]) + "\n")
    code, out = run_list(listed, "-TestTimeoutSeconds", "60")
    check("a normal list under an explicit limit exits 0 with the same summary line",
          code == 0 and "script tests: 2 of 2 passed" in out and "ran first" in out and "ran last" in out, f"exit {code}: {out[-400:]}")
    code, out = run_list(listed, "-TestTimeoutSeconds", "0")
    check("a limit of 0 s is refused before any test runs", code == 1 and "ran first" not in out and "ran last" not in out,
          f"exit {code}: {out[-400:]}")

    # A test that never ends. It connects to this check, starts a helper that connects too, then blocks on a pipe it holds itself
    # (a safety valve ends both after 10 limits, so a runner that does not stop them cannot leave them behind). The limit is 30 s: a
    # loaded Windows runner can take several seconds to start a Python process, and the stand-in must be up before its limit ends it.
    # The run, the accept and each read wait for a multiple of the limit, so they scale with it. Both connections closing says the
    # process tree is gone. A connection that never closes ends this read at its own timeout.
    hang_limit = 30
    valve = hang_limit * 10
    hang = os.path.join(tmp, "hang-test.py")
    after = os.path.join(tmp, "after-test.py")
    helper_code = ("import os, socket, threading; threading.Timer(%d, os._exit, [9]).start(); "
                   "keep = socket.create_connection(('127.0.0.1', %d)); print('up', flush=True); r, w = os.pipe(); os.read(r, 1)")
    server = socket.socket()
    try:
        server.bind(("127.0.0.1", 0))
        server.listen(8)
        port = server.getsockname()[1]
        write(hang, "import os, socket, subprocess, sys, threading\nthreading.Timer(%d, os._exit, [9]).start()\n"
                    "keep = socket.create_connection(('127.0.0.1', %d))\n"
                    "helper = subprocess.Popen([sys.executable, '-I', '-c', %r], stdout=subprocess.PIPE)\n"
                    "helper.stdout.readline()\nprint('ran hang here', flush=True)\nr, w = os.pipe()\nos.read(r, 1)\n"
              % (valve, port, helper_code % (valve, port)))
        write(after, "print('ran after here')\n")
        listed = os.path.join(tmp, "hang.txt")
        write(listed, "\n".join([hang, after]) + "\n")
        code, out = run_list(listed, "-TestTimeoutSeconds", str(hang_limit), timeout=hang_limit * 10)
        failed_line = next((l for l in out.splitlines() if "Script tests failed::" in l), "")
        reason = failed_line.split("hang-test.py (", 1)[1].split(")", 1)[0] if "hang-test.py (" in failed_line else ""
        check("a test that never ends fails the job", code == 1, f"exit {code}: {out[-400:]}")
        check("the output of a test that never ends reaches the log before it is ended", "ran hang here" in out, out[-400:])
        check("the test that never ends is named in the failed list with the limit",
              bool(reason) and re.search(rf"\b{hang_limit}\b", reason) is not None, f"{failed_line!r}")
        check("the test after the one that never ends still runs and passes",
              "ran after here" in out and "after-test.py" not in failed_line and "script tests: 1 of 2 passed" in out, out[-400:])
        connections = []
        server.settimeout(hang_limit * 2)
        try:
            while len(connections) < 2:
                connections.append(server.accept()[0])
        except socket.timeout:
            pass
        ended = 0
        for conn in connections:
            conn.settimeout(hang_limit * 4)
            try:
                ended += conn.recv(1) == b""
            except ConnectionResetError:
                ended += 1
            except socket.timeout:
                pass
            conn.close()
        check("the test that never ends and the helper it started are both ended", len(connections) == 2 and ended == 2,
              f"{len(connections)} connected, {ended} ended")
    finally:
        server.close()

    # Shards (#10908). Twelve tiny tests: ten weighted like the real list (one heavy, a few middling, a tail) and two the table
    # does not know. Every shard runs from the same list and table and must agree on the cut. The list has the lightest test
    # first, so only the script's own sort by weight puts the heaviest first: without it t01 lands on the last shard.
    weights = {"t01": 156, "t02": 73, "t03": 62, "t04": 58, "t05": 50, "t06": 45, "t07": 32, "t08": 26, "t09": 19, "t10": 1}
    weights_file = os.path.join(tmp, "weights.json")
    write(weights_file, json.dumps({"tests": {os.path.join(tmp, f"{n}-test.py"): w for n, w in weights.items()}}))
    names = ["t10", "unknown1", "unknown2"] + [n for n in reversed(list(weights)) if n != "t10"]
    paths = [os.path.join(tmp, f"{n}-test.py") for n in names]
    for n, path in zip(names, paths):
        write(path, f"print('ran {n} here')\n")
    listed = os.path.join(tmp, "shards.txt")
    write(listed, "\n".join(paths) + "\n")
    ran = {}
    plans = []
    for shard in (1, 2, 3):
        code, out = run_shard(listed, weights_file, shard, 3)
        check(f"shard {shard} of passing tests passes", code == 0, f"exit {code}: {out[-400:]}")
        plans.append(planned(out))
        check(f"shard {shard} with a weights table that is there prints no warning", "::warning" not in out, out[-400:])
        for n in names:
            # Every run counts, so a test that runs twice on one shard is not taken for one.
            ran.setdefault(n, []).extend([shard] * out.count(f"ran {n} here"))
    check("every listed test runs exactly once across the shards, a test the table does not know included",
          sorted(ran) == sorted(names) and all(len(v) == 1 for v in ran.values()), str(ran))
    check("every shard prints the same plan of 3 shards", len(plans[0]) == 3 and plans[0] == plans[1] == plans[2], str(plans))
    # The two unknown tests weigh 10 s each.
    total = sum(weights.values()) + 20
    check("the planned seconds add up to the weights, 10 s for an unknown test", sum(plans[0].values()) == total, str(plans[0]))
    check("the heaviest shard stays within the heaviest test of total / 3",
          bool(plans[0]) and max(plans[0].values()) <= total / 3 + max(weights.values()), f"{plans[0]} total {total}")
    # The plan is the heaviest-first cut exactly: a list in any other order, the lightest first here, must not change it.
    expected = greedy(list(weights.values()) + [10, 10], 3)
    check("the plan is the heaviest-first cut of the weights, whatever the list order",
          sorted(plans[0].values()) == expected, f"{plans[0]} expected {expected}")
    # The heaviest test goes first onto shard 1, the next onto shard 2 (ties to the lowest shard number), though the list has
    # them last.
    check("the heaviest tests start on separate shards", ran.get("t01") == [1] and ran.get("t02") == [2], str(ran))

    # Equal weights fall to the test name, not the list order (#10908). Four tests of one weight, listed out of name order: by
    # name a, b, c, d go to shards 1, 2, 3, then 1 again (the totals tie, so the lowest shard). In list order they would go
    # c, a, d, b to 1, 2, 3, 1, and by name reversed d, c, b, a, so shards 1 and 2 hold different tests in both.
    tie_names = ["tie-c", "tie-a", "tie-d", "tie-b"]
    tie_paths = [os.path.join(tmp, f"{n}-test.py") for n in tie_names]
    for n, path in zip(tie_names, tie_paths):
        write(path, f"print('ran {n} here')\n")
    tie_weights = os.path.join(tmp, "tie-weights.json")
    write(tie_weights, json.dumps({"tests": {path: 5 for path in tie_paths}}))
    listed = os.path.join(tmp, "tie.txt")
    write(listed, "\n".join(tie_paths) + "\n")
    cut = {shard: sorted(ran_here) for shard, (_, _, ran_here) in run_all_shards(listed, tie_weights, tie_names).items()}
    check("tests of equal weight go to the shards by name, whatever the list order",
          cut == {1: ["tie-a", "tie-d"], 2: ["tie-b"], 3: ["tie-c"]}, str(cut))

    # The real table: the plan of the real list balances. The tests are named relative to a temp folder, where they do not exist,
    # so each run fails fast and only the plan line counts.
    real = os.path.normpath(os.path.join(here, "..", "script-test-weights.json"))
    with open(real, encoding="utf-8") as f:
        table = json.load(f)["tests"]
    listed = os.path.join(tmp, "real.txt")
    write(listed, "\n".join(reversed(list(table))) + "\n")
    done = subprocess.run([pwsh, "-NoProfile", "-File", runner, "-ScriptTestsFile", listed, "-Shard", "1", "-ShardCount", "3"],
                          capture_output=True, text=True, timeout=120, cwd=tmp)
    plan = planned(done.stdout + done.stderr)
    check("the real table plans 3 shards that balance",
          len(plan) == 3 and sum(plan.values()) == sum(table.values())
          and max(plan.values()) <= sum(table.values()) / 3 + max(table.values()), str(plan))
    # The list above is in the reverse of the table's order. Run unsorted, the same list plans a longer longest shard.
    check("the real table's plan is the heaviest-first cut, whatever the list order",
          sorted(plan.values()) == greedy(list(table.values()), 3), f"{sorted(plan.values())} expected {greedy(list(table.values()), 3)}")

    # A list shorter than the shard count leaves a shard empty: it prints one line and exits 0.
    listed = os.path.join(tmp, "short.txt")
    write(listed, "\n".join(paths[:2]) + "\n")
    empty = 0
    for shard in (1, 2, 3):
        code, out = run_shard(listed, weights_file, shard, 3)
        check(f"shard {shard} of a 2 test list exits 0", code == 0, f"exit {code}: {out[-400:]}")
        if "has no test to run" in out:
            empty += 1
            check("an empty shard prints one line", len([l for l in out.splitlines() if l.strip()]) == 1, out[-400:])
    check("a 2 test list leaves one of 3 shards empty", empty == 1, f"{empty} empty shards")

    # A failing test fails its own shard only. Equal weights, so the three tests land on one shard each.
    equal = os.path.join(tmp, "equal-weights.json")
    write(equal, json.dumps({"tests": {first: 5, broken: 5, last: 5}}))
    listed = os.path.join(tmp, "one-fails.txt")
    write(listed, "\n".join([first, broken, last]) + "\n")
    codes = {}
    for shard in (1, 2, 3):
        code, out = run_shard(listed, equal, shard, 3)
        codes[shard] = (code, "broken-test.py (exit 3)" in out)
    failing = [k for k, (c, named) in codes.items() if c == 1 and named]
    check("a failing test fails one shard only", len(failing) == 1 and all(c == 0 for k, (c, _) in codes.items() if k not in failing),
          str(codes))

    # A weights file that is missing, has no tests key or an empty one, weighs every test 10 s: every shard says so, and every
    # listed test still runs once across the shards. Four tests, so the shards are 1, 2, 3 and 1 again by name.
    fallback_names = ["t09", "t10", "unknown1", "unknown2"]
    fallback_list = os.path.join(tmp, "fallback.txt")
    write(fallback_list, "\n".join(os.path.join(tmp, f"{n}-test.py") for n in fallback_names) + "\n")
    no_tests_key = os.path.join(tmp, "no-tests-key.json")
    write(no_tests_key, json.dumps({"other": {}}))
    empty_tests = os.path.join(tmp, "empty-tests.json")
    write(empty_tests, json.dumps({"tests": {}}))
    for label, bad in (("missing", os.path.join(tmp, "no-such-weights.json")), ("without a tests key", no_tests_key),
                       ("with an empty tests object", empty_tests)):
        result = run_all_shards(fallback_list, bad, fallback_names)
        for shard, (code, out, _) in result.items():
            check(f"shard {shard} with a weights file {label} warns naming the file and the 10 s fallback",
                  code == 0 and "::warning" in out and os.path.basename(bad) in out and "is missing or lists no test weights" in out
                  and "weighs 10 s" in out, f"exit {code}: {out[-400:]}")
        ran_once = sorted(n for _, _, ran_here in result.values() for n in ran_here)
        check(f"every listed test runs exactly once across the shards with a weights file {label}",
              ran_once == sorted(fallback_names), str({k: v[2] for k, v in result.items()}))

    # A shard that is not one of the count is broken plumbing.
    code, out = run_shard(listed, equal, 4, 3)
    check("a shard outside the count fails", code == 1 and "is not a shard" in out, f"exit {code}: {out[-400:]}")
finally:
    shutil.rmtree(tmp, ignore_errors=True)

if failures:
    for f in failures:
        print("FAIL", f)
    sys.exit(1)
print("run-script-tests: all checks passed")
