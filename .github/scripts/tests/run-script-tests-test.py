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
  - a failing test fails its own shard only"""
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
runner = os.path.normpath(os.path.join(here, "..", "run-script-tests.ps1"))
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


def run_list(tests_file, *extra):
    done = subprocess.run([pwsh, "-NoProfile", "-File", runner, "-ScriptTestsFile", tests_file, *extra],
                          capture_output=True, text=True, timeout=120)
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

    # A weights file that is missing, or has no tests key, weighs every test 10 s: the run says so and still runs every test.
    passing = os.path.join(tmp, "passing.txt")
    write(passing, "
".join([first, last]) + "
")
    no_tests_key = os.path.join(tmp, "no-tests-key.json")
    write(no_tests_key, json.dumps({"other": {}}))
    for label, bad in (("missing", os.path.join(tmp, "no-such-weights.json")), ("without a tests key", no_tests_key)):
        code, out = run_shard(passing, bad, 1, 3)
        check(f"a weights file {label} warns naming the file and the 10 s fallback",
              code == 0 and "::warning" in out and os.path.basename(bad) in out and "weighs 10 s" in out, f"exit {code}: {out[-400:]}")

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
