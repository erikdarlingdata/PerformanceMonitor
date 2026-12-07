#!/usr/bin/env python3
"""The script-tests job's runner runs every listed Python test and fails the job when any failed (#10698). Run: python -I .github/scripts/tests/run-script-tests-test.py

run-script-tests.ps1 is what pr.yml's script-tests job runs on the plan's script-tests.txt. Leg 1 used to run these tests one after
another before its own test processes, so the run waited for them. The job must keep what leg 1 had:
  - a test that fails does not hide the tests after it, and the job fails naming the failed test
  - a list that is missing or empty fails the job, because the workflow names the file only when the plan says the tests run
Each case runs the real script on a temp list of tiny tests."""
import os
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


def run_list(tests_file):
    done = subprocess.run([pwsh, "-NoProfile", "-File", runner, "-ScriptTestsFile", tests_file],
                          capture_output=True, text=True, timeout=120)
    return done.returncode, done.stdout + done.stderr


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
finally:
    shutil.rmtree(tmp, ignore_errors=True)

if failures:
    for f in failures:
        print("FAIL", f)
    sys.exit(1)
print("run-script-tests: all checks passed")
