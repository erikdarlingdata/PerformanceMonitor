#!/usr/bin/env python3
"""Checks for ci-forgive-cleanup-legs.sh (#11000): which failed test legs the verdict job forgives. Each check writes the jobs
answer the API would give (one run attempt's jobs, with their steps) to a file and runs the script with --jobs-file, so no check
talks to GitHub. The script's jq filter is the one the workflow runs, and it needs jq and bash on PATH.
Run: python -I .github/scripts/tests/ci-forgive-cleanup-legs-test.py"""
import json
import os
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
script = os.path.join(here, "..", "ci-forgive-cleanup-legs.sh")
failures = []


def check(name, actual, expected):
    if actual != expected:
        failures.append(f"{name}: expected {expected!r}, got {actual!r}")


def find_bash():
    # On a Windows runner the first bash on PATH can be the WSL launcher, so take the one beside git.
    if sys.platform == "win32":
        git_exe = shutil.which("git")
        if git_exe:
            candidate = os.path.join(os.path.dirname(os.path.dirname(git_exe)), "bin", "bash.exe")
            if os.path.exists(candidate):
                return candidate
    return shutil.which("bash")


bash = find_bash()
if not bash or not shutil.which("jq"):
    print("ci-forgive-cleanup-legs-test: bash and jq must be on PATH (bash %s, jq %s)" % (bash, shutil.which("jq")))
    sys.exit(1)


def step(name, conclusion="success"):
    return {"name": name, "conclusion": conclusion}


def leg(number, conclusion="failure", test="success", cleanup="failure", extra=()):
    """A `Test leg <n>/12` job: its test step, the Stop PostgreSQL step with the given conclusion, and any extra steps."""
    steps = [step("Set up job"), step(f"Run test leg {number}", test), step("Stop PostgreSQL", cleanup)]
    steps.extend(extra)
    steps.append(step("Complete job"))
    return {"name": f"Test leg {number}/12", "conclusion": conclusion, "steps": steps}


def green(number):
    return leg(number, conclusion="success", cleanup="success")


def run_script(*jobs):
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "jobs.json").replace("\\", "/")
        with open(path, "w", encoding="utf-8") as fh:
            json.dump({"total_count": len(jobs), "jobs": [{"name": "CI plan", "conclusion": "success"}, *jobs]}, fh)
        env = {k: v for k, v in os.environ.items() if not k.startswith("GITHUB_")}
        done = subprocess.run([bash, script, "--jobs-file", path], env=env, capture_output=True, text=True, timeout=60)
    return done.returncode, done.stdout


# The leg's tests passed and only Stop PostgreSQL failed: forgiven, and named in a notice.
rc, out = run_script(green(1), leg(2))
check("tests passed, only Stop PostgreSQL failed: exit", rc, 0)
check("tests passed, only Stop PostgreSQL failed: the leg is named", "Test leg 2/12 forgiven" in out, True)

# The other cleanup steps the verdict forgives, in one leg.
rc, _ = run_script(leg(2, extra=(step("Upload the leg's crash dumps", "failure"), step("Post Run actions/checkout", "failure"))))
check("every cleanup step failed after the tests passed: exit", rc, 0)

# The test step failed: the leg stands.
rc, out = run_script(leg(2, test="failure"))
check("test step failed: exit", rc, 1)
check("test step failed: the reason", "test step failure" in out, True)

# Another step failed beside Stop PostgreSQL: the leg stands.
rc, out = run_script(leg(2, extra=(step("Upload the leg's results", "failure"),)))
check("another failed step: exit", rc, 1)
check("another failed step: the step is named", "Upload the leg's results" in out, True)

# A cancelled or timed-out leg stands, even when its tests passed and only Stop PostgreSQL failed (#11000).
rc, out = run_script(leg(2, conclusion="cancelled"))
check("cancelled leg: exit", rc, 1)
check("cancelled leg: the reason", "job is cancelled" in out, True)
rc, _ = run_script(leg(2), leg(3, conclusion="cancelled"))
check("a forgivable leg beside a cancelled one: exit", rc, 1)
rc, _ = run_script(leg(2, conclusion="timed_out"))
check("timed out leg: exit", rc, 1)

# A forgivable leg beside a leg that must stand: the matrix stands.
rc, _ = run_script(leg(2), leg(3, test="failure"))
check("a forgivable leg beside a failed test: exit", rc, 1)

# No failed leg: nothing to forgive.
rc, out = run_script(green(1), green(2))
check("no failed leg: exit", rc, 1)
check("no failed leg: the reason", "No failed test leg found" in out, True)
rc, _ = run_script()
check("no test leg at all: exit", rc, 1)

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("ci-forgive-cleanup-legs-test: all checks passed")
