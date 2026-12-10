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


def run_script(*jobs, env_extra=None):
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "jobs.json").replace("\\", "/")
        with open(path, "w", encoding="utf-8") as fh:
            json.dump({"total_count": len(jobs), "jobs": [{"name": "CI plan", "conclusion": "success"}, *jobs]}, fh)
        env = {k: v for k, v in os.environ.items() if not k.startswith(("GITHUB_", "FORGIVE_"))}
        env.update(env_extra or {})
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

# #11015: the nightly's darling-pg shards are judged by the same rule under their own job and test step names.
def pg_shard(number, conclusion="failure", test="success", cleanup="failure"):
    steps = [step("Set up job"), step("Run Darling PG tests", test), step("Stop PostgreSQL", cleanup),
             step("Post Run actions/checkout", cleanup), step("Complete job")]
    return {"name": f"Darling PostgreSQL tests (shard {number})", "conclusion": conclusion, "steps": steps}


PG_ENV = {"FORGIVE_JOB_PREFIX": "Darling PostgreSQL tests (shard ", "FORGIVE_TEST_STEP_PREFIX": "Run Darling PG tests"}
rc, out = run_script(pg_shard(0, "success", cleanup="success"), pg_shard(1), env_extra=PG_ENV)
check("darling-pg shard with failed cleanup only: exit", rc, 0)
check("darling-pg shard with failed cleanup only: the shard is named", "Darling PostgreSQL tests (shard 1) forgiven" in out, True)
rc, _ = run_script(pg_shard(1), pg_shard(2, test="failure"), env_extra=PG_ENV)
check("darling-pg shard whose tests failed stands: exit", rc, 1)
rc, _ = run_script(pg_shard(1))
check("darling-pg shards under the default prefixes are not judged: exit", rc, 1)
rc, _ = run_script(leg(2), env_extra=PG_ENV)
check("PR test legs under the darling-pg prefixes are not judged: exit", rc, 1)

# #11015: a check that could not run exits 2, not 1, so fork-ci-result.py can leave a status alone and not write a failure.
with tempfile.TemporaryDirectory() as tmp:
    bad = os.path.join(tmp, "bad.json").replace("\\", "/")
    with open(bad, "w", encoding="utf-8") as fh:
        fh.write("this is not json")
    env = {k: v for k, v in os.environ.items() if not k.startswith(("GITHUB_", "FORGIVE_"))}
    done = subprocess.run([bash, script, "--jobs-file", bad], env=env, capture_output=True, text=True, timeout=60)
    check("jobs file that is not JSON: exit", done.returncode, 2)
    # A gh that fails on the jobs read, found first on PATH.
    fake = os.path.join(tmp, "bin")
    os.mkdir(fake)
    with open(os.path.join(fake, "gh"), "w", encoding="utf-8", newline="\n") as fh:
        fh.write("#!/usr/bin/env bash\necho 'HTTP 502' >&2\nexit 1\n")
    os.chmod(os.path.join(fake, "gh"), 0o755)
    api_env = dict(env, GITHUB_REPOSITORY="o/r", GITHUB_RUN_ID="1", GITHUB_RUN_ATTEMPT="1",
                   PATH=fake.replace("\\", "/") + os.pathsep + env.get("PATH", ""))
    done = subprocess.run([bash, script], env=api_env, capture_output=True, text=True, timeout=60)
    check("jobs API read fails: exit", done.returncode, 2)
    done = subprocess.run([bash, script], env=env, capture_output=True, text=True, timeout=60)
    check("run variables missing: exit", done.returncode, 2)
    # #11023: --jobs-file with no path, and a jobs file with nothing in it, check nothing: exit 2, not the exit 1 of "not forgiven".
    done = subprocess.run([bash, script, "--jobs-file"], env=env, capture_output=True, text=True, timeout=60)
    check("--jobs-file with no path: exit", done.returncode, 2)
    for label, text in (("empty", ""), ("whitespace only", " \n\t\n")):
        blank = os.path.join(tmp, "blank.json").replace("\\", "/")
        with open(blank, "w", encoding="utf-8", newline="") as fh:
            fh.write(text)
        done = subprocess.run([bash, script, "--jobs-file", blank], env=env, capture_output=True, text=True, timeout=60)
        check(f"{label} jobs file: exit", done.returncode, 2)

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("ci-forgive-cleanup-legs-test: all checks passed")
