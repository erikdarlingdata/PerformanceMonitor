#!/usr/bin/env python3
"""Checks for pull-hub-image.sh (#11895): the reference it prints when Docker Hub answers, when only mirror.gcr.io answers
and when both refuse. A fake `docker` first on PATH refuses the registries FAKE_REFUSE names and logs each pull, so no check
talks to a registry. Needs bash on PATH.
Run: python -I .github/scripts/tests/pull-hub-image-test.py"""
import os
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
script = os.path.join(here, "..", "pull-hub-image.sh")
failures = []
image = "timescale/timescaledb:2.32.3-pg17@sha256:5e9d87b4a007faff6d15c1c9cef8dfecdb7a178a5dcc5cc01aac942504c97764"

FAKE_DOCKER = """#!/usr/bin/env bash
# docker pull --quiet <registry>/<image>: logs the reference, writes docker's usual stdout line and refuses a named registry
echo "$*" >> "$FAKE_LOG"
ref="${@: -1}"
echo "fake-docker-output"
for refused in $FAKE_REFUSE; do
  case "$ref" in "$refused"/*) echo "failed to fetch oauth token" >&2; exit 1;; esac
done
exit 0
"""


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
if not bash:
    print("pull-hub-image-test: bash must be on PATH")
    sys.exit(1)

with tempfile.TemporaryDirectory() as work:
    with open(os.path.join(work, "docker"), "w", encoding="utf-8", newline="\n") as fh:
        fh.write(FAKE_DOCKER)
    log = os.path.join(work, "calls.log")

    def run(refuse):
        open(log, "w").close()
        env = dict(os.environ, PATH=work + os.pathsep + os.environ["PATH"], FAKE_LOG=log, FAKE_REFUSE=refuse,
                   PULL_HUB_IMAGE_WAIT="0")
        done = subprocess.run([bash, script, image], env=env, capture_output=True, text=True)
        with open(log, encoding="utf-8") as fh:
            calls = [line.strip() for line in fh if line.strip()]
        return done, calls

    done, calls = run("")
    check("hub answers: exit", done.returncode, 0)
    check("hub answers: stdout is the Hub reference only", done.stdout.strip(), "docker.io/" + image)
    check("hub answers: one pull", calls, ["pull --quiet docker.io/" + image])

    done, calls = run("docker.io")
    check("mirror answers: exit", done.returncode, 0)
    check("mirror answers: stdout is the mirror reference only", done.stdout.strip(), "mirror.gcr.io/" + image)
    check("mirror answers: Hub tried first", calls, ["pull --quiet docker.io/" + image, "pull --quiet mirror.gcr.io/" + image])

    done, calls = run("docker.io mirror.gcr.io")
    check("both refuse: exit", done.returncode, 1)
    check("both refuse: nothing on stdout", done.stdout.strip(), "")
    check("both refuse: three rounds of both registries", len(calls), 6)
    check("both refuse: error annotation", "::error::" in done.stderr and "registry error" in done.stderr, True)

if failures:
    print("pull-hub-image-test FAILED:")
    for failure in failures:
        print("  " + failure)
    sys.exit(1)
print("pull-hub-image-test: all checks passed")
