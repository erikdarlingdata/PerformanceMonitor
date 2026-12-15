#!/usr/bin/env python3
"""Checks for post-commit-status.sh (#11794): the commit status write is tried up to three times. Each check puts a fake `gh` first on
PATH that counts its calls, records its arguments and fails the calls it is told to, and runs the script with POST_STATUS_SLEEPS
set to "0 0" so no pause is waited. Needs bash on PATH.
Run: python -I .github/scripts/tests/post-commit-status-test.py"""
import os
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
script = os.path.join(here, "..", "post-commit-status.sh")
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
if not bash:
    print("post-commit-status-test: bash must be on PATH")
    sys.exit(1)

# The fake gh: the call number is the line count of calls.log, a call fails when its number is in $FAKE_GH_FAIL (a space-separated list).
# A failed call prints a reply to stdout and a message to stderr. A good call prints a reply to stdout, which the script must discard.
FAKE_GH = """#!/usr/bin/env bash
echo "$*" >> "$FAKE_GH_DIR/calls.log"
n=$(wc -l < "$FAKE_GH_DIR/calls.log" | tr -d ' ')
for f in $FAKE_GH_FAIL; do
  if [ "$f" = "$n" ]; then echo 'half a reply'; echo "unexpected end of JSON input (call $n)" >&2; exit 1; fi
done
echo '{"id":1}'
exit 0
"""


def run(fail, sleeps="0 0", args=None):
    with tempfile.TemporaryDirectory() as tmp:
        fake_dir = os.path.join(tmp, "bin")
        os.mkdir(fake_dir)
        gh = os.path.join(fake_dir, "gh")
        with open(gh, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(FAKE_GH)
        os.chmod(gh, 0o755)
        calls = os.path.join(tmp, "calls.log")
        open(calls, "w").close()
        env = {k: v for k, v in os.environ.items() if not k.startswith(("GITHUB_", "POST_STATUS_", "FAKE_GH_"))}
        env.update(PATH=fake_dir.replace("\\", "/") + os.pathsep + env.get("PATH", ""), FAKE_GH_DIR=tmp.replace("\\", "/"),
                   FAKE_GH_FAIL=fail, POST_STATUS_SLEEPS=sleeps)
        argv = args if args is not None else ["o/r", "a" * 40, "success", "CI result", "All green", "https://example.invalid/run/1"]
        done = subprocess.run([bash, script, *argv], env=env, capture_output=True, text=True, timeout=60)
        with open(calls, encoding="utf-8") as fh:
            lines = fh.read().splitlines()
    return done, lines


# The first call fails, the second succeeds: exit 0 after two calls, one warning that carries gh's message, and no reply on stdout.
done, calls = run("1")
check("first call fails: exit", done.returncode, 0)
check("first call fails: calls", len(calls), 2)
check("first call fails: one warning", done.stdout.count("::warning"), 1)
check("first call fails: the warning has gh's stderr", "unexpected end of JSON input (call 1)" in done.stdout, True)
check("first call fails: gh's reply is discarded", "half a reply" in done.stdout or '"id"' in done.stdout, False)

# The call sites' fields reach gh unchanged, in the same form each wrote before.
check("fields: the endpoint", calls[0].startswith("api repos/o/r/statuses/" + "a" * 40), True)
for field in ("state=success", "context=CI result", "description=All green", "target_url=https://example.invalid/run/1"):
    check(f"fields: -f {field}", f"-f {field}" in calls[0], True)

# The first try succeeds: one call, no warning.
done, calls = run("")
check("first call succeeds: exit", done.returncode, 0)
check("first call succeeds: calls", len(calls), 1)
check("first call succeeds: no warning", "::warning" in done.stdout, False)

# Two failures then a success: the third try is the last and it is enough.
done, calls = run("1 2")
check("third call succeeds: exit", done.returncode, 0)
check("third call succeeds: calls", len(calls), 3)
check("third call succeeds: two warnings", done.stdout.count("::warning"), 2)

# All three fail: exit non-zero after three calls, three warnings, and no fourth call.
done, calls = run("1 2 3 4")
check("all three fail: exit", done.returncode, 1)
check("all three fail: calls", len(calls), 3)
check("all three fail: three warnings", done.stdout.count("::warning"), 3)

# The pauses are read from POST_STATUS_SLEEPS: one number is one pause, so two tries.
done, calls = run("1 2 3", sleeps="0")
check("one pause: exit", done.returncode, 1)
check("one pause: calls", len(calls), 2)

# A wrong argument count is a caller mistake: exit 2, gh never called.
done, calls = run("", args=["o/r", "a" * 40, "success"])
check("wrong argument count: exit", done.returncode, 2)
check("wrong argument count: calls", len(calls), 0)

if failures:
    for failure in failures:
        print("FAIL " + failure)
    print(f"post-commit-status-test: {len(failures)} FAILED")
    sys.exit(1)
print("post-commit-status-test: all passed")
