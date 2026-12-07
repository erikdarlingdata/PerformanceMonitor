#!/usr/bin/env python3
"""Checks for ci-plan-run.sh's changed-file list (#10828): a renamed file lists its old path as well as its new one, so a file
moved out of a build input still counts as a change to that input. Only the push branch is checked: the pull request branch
reads the files API through `gh --jq`, and a fake gh would need jq, which not every machine that runs the script tests has.
Run: python -I .github/scripts/tests/ci-plan-run-test.py"""
import os
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
script = os.path.join(here, "..", "ci-plan-run.sh").replace("\\", "/")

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


def git(cwd, *args):
    return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args], cwd=cwd, check=True,
                          capture_output=True, text=True).stdout.strip()


def run_plan(cwd, env_extra):
    """Runs the real ci-plan-run.sh in cwd. It goes on to call the plan's python scripts by a relative path, which this folder
    does not have, so its exit code is not checked: the list it wrote before that (changed.txt) is what is read."""
    env = dict(os.environ)
    env.update({"BASE_REF": "dev", "HEAD_REF": "fix/1-x", "LABELS": "", "GITHUB_OUTPUT": os.path.join(cwd, "out.txt"),
                "DECIDE_ONLY": "true", "GITHUB_REPOSITORY": "o/r", "PR_NUMBER": "1"})
    env.update(env_extra)
    subprocess.run([bash, script], cwd=cwd, env=env, capture_output=True, text=True)
    with open(os.path.join(cwd, "changed.txt"), encoding="utf-8") as fh:
        return sorted(line.strip() for line in fh if line.strip())


with tempfile.TemporaryDirectory() as tmp:
    # A push of one commit that renames a file (the .cs file moves under docs/) lists the old path and the new one.
    repo = os.path.join(tmp, "repo")
    os.makedirs(os.path.join(repo, "src"))
    git(repo, "init", "-q")
    with open(os.path.join(repo, "src", "Widget.cs"), "w", encoding="utf-8", newline="\n") as fh:
        fh.write("class Widget { }\n" * 20)
    git(repo, "add", "src/Widget.cs")
    git(repo, "commit", "-q", "-m", "first")
    before = git(repo, "rev-parse", "HEAD")
    os.makedirs(os.path.join(repo, "docs"))
    git(repo, "mv", "src/Widget.cs", "docs/Widget.cs")
    git(repo, "commit", "-q", "-m", "move")
    pushed = run_plan(repo, {"EVENT_NAME": "push", "PUSH_FORCED": "false", "PUSH_BEFORE": before})
    check("a push that renames a file lists the old and the new path", pushed, ["docs/Widget.cs", "src/Widget.cs"])

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("ci-plan-run checks passed")
