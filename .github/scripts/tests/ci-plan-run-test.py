#!/usr/bin/env python3
"""Checks for ci-plan-run.sh's changed-file list (#10828): a renamed file lists its old path as well as its new one, so a file
moved out of a build input still counts as a change to that input. The pull request branch reads the files API through
`gh --jq`: its check (#10838) puts a fake gh on PATH that prints the list the --jq filter would have produced, so it needs no jq.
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
    # diff.renames and commit.gpgsign are set here so the machine's git config cannot change what the repository does.
    return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "diff.renames=true",
                           "-c", "commit.gpgsign=false", *args], cwd=cwd, check=True,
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

    # #10838: a pull request whose file list reaches the 3000-line cutoff still fails the path rules when it holds a deprecated/
    # path. The plan reads the cut-off marker, so the rules run on the full list. A fake gh prints the filtered list.
    pr_dir = os.path.join(tmp, "pr")
    os.makedirs(os.path.join(pr_dir, ".github", "scripts"))
    shutil.copy(os.path.join(here, "..", "ci-path-rules.py"), os.path.join(pr_dir, ".github", "scripts", "ci-path-rules.py"))
    fake_bin = os.path.join(tmp, "bin")
    os.makedirs(fake_bin)
    fake_gh = os.path.join(fake_bin, "gh")
    with open(fake_gh, "w", encoding="utf-8", newline="\n") as fh:
        fh.write('#!/usr/bin/env bash\ncat "$FAKE_GH_LIST"\n')
    os.chmod(fake_gh, 0o755)

    def run_pr(name, lines):
        list_file = os.path.join(tmp, name + "-list.txt")
        with open(list_file, "w", encoding="utf-8", newline="\n") as fh:
            fh.write("".join(line + "\n" for line in lines))
        env = dict(os.environ)
        env.update({"BASE_REF": "dev", "HEAD_REF": "fix/1-x", "LABELS": "", "GITHUB_OUTPUT": os.path.join(pr_dir, "out.txt"),
                    "GITHUB_REPOSITORY": "o/r", "PR_NUMBER": "1", "EVENT_NAME": "pull_request", "FAKE_GH_LIST": list_file,
                    "PATH": fake_bin + os.pathsep + os.environ["PATH"]})
        env.pop("DECIDE_ONLY", None)
        done = subprocess.run([bash, script], cwd=pr_dir, env=env, capture_output=True, text=True)
        return done.stdout + done.stderr

    filler = ["src/File%d.cs" % i for i in range(2999)]
    under = run_pr("under", filler[:100] + ["deprecated/Dashboard/Old.cs"])
    check("a pull request under the cutoff that edits deprecated/ fails the path rules", "A frozen folder changed" in under, True)
    for label, lines in (("last", filler + ["deprecated/Dashboard/Old.cs"]),
                         ("first", ["deprecated/Dashboard/Old.cs"] + filler),
                         ("mixed case", filler + ["Deprecated/Dashboard/Old.cs"])):
        cut = run_pr("cut-" + label, lines)
        check("a list at the 3000-line cutoff with a deprecated/ path (%s) still fails the path rules" % label,
              "A frozen folder changed" in cut, True)
    clean = run_pr("clean", filler + ["src/Last.cs"])
    check("a list at the 3000-line cutoff with no deprecated/ path passes the path rules", "no rule broken" in clean, True)
    check("the cutoff warning still fires", "Changed-file list may be cut" in clean, True)

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("ci-plan-run checks passed")
