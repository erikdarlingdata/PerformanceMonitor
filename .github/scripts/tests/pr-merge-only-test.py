#!/usr/bin/env python3
"""Checks for pr-merge-only.sh (#11282): whether every commit a push added after an approved head only merged the
base branch in. Each check builds a throwaway git repository (a base branch `dev` and a pull request branch `feature`),
runs the script with the three SHAs and compares its exit code: 0 is "merge-only" (the follow-up pass is skipped), 1 is
anything else. It needs git 2.38 or later (merge-tree --write-tree) and bash on PATH.
Run: python -I .github/scripts/tests/pr-merge-only-test.py [path of a script to test instead of ../pr-merge-only.sh]"""
import os
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
script = os.path.abspath(sys.argv[1]) if len(sys.argv) > 1 else os.path.join(here, "..", "pr-merge-only.sh")
failures = []
checks = 0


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
if not bash or not shutil.which("git"):
    print("pr-merge-only-test: bash and git must be on PATH (bash %s, git %s)" % (bash, shutil.which("git")))
    sys.exit(1)

env = dict(os.environ)
env.update({
    "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com",
    "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com",
    "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull, "GIT_CONFIG_NOSYSTEM": "1",
})


class Repo:
    def __init__(self, root):
        self.root = root

    def git(self, *args, ok=True):
        p = subprocess.run(["git", "-c", "core.autocrlf=false", "-c", "core.fileMode=true", *args], cwd=self.root,
                           env=env, capture_output=True, text=True)
        if ok and p.returncode != 0:
            raise RuntimeError("git %s failed: %s %s" % (" ".join(args), p.stdout, p.stderr))
        return p

    def write(self, name, text):
        with open(os.path.join(self.root, name), "w", newline="\n") as f:
            f.write(text)

    def commit(self, message):
        self.git("add", "-A")
        self.git("commit", "-q", "-m", message)
        return self.sha()

    def sha(self, rev="HEAD"):
        return self.git("rev-parse", rev).stdout.strip()


def lines(prefix, count):
    return "".join("%s %d\n" % (prefix, i) for i in range(count))


def new_repo():
    """dev holds a.txt (60 lines), b.txt and c.txt. feature adds one commit, F1, which edits line 5 of a.txt and is the
    approved head. Returns the repo, checked out on feature."""
    root = tempfile.mkdtemp(prefix="pr-merge-only-")
    repo = Repo(root)
    repo.git("init", "-q", "-b", "dev")
    repo.write("a.txt", lines("a", 60))
    repo.write("b.txt", lines("b", 30))
    repo.write("c.txt", lines("c", 30))
    repo.commit("base")
    repo.git("checkout", "-q", "-b", "feature")
    text = lines("a", 60).replace("a 5\n", "a 5 feature edit\n")
    repo.write("a.txt", text)
    repo.f1 = repo.commit("F1: the approved head")
    repo.git("checkout", "-q", "dev")
    return repo


def dev_commit(repo, name, old, new, message):
    """A commit on dev that replaces `old` with `new` in a file; returns the new dev tip."""
    repo.git("checkout", "-q", "dev")
    path = os.path.join(repo.root, name)
    with open(path, newline="") as f:
        text = f.read()
    repo.write(name, text.replace(old, new))
    return repo.commit(message)


def run(repo, approved, new, base):
    p = subprocess.run([bash, script, approved, new, base], cwd=repo.root, env=env, capture_output=True, text=True)
    return p.returncode, (p.stdout + p.stderr).strip()


def check(name, repo, approved, new, base, expect_skip):
    global checks
    checks += 1
    code, out = run(repo, approved, new, base)
    got_skip = code == 0
    if got_skip != expect_skip:
        failures.append("%s: expected %s, got exit %d (%s)" % (
            name, "merge-only (exit 0)" if expect_skip else "not merge-only (exit 1)", code, out[:200]))
    elif not expect_skip and code != 1:
        failures.append("%s: a refusal must exit 1, got %d (%s)" % (name, code, out[:200]))


repos = []


def merge_chain(count):
    """A repo whose feature branch merges dev `count` times, each time after a new dev commit that adds a file.
    Returns the repo, the last dev tip and the feature tip."""
    r = new_repo()
    repos.append(r.root)
    tip = r.sha("dev")
    for i in range(count):
        r.git("checkout", "-q", "dev")
        r.write("d%d.txt" % i, "dev file %d\n" % i)
        tip = r.commit("D%d" % i)
        r.git("checkout", "-q", "feature")
        r.git("merge", "-q", "--no-edit", "dev")
    return r, tip, r.sha()


def fresh():
    repo = new_repo()
    repos.append(repo.root)
    return repo


try:
    # A clean merge of the base: skip.
    r = fresh()
    d1 = dev_commit(r, "b.txt", "b 3\n", "b 3 dev edit\n", "D1")
    r.git("checkout", "-q", "feature")
    r.git("merge", "-q", "--no-edit", "dev")
    check("a clean merge of the base", r, r.f1, r.sha(), d1, True)

    # Two clean merges in a row: skip.
    r = fresh()
    dev_commit(r, "b.txt", "b 3\n", "b 3 dev edit\n", "D1")
    r.git("checkout", "-q", "feature")
    r.git("merge", "-q", "--no-edit", "dev")
    d2 = dev_commit(r, "c.txt", "c 4\n", "c 4 dev edit\n", "D2")
    r.git("checkout", "-q", "feature")
    r.git("merge", "-q", "--no-edit", "dev")
    check("two clean merges in a row", r, r.f1, r.sha(), d2, True)

    # A merge that also folds in an edit of the author's: no skip.
    r = fresh()
    d1 = dev_commit(r, "b.txt", "b 3\n", "b 3 dev edit\n", "D1")
    r.git("checkout", "-q", "feature")
    r.git("merge", "-q", "--no-commit", "--no-ff", "dev")
    r.write("c.txt", lines("c", 30).replace("c 9\n", "c 9 smuggled in\n"))
    r.commit("merge dev, and one more edit")
    check("a merge plus an extra edit", r, r.f1, r.sha(), d1, False)

    # A clean merge, then one more edit: no skip (the second commit is not a merge).
    r = fresh()
    d1 = dev_commit(r, "b.txt", "b 3\n", "b 3 dev edit\n", "D1")
    r.git("checkout", "-q", "feature")
    r.git("merge", "-q", "--no-edit", "dev")
    r.write("c.txt", lines("c", 30).replace("c 9\n", "c 9 later edit\n"))
    r.commit("a plain edit after the merge")
    check("a clean merge, then an ordinary commit", r, r.f1, r.sha(), d1, False)

    # A conflicting merge resolved by hand: no skip.
    r = fresh()
    d1 = dev_commit(r, "a.txt", "a 5\n", "a 5 dev edit\n", "D1 conflicts with F1")
    r.git("checkout", "-q", "feature")
    merged = r.git("merge", "--no-edit", "dev", ok=False)
    if merged.returncode == 0:
        failures.append("setup: the conflicting merge did not conflict")
    r.write("a.txt", lines("a", 60).replace("a 5\n", "a 5 resolved by hand\n"))
    r.commit("merge dev, resolved by hand")
    check("a conflicting merge resolved by hand", r, r.f1, r.sha(), d1, False)

    # An ordinary commit that moves a hunk to another place with matching context: no skip.
    r = fresh()
    d1 = r.sha("dev")
    r.git("checkout", "-q", "feature")
    text = lines("a", 60).replace("a 5\n", "a 5 feature edit\n").splitlines(keepends=True)
    moved = text[4:5]
    del text[4:5]
    text[40:40] = moved
    r.write("a.txt", "".join(text))
    r.commit("F2: move the edited line down")
    check("an ordinary commit that moves a hunk", r, r.f1, r.sha(), d1, False)

    # A mode change: no skip.
    r = fresh()
    d1 = r.sha("dev")
    r.git("checkout", "-q", "feature")
    r.git("update-index", "--chmod=+x", "b.txt")
    r.git("commit", "-q", "-m", "F2: chmod +x")
    check("a chmod +x commit", r, r.f1, r.sha(), d1, False)

    # A force-push: the approved head is no ancestor of the new head. The history was rewritten, then dev merged.
    r = fresh()
    d1 = dev_commit(r, "b.txt", "b 3\n", "b 3 dev edit\n", "D1")
    r.git("checkout", "-q", "-b", "rewritten", "dev")
    r.write("a.txt", lines("a", 60).replace("a 5\n", "a 5 feature edit\n"))
    r.commit("F1 again, rebuilt on dev")
    d2 = dev_commit(r, "c.txt", "c 4\n", "c 4 dev edit\n", "D2")
    r.git("checkout", "-q", "rewritten")
    r.git("merge", "-q", "--no-edit", "dev")
    check("a force-push", r, r.f1, r.sha(), d2, False)

    # A clean merge of a branch that is not the base branch: no skip.
    r = fresh()
    d1 = r.sha("dev")
    r.git("checkout", "-q", "-b", "other", "dev")
    r.write("c.txt", lines("c", 30).replace("c 7\n", "c 7 other branch\n"))
    r.commit("O1 on another branch")
    r.git("checkout", "-q", "feature")
    r.git("merge", "-q", "--no-edit", "other")
    check("a clean merge of a branch that is not the base", r, r.f1, r.sha(), d1, False)

    # The same head twice, and an argument that is no SHA: no skip.
    r = fresh()
    check("the new head is the approved head", r, r.f1, r.f1, r.sha("dev"), False)
    check("an argument that is not a SHA", r, r.f1, "--help", r.sha("dev"), False)

    # #11282: the chain cap. Twenty clean merges are still merge-only, a twenty-first is not (a long chain
    # would run the decide job out of time).
    r, tip, head = merge_chain(20)
    check("twenty clean merges in a row", r, r.f1, head, tip, True)
    r, tip, head = merge_chain(21)
    check("twenty-one clean merges in a row", r, r.f1, head, tip, False)
finally:
    for root in repos:
        shutil.rmtree(root, ignore_errors=True)

if failures:
    for f in failures:
        print("FAIL " + f)
    print("pr-merge-only-test: Total: %d, Failed: %d" % (checks, len(failures)))
    sys.exit(1)
print("pr-merge-only-test: Total: %d, Failed: 0" % checks)
