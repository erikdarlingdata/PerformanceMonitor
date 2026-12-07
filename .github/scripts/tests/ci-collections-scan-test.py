"""Behaviour checks for ci-collections-scan.py (#10625): the detached scan a build job starts, and the wait that fails the job."""
import os
import re
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.join(here, "..", "ci-collections-scan.py")
failures = []


def check(name, actual, expected):
    if actual != expected:
        failures.append(f"FAIL {name}: expected {expected!r}, got {actual!r}")


def run(*args):
    return subprocess.run([sys.executable, "-I", SCRIPT, *args], capture_output=True, text=True, timeout=120)


def git(repo, *args):
    return subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@example.com", *args], capture_output=True, text=True, check=True).stdout.strip()


with tempfile.TemporaryDirectory() as tmp:
    tests_dir = os.path.join(tmp, "Tests")
    os.makedirs(tests_dir)
    git(tmp, "init", "-q")  # the scan records the commit its tests directory's repository is at (#10650)
    with open(os.path.join(tests_dir, "Sample.cs"), "w", encoding="utf-8") as f:
        f.write('namespace T;\n\n[Collection("serial-sample")]\npublic class SampleTests\n{\n}\n')
    git(tmp, "add", "Tests")
    git(tmp, "commit", "-q", "-m", "x")
    head = git(tmp, "rev-parse", "HEAD")
    out_dir = os.path.join(tmp, "out")
    os.makedirs(out_dir)

    # A scan that was started and finished: wait passes, and the file holds what `collections` printed for the class.
    check("start returns 0", run("start", "darling", tests_dir, "--out-dir", out_dir).returncode, 0)
    waited = run("wait", "darling", "--out-dir", out_dir, "--timeout", "60")
    check("wait passes after a scan", waited.returncode, 0)
    with open(os.path.join(out_dir, "ci-collections-darling.txt"), encoding="utf-8") as f:
        text = f.read()
    check("the output names the class's collection", "use\tSampleTests\tserial-sample" in text.replace("\r", ""), True)

    check("the output's first line is the commit it was made from", text.replace("\r", "").split("\n")[0], f"rev\t{head}")

    # #10655: the scan records the tests folder (relative to the repository root, forward slashes) and a fingerprint of its uncommitted
    # state, so a leg can refuse a scan made before an edit that leaves HEAD unchanged.
    check("the output records the folder it read", text.replace("\r", "").split("\n")[1], "dir\tTests")
    tree_line = text.replace("\r", "").split("\n")[2]
    check("the output records a tree fingerprint", bool(re.fullmatch(r"tree\t[0-9a-f]{64}", tree_line)), True)

    def fingerprint():
        done = run("fingerprint", tests_dir)
        return done.returncode, done.stdout.replace("\r", "")

    base = fingerprint()
    check("the fingerprint matches what the scan recorded", base, (0, f"dir\tTests\n{tree_line}\n"))
    check("the fingerprint is stable while nothing changes", fingerprint(), base)
    # A build writes bin/ and obj/ beside the sources, and a hosted leg downloads them: the repository's own .gitignore must hide them.
    shutil.copy(os.path.join(here, "..", "..", "..", ".gitignore"), os.path.join(tmp, ".gitignore"))
    git(tmp, "add", ".gitignore")
    git(tmp, "commit", "-q", "-m", "ignore")
    base = fingerprint()
    for built in ("bin/Release/Tests.dll", "obj/project.assets.json"):
        os.makedirs(os.path.dirname(os.path.join(tests_dir, built)), exist_ok=True)
        with open(os.path.join(tests_dir, built), "w", encoding="utf-8") as f:
            f.write("built")
    check("build output in bin and obj does not change the fingerprint", fingerprint(), base)
    sample = os.path.join(tests_dir, "Sample.cs")
    with open(sample, encoding="utf-8") as f:
        original = f.read()
    with open(sample, "w", encoding="utf-8", newline="\n") as f:
        f.write(original.replace('[Collection("serial-sample")]\n', ""))  # the edit that moves a class out of its collection and leaves HEAD alone
    edited = fingerprint()
    check("an uncommitted edit to a committed file changes the fingerprint", (edited[0], edited[1] != base[1]), (0, True))
    with open(sample, "w", encoding="utf-8", newline="\n") as f:
        f.write(original)
    check("undoing the edit restores the fingerprint", fingerprint(), base)
    fresh_file = os.path.join(tests_dir, "New.cs")
    with open(fresh_file, "w", encoding="utf-8", newline="\n") as f:
        f.write('[Collection("a")]\nclass A {}\n')
    added = fingerprint()
    check("a new untracked file changes the fingerprint", (added[0], added[1] != base[1]), (0, True))
    with open(fresh_file, "w", encoding="utf-8", newline="\n") as f:
        f.write('[Collection("b")]\nclass A {}\n')
    check("an edit to an untracked file changes the fingerprint", fingerprint()[1] not in (base[1], added[1]), True)
    os.remove(fresh_file)
    check("removing the new file restores the fingerprint", fingerprint(), base)

    # #10655: every line of a finished scan must be a known shape with its fields filled in, and the wait names the first that is not.
    # The header lines are present, so only the shape is wrong.
    header = "rev\tabc\ndir\tTests\ntree\t" + "0" * 64 + "\n"
    for index, bad in enumerate(("use\tOnlyClass", "use\tA\t", "use\t\tB", "use\tA\tB\tC", "serial", "serial\t", "serial\tA\tB", "bogus\tx", "", "rev\t")):
        name = f"shape{index}"
        with open(os.path.join(out_dir, f"ci-collections-{name}.txt"), "w", encoding="utf-8", newline="\n") as f:
            f.write(header + "use\tFine\tcol\n" + bad + "\n")
        with open(os.path.join(out_dir, f"ci-collections-{name}.rc"), "w", encoding="ascii") as f:
            f.write("0\n")
        shaped = run("wait", name, "--out-dir", out_dir, "--timeout", "5")
        check(f"wait refuses the line {bad!r} and names it", (shaped.returncode, f"line 5: {bad!r}" in shaped.stdout), (1, True))
    for index, missing in enumerate(("rev", "dir", "tree")):
        name = f"missing{index}"
        with open(os.path.join(out_dir, f"ci-collections-{name}.txt"), "w", encoding="utf-8", newline="\n") as f:
            f.write("".join(ln + "\n" for ln in header.splitlines() if not ln.startswith(missing + "\t")) + "use\tFine\tcol\n")
        with open(os.path.join(out_dir, f"ci-collections-{name}.rc"), "w", encoding="ascii") as f:
            f.write("0\n")
        short = run("wait", name, "--out-dir", out_dir, "--timeout", "5")
        check(f"wait refuses a scan with no {missing} line", (short.returncode, f"no {missing} line" in short.stdout), (1, True))

    # A tests folder outside any repository: the scan cannot record its commit, and wait says the scan failed, not that one program did.
    with tempfile.TemporaryDirectory() as outside:
        loose = os.path.join(outside, "Tests")
        os.makedirs(loose)
        no_repo_env = {**os.environ, "GIT_CEILING_DIRECTORIES": outside}
        subprocess.run([sys.executable, "-I", SCRIPT, "start", "loose", loose, "--out-dir", out_dir], env=no_repo_env, check=True, capture_output=True)
        lost = subprocess.run([sys.executable, "-I", SCRIPT, "wait", "loose", "--out-dir", out_dir, "--timeout", "30"], env=no_repo_env, capture_output=True, text=True)
        check("wait fails for a folder outside a repository and says what failed", (lost.returncode, "the collection scan exited 1" in lost.stdout, "git rev-parse HEAD failed" in lost.stdout), (1, True, True))

    # A scan that read no source fails the job instead of handing every leg an empty split. The folder is readable and its
    # sources name no collection, so the scan itself succeeds: its output holds the rev line and no use or serial line (#10650).
    bare_dir = os.path.join(tmp, "Bare")
    os.makedirs(bare_dir)
    with open(os.path.join(bare_dir, "Plain.cs"), "w", encoding="utf-8") as f:
        f.write("namespace T;\n\npublic class PlainTests\n{\n}\n")
    check("start returns 0 on a folder with no collection", run("start", "lite", bare_dir, "--out-dir", out_dir).returncode, 0)
    empty = run("wait", "lite", "--out-dir", out_dir, "--timeout", "60")
    check("wait fails on a scan with no use or serial line", (empty.returncode, "found nothing" in empty.stdout), (1, True))

    # A start into an --out-dir that is not there yet makes it: the worker could open no file in it and wrote no rc file, so wait stalled.
    fresh_dir = os.path.join(tmp, "not", "yet", "there")
    check("start returns 0 into a missing out dir", run("start", "darling", tests_dir, "--out-dir", fresh_dir).returncode, 0)
    fresh = run("wait", "darling", "--out-dir", fresh_dir, "--timeout", "15")
    check("wait passes after a start into a missing out dir", fresh.returncode, 0)

    # A scan that was never started (or whose process died) leaves no rc file: wait fails once its timeout passes.
    never = run("wait", "never", "--out-dir", out_dir, "--timeout", "1")
    check("wait fails when no scan was started", never.returncode, 1)

    # A scan that exited non-zero fails the job and prints its error text.
    with open(os.path.join(out_dir, "ci-collections-bad.txt"), "w", encoding="utf-8") as f:
        f.write("use\tX\ty\n")
    with open(os.path.join(out_dir, "ci-collections-bad.rc"), "w", encoding="ascii") as f:
        f.write("3\n")
    with open(os.path.join(out_dir, "ci-collections-bad.err"), "w", encoding="utf-8") as f:
        f.write("boom from the scan\n")
    bad = run("wait", "bad", "--out-dir", out_dir, "--timeout", "5")
    check("wait fails on a non-zero scan", (bad.returncode, "boom from the scan" in bad.stdout), (1, True))

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("ci-collections-scan: all checks passed")
