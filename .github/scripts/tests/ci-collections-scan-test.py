"""Behaviour checks for ci-collections-scan.py (#10625): the detached scan a build job starts, and the wait that fails the job."""
import os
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
