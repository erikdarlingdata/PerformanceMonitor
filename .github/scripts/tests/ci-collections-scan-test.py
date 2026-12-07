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


with tempfile.TemporaryDirectory() as tmp:
    tests_dir = os.path.join(tmp, "Tests")
    os.makedirs(tests_dir)
    with open(os.path.join(tests_dir, "Sample.cs"), "w", encoding="utf-8") as f:
        f.write('namespace T;\n\n[Collection("serial-sample")]\npublic class SampleTests\n{\n}\n')
    out_dir = os.path.join(tmp, "out")
    os.makedirs(out_dir)

    # A scan that was started and finished: wait passes, and the file holds what `collections` printed for the class.
    check("start returns 0", run("start", "darling", tests_dir, "--out-dir", out_dir).returncode, 0)
    waited = run("wait", "darling", "--out-dir", out_dir, "--timeout", "60")
    check("wait passes after a scan", waited.returncode, 0)
    with open(os.path.join(out_dir, "ci-collections-darling.txt"), encoding="utf-8") as f:
        text = f.read()
    check("the output names the class's collection", "use\tSampleTests\tserial-sample" in text.replace("\r", ""), True)

    # A scan that read no source (a wrong tests directory) fails the job instead of handing every leg an empty split.
    run("start", "lite", os.path.join(tmp, "NoSuchDir"), "--out-dir", out_dir)
    empty = run("wait", "lite", "--out-dir", out_dir, "--timeout", "60")
    check("wait fails on an empty scan", empty.returncode, 1)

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
