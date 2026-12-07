"""run-ci-leg.ps1 -CollectionScanDir refuses a scan that is for another folder, another uncommitted state or malformed (#10655).

A saved scan whose `rev` matches the leg's HEAD can still be wrong: it was made from another suite's folder (`ci-collections-scan.py
start darling Lite.Tests`), after an uncommitted edit to a [Collection] attribute, or it holds a line the leg would skip without a word
(`use<TAB>Class` lost that class's collection). Each case is one dry-run leg. The scan-side half is in ci-collections-scan-test.py,
and the case where a good scan is accepted is in run-ci-leg-dry-run-test.py.
"""
import os
import re
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
scripts = os.path.normpath(os.path.join(here, ".."))
pwsh = shutil.which("pwsh")
if not pwsh:
    print("run-ci-leg-scan-check: pwsh is not on PATH, so the leg was not exercised")
    sys.exit(0)

failures = []
head = subprocess.run(["git", "-C", scripts, "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
root = subprocess.run(["git", "-C", scripts, "rev-parse", "--show-toplevel"], capture_output=True, text=True, check=True).stdout.strip()
SUITES = (("darling", "Darling/Darling.Tests"), ("lite", "Lite.Tests"))
# The `dir` and `tree` lines the scan would record for each suite's folder: the same code the leg runs on its own copy.
own = {suite: dict(ln.split("\t") for ln in subprocess.run([sys.executable, "-I", os.path.join(scripts, "ci-collections-scan.py"), "fingerprint",
                                                            os.path.join(root, d)], capture_output=True, text=True, check=True).stdout.replace("\r", "").splitlines())
       for suite, d in SUITES}


def write_scans(folder, dirs=None, tree=None, body=("use\tNoSuchClass\tsome-collection",)):
    """A scan of this commit for each suite. `dirs` names the folder each file claims to have read, `tree` replaces the fingerprint."""
    for suite, d in SUITES:
        claimed = (dirs or {}).get(suite, own[suite]["dir"])
        with open(os.path.join(folder, f"ci-collections-{suite}.txt"), "w", encoding="utf-8", newline="\n") as f:
            f.write(f"rev\t{head}\ndir\t{claimed}\ntree\t{tree or own[suite]['tree']}\n")
            for line in body:
                f.write(line + "\n")


def squash(text):
    """The error text with its colour codes, line wraps, error-view bars and whitespace removed, so a phrase wrapped across lines still matches."""
    return re.sub(r"[\s|]+", "", re.sub(r"\x1b\[[0-9;]*m", "", text))


def refused(folder):
    done = subprocess.run([pwsh, "-NoProfile", "-File", os.path.join(scripts, "run-ci-leg.ps1"), "-LegCount", "2", "-DryRun",
                           "-CollectionScanDir", folder], cwd=folder, capture_output=True, text=True, timeout=300)
    return done.returncode, squash(done.stdout + done.stderr)


with tempfile.TemporaryDirectory() as folder:
    # 2. A scan of the other suite's folder: the Darling file holds the Lite scan, as `start darling Lite.Tests` writes it.
    write_scans(folder, dirs={"darling": "Lite.Tests", "lite": "Darling/Darling.Tests"})
    code, out = refused(folder)
    if code == 0 or "readthetestsfolder'Lite.Tests'" not in out and "readthetestsfolder'Darling/Darling.Tests'" not in out or "-CollectionScanDir" not in out:
        failures.append(f"FAIL a scan of another suite's folder was not refused naming the folder: exit {code}, {out[-500:]}")

    # 1. A scan made with other uncommitted changes to the tests folder: the same commit, a different fingerprint.
    zero = "0" * 64
    write_scans(folder, tree=zero)
    code, out = refused(folder)
    if code == 0 or "otheruncommittedchanges" not in out or zero not in out or "-CollectionScanDir" not in out:
        failures.append(f"FAIL a scan with another uncommitted state was not refused naming its tree: exit {code}, {out[-500:]}")

    # 3. A line that is not one of the known shapes with its fields filled in, each refused naming the line.
    for bad, shown in (("use\tOnlyClass", "useOnlyClass"), ("use\tSomeClass\t", "useSomeClass"), ("serial\tA\tB", "serialAB"), ("bogus\tx", "bogusx")):
        write_scans(folder, body=("use\tNoSuchClass\tsome-collection", bad))
        code, out = refused(folder)
        if code == 0 or "fieldsfilledin" not in out or f"'{shown}'" not in out:
            failures.append(f"FAIL the malformed line {bad!r} was not refused naming it: exit {code}, {out[-500:]}")

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("run-ci-leg-scan-check: all checks passed")
