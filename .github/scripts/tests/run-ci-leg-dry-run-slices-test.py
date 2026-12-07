#!/usr/bin/env python3
"""Checks for run-ci-leg.ps1's dry run (#10636). Run: python -I .github/scripts/tests/run-ci-leg-dry-run-slices-test.py

  - a suite's slice that is empty on one leg runs nothing and does not fail the leg, in every plan and not only the classes plan:
    the packer places a class where the leg's modelled time grows least, so a leg can get no Lite class while the other legs run
    them all. The dry run prints what the real leg does with that slice, and the partition check still passes;
  - every run writes its class, parts and quarantine files in a temp folder of its own, so two runs at once on one machine (two dry
    runs from different worktrees) do not overwrite each other's files.
The dry run reads the class lists from the weights files when no test assembly is built, so these need no build.
CI's scripts leg runs every .py file of this folder when a change touches only .github/scripts/."""
import os
import re
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
scripts = os.path.normpath(os.path.join(here, ".."))
repo = os.path.normpath(os.path.join(scripts, "..", ".."))
leg_script = os.path.join(scripts, "run-ci-leg.ps1")
failures = []


def check(name, ok, detail=""):
    if not ok:
        failures.append(f"{name}: {detail}")


pwsh = shutil.which("pwsh")
if not pwsh:
    print("FAIL pwsh is not on the PATH: run-ci-leg.ps1 needs PowerShell 7")
    sys.exit(1)


# Empty collection scans (every class is a main class), as the build job hands a leg its own: a dry run that scanned the test
# sources for collections read both trees, about 20 s, in every run, and the checks here do not depend on which process a class is in.
scan_dir = tempfile.TemporaryDirectory()
# A leg refuses a scan from another commit and one with no `use` or `serial` line (#10650), so each scan names this commit and holds
# one `use` line for a class that does not exist.
head = subprocess.run(["git", "-C", scripts, "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
# #10655: a scan also carries the `dir` and `tree` lines of its tests folder, which `ci-collections-scan.py fingerprint` prints.
for suite, tests in (("darling", "Darling/Darling.Tests"), ("lite", "Lite.Tests")):
    header = subprocess.run([sys.executable, "-I", os.path.join(scripts, "ci-collections-scan.py"), "fingerprint", os.path.join(repo, tests)],
                            capture_output=True, text=True, check=True).stdout.replace("\r", "")
    with open(os.path.join(scan_dir.name, f"ci-collections-{suite}.txt"), "w", encoding="utf-8", newline="\n") as f:
        f.write(f"rev\t{head}\n{header}use\tNoSuchClass\tsome-collection\n")


out_dir = tempfile.TemporaryDirectory()


def dry_run(name, args, env=None):
    """Starts a dry run with its output in a file of its own, so the runs below go at once and none blocks on a full pipe."""
    log = open(os.path.join(out_dir.name, name + ".log"), "w", encoding="utf-8")
    p = subprocess.Popen([pwsh, "-NoProfile", "-File", leg_script, "-DryRun", "-CollectionScanDir", scan_dir.name] + args, cwd=repo, env=env,
                         stdout=log, stderr=subprocess.STDOUT, text=True)
    log.close()
    return p


def finish(name, p):
    """(exit code, the run's output)."""
    code = p.wait()
    with open(os.path.join(out_dir.name, name + ".log"), encoding="utf-8", errors="replace") as f:
        return code, f.read()


# Two runs at once, each with a temp folder the test owns: each leaves its own folder of class lists. They start first and run
# while the first check reads its leg count and runs.
temp = tempfile.TemporaryDirectory()
env = dict(os.environ, TMP=temp.name, TEMP=temp.name, TMPDIR=temp.name)
runs = {leg: dry_run(f"leg{leg}", ["-Leg", str(leg), "-LegCount", "2", "-Areas", "darling"], env) for leg in (1, 2)}

# The Lite classes that read a Darling file are few (the -Areas darling scope). With more legs than there are such classes, some
# leg gets none of them, whatever the cut is.
reads = subprocess.run([sys.executable, "-I", os.path.join(scripts, "ci-select.py"), "reads-classes", "--suite", "lite"],
                       cwd=repo, capture_output=True, text=True)
lite_reads = [ln for ln in reads.stdout.splitlines() if ln.strip()]
check("ci-select.py reads-classes lists Lite classes", reads.returncode == 0 and lite_reads, reads.stderr.strip()[:200])
every = None
if lite_reads:
    legs = len(lite_reads) + 3
    every = dry_run("all-legs", ["-LegCount", str(legs), "-Areas", "darling", "-AllLegs"])

for leg, p in runs.items():
    code, out = finish(f"leg{leg}", p)
    check(f"dry run of leg {leg} exits 0", code == 0, f"exit {code}; output tail: {out[-300:]!r}")
folders = [d for d in os.listdir(temp.name)
           if os.path.isdir(os.path.join(temp.name, d)) and any(f.endswith("-classes.txt") for f in os.listdir(os.path.join(temp.name, d)))]
check("each run writes its class lists in a folder of its own", len(folders) == 2, f"folders with class lists: {folders}")

if every is not None:
    code, out = finish("all-legs", every)
    empty = re.findall(r"^lite shard \d+: no class in this slice", out, re.M)
    check("an empty Lite slice on a leg of the darling plan runs no test and does not fail", len(empty) >= legs - len(lite_reads),
          f"{len(empty)} empty Lite slices over {legs} legs for {len(lite_reads)} classes; output tail: {out[-300:]!r}")
    check("the partition check passes with empty slices", code == 0 and "0 in more than one slice" in out and "FAILED" not in out,
          f"exit {code}; output tail: {out[-300:]!r}")

if failures:
    print("\n".join("FAIL " + f for f in failures))
    sys.exit(1)
print("run-ci-leg-dry-run-slices-test passed")
