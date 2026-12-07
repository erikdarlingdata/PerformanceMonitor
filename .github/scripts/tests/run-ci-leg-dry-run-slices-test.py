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
for suite in ("darling", "lite"):
    open(os.path.join(scan_dir.name, f"ci-collections-{suite}.txt"), "w").close()


def dry_run(args, env=None):
    return subprocess.Popen([pwsh, "-NoProfile", "-File", leg_script, "-DryRun", "-CollectionScanDir", scan_dir.name] + args, cwd=repo, env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)


# The Lite classes that read a Darling file are few (the -Areas darling scope). With more legs than there are such classes, some
# leg gets none of them, whatever the cut is.
reads = subprocess.run([sys.executable, "-I", os.path.join(scripts, "ci-select.py"), "reads-classes", "--suite", "lite"],
                       cwd=repo, capture_output=True, text=True)
lite_reads = [ln for ln in reads.stdout.splitlines() if ln.strip()]
check("ci-select.py reads-classes lists Lite classes", reads.returncode == 0 and lite_reads, reads.stderr.strip()[:200])
if lite_reads:
    legs = len(lite_reads) + 3
    p = dry_run(["-LegCount", str(legs), "-Areas", "darling", "-AllLegs"])
    out = p.communicate()[0]
    empty = re.findall(r"^lite shard \d+: no class in this slice", out, re.M)
    check("an empty Lite slice on a leg of the darling plan runs no test and does not fail", len(empty) >= legs - len(lite_reads),
          f"{len(empty)} empty Lite slices over {legs} legs for {len(lite_reads)} classes; output tail: {out[-300:]!r}")
    check("the partition check passes with empty slices", p.returncode == 0 and "0 in more than one slice" in out and "FAILED" not in out,
          f"exit {p.returncode}; output tail: {out[-300:]!r}")

# Two runs at once, each with a temp folder the test owns: each leaves its own folder of class lists.
with tempfile.TemporaryDirectory() as temp:
    env = dict(os.environ, TMP=temp, TEMP=temp, TMPDIR=temp)
    runs = [dry_run(["-Leg", str(leg), "-LegCount", "2", "-Areas", "darling"], env) for leg in (1, 2)]
    for leg, p in enumerate(runs, 1):
        out = p.communicate()[0]
        check(f"dry run of leg {leg} exits 0", p.returncode == 0, f"exit {p.returncode}; output tail: {out[-300:]!r}")
    folders = [d for d in os.listdir(temp)
               if os.path.isdir(os.path.join(temp, d)) and any(f.endswith("-classes.txt") for f in os.listdir(os.path.join(temp, d)))]
    check("each run writes its class lists in a folder of its own", len(folders) == 2, f"folders with class lists: {folders}")

if failures:
    print("\n".join("FAIL " + f for f in failures))
    sys.exit(1)
print("run-ci-leg-dry-run-test passed")
