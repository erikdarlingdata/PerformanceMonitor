"""run-ci-leg.ps1 -DryRun with no built test assembly reads the class lists from the weights tables (#10625).

The Darling table holds classes outside the `Darling.Tests.` namespace (`PerformanceMonitor.Darling.Tests.*`). A dry run that kept
only `Darling.Tests.` keys left them out of the partition it printed, so it showed a split CI does not use. The script runs here
from an empty working directory, so no assembly is found and the weights path is the one that runs, even on a runner that
holds the fetched build.
"""
import hashlib
import json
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
    print("run-ci-leg-dry-run: pwsh is not on PATH, so the dry run was not exercised")
    sys.exit(0)

with open(os.path.join(scripts, "darling-shard-weights.json"), encoding="utf-8") as f:
    table = json.load(f)["classes"]
outside = [k for k in table if k.startswith("PerformanceMonitor.Darling.Tests.")]

failures = []
head = subprocess.run(["git", "-C", scripts, "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
OTHER = "0" * 40


root = subprocess.run(["git", "-C", scripts, "rev-parse", "--show-toplevel"], capture_output=True, text=True, check=True).stdout.strip()
# #10655: a scan carries the `dir` and `tree` lines of its tests folder, which the leg checks as it checks `rev`.
headers = {suite: subprocess.run([sys.executable, "-I", os.path.join(scripts, "ci-collections-scan.py"), "fingerprint", os.path.join(root, d)],
                                 capture_output=True, text=True, check=True).stdout.replace("\r", "")
           for suite, d in (("darling", "Darling/Darling.Tests"), ("lite", "Lite.Tests"))}


def write_scans(folder, rev, *body):
    for suite in ("darling", "lite"):
        with open(os.path.join(folder, f"ci-collections-{suite}.txt"), "w", encoding="utf-8", newline="\n") as f:
            if rev:
                f.write(f"rev\t{rev}\n")
            f.write(headers[suite])
            f.write(f"body\t{len(body)}\t" + hashlib.sha256("\n".join(body).encode("utf-8")).hexdigest() + "\n")  # #10667: the count and digest of the rows
            for line in body:
                f.write(line + "\n")


def squash(text):
    """The error text with its colour codes, line wraps and error-view bars removed, so a phrase wrapped across lines still matches."""
    return re.sub(r"[\s|]+", "", re.sub(r"\x1b\[[0-9;]*m", "", text))


def dry_run(folder, *extra):
    return subprocess.run([pwsh, "-NoProfile", "-File", os.path.join(scripts, "run-ci-leg.ps1"), "-LegCount", "2", "-DryRun",
                           "-CollectionScanDir", folder, *extra], cwd=folder, capture_output=True, text=True, timeout=300)


with tempfile.TemporaryDirectory() as empty:
    # A scan made from this commit that puts no class in a sorted collection (every class is a main class): the empty working
    # directory has no test sources to scan. It needs a `use` line, as a scan with none is refused (#10650).
    write_scans(empty, head, "use\tNoSuchClass\tsome-collection")
    done = subprocess.run([pwsh, "-NoProfile", "-File", os.path.join(scripts, "run-ci-leg.ps1"), "-LegCount", "2", "-DryRun", "-AllLegs",
                           "-CollectionScanDir", empty], cwd=empty, capture_output=True, text=True, timeout=300)
    text = done.stdout
    if done.returncode != 0:
        failures.append(f"FAIL the dry run exited {done.returncode}: {text[-400:]} {done.stderr[-400:]}")
    listed = {ln.strip() for ln in text.splitlines()}
    # The packer drops a class the sources no longer declare, so only some of them are listed: at least one must be.
    kept = [ln for ln in listed if ln.startswith("PerformanceMonitor.Darling.Tests.")]
    if not kept:
        failures.append(f"FAIL the dry run listed none of the {len(outside)} classes the Darling table holds outside the Darling.Tests. prefix")

# #10650: a leg refuses a scan from another commit, and one with no `use` or `serial` line, instead of splitting its classes by it.
with tempfile.TemporaryDirectory() as folder:
    write_scans(folder, OTHER, "use\tNoSuchClass\tsome-collection")
    stale = dry_run(folder)
    out = squash(stale.stdout + stale.stderr)
    if stale.returncode == 0 or OTHER not in out or head not in out or "-CollectionScanDir" not in out:
        failures.append(f"FAIL a scan from another commit was not refused naming both commits: exit {stale.returncode}, {out[-500:]}")
    write_scans(folder, head)
    bare = dry_run(folder)
    if bare.returncode == 0 or "nouseorserialline" not in squash(bare.stdout + bare.stderr):
        failures.append(f"FAIL a scan with no use or serial line was not refused: exit {bare.returncode}, {(bare.stdout + bare.stderr)[-500:]}")
    write_scans(folder, None, "use\tNoSuchClass\tsome-collection")
    norev = dry_run(folder)
    if norev.returncode == 0 or "norevline" not in squash(norev.stdout + norev.stderr):
        failures.append(f"FAIL a scan with no rev line was not refused naming the missing line: exit {norev.returncode}, {(norev.stdout + norev.stderr)[-500:]}")

# #10889: a dry run with no built assembly lists from the weights table, which does not have a class added since its last refresh. Picking
# such a class is not a missing class (the real legs list the built assembly and place it by name hash), so the plan job's dry run says so
# in a plain line and prints no WARNING (#10864 printed one that read as a missing class).
with tempfile.TemporaryDirectory() as folder:
    write_scans(folder, head, "use\tNoSuchClass\tsome-collection")
    known = re.split(r"[.+/]", next(iter(table)))[-1]
    fresh = "BrandNewClassNoTableKnowsTests"
    new_pick = dry_run(folder, "-Areas", "classes", "-OnlyDarlingClasses", f"{known},{fresh}", "-Leg", "1")
    text = new_pick.stdout + new_pick.stderr
    if new_pick.returncode != 0:
        failures.append(f"FAIL a dry run that picks a class the weights table lacks exited {new_pick.returncode}: {text[-400:]}")
    if "WARNING" in text:
        failures.append(f"FAIL a dry run that picks a class the weights table lacks printed a WARNING: {text[-400:]}")
    if not re.search(r"#10889: 1 picked classes are not in the weights table yet .*: " + fresh, text):
        failures.append(f"FAIL a dry run that picks a class the weights table lacks did not name it in the plain line: {text[-400:]}")

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("run-ci-leg-dry-run: all checks passed")
