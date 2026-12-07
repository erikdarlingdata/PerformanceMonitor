"""run-ci-leg.ps1 -DryRun with no built test assembly reads the class lists from the weights tables (#10625).

The Darling table holds classes outside the `Darling.Tests.` namespace (`PerformanceMonitor.Darling.Tests.*`). A dry run that kept
only `Darling.Tests.` keys left them out of the partition it printed, so it showed a split CI does not use. The script runs here
from an empty working directory, so no assembly is found and the weights path is the one that runs, even on a runner that
holds the fetched build.
"""
import json
import os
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
with tempfile.TemporaryDirectory() as empty:
    # Empty collection scans (every class is a main class): the empty working directory has no test sources to scan.
    for suite in ("darling", "lite"):
        open(os.path.join(empty, f"ci-collections-{suite}.txt"), "w").close()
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

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("run-ci-leg-dry-run: all checks passed")
