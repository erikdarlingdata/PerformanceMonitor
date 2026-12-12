#!/usr/bin/env python3
"""Checks that TestMapShadowGuardTests and CiSelectReplayGuardTests run on a pull request only when one of their inputs changes (#11437).
They are in the Guard stage no longer, so the Guard stage does not run them on every pull request. What selects them instead is the
test map's text patterns, which test-map.py builds from the paths a test source names (a literal or a path written in a comment).
This builds those patterns from the real sources, and asks ci-select.py which classes a change selects.
Run: python -I .github/scripts/tests/ci-input-guards-test.py"""
import importlib.util
import os
import subprocess
import sys

here = os.path.dirname(os.path.abspath(__file__))
scripts = os.path.join(here, "..")
root = os.path.abspath(os.path.join(scripts, "..", ".."))


def load(name, file):
    spec = importlib.util.spec_from_file_location(name, os.path.join(scripts, file))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


cs = load("ci_select", "ci-select.py")
tm = load("test_map", "test-map.py")

failures = []


def check(name, actual, expected):
    if actual != expected:
        failures.append(f"{name}: expected {expected!r}, got {actual!r}")


# What each class reads: the files a change to which can move its result.
INPUTS = {
    "TestMapShadowGuardTests": [
        ".github/scripts/test-map.py", ".github/scripts/altcover-probe.py", ".github/scripts/ci-select.py",
        ".github/scripts/run-darling-pg-shard.ps1", ".github/scripts/run-lite-shard.ps1", ".github/scripts/quarantine-leg.ps1",
        ".github/scripts/crash-dumps.ps1", "Lite.Tests/ParitySource.cs"],
    "CiSelectReplayGuardTests": [
        ".github/scripts/ci-select.py", ".github/workflows/build.yml", ".github/darling-paths-filter.yml", ".github/lite-paths-filter.yml",
        ".github/darling-tree-paths-filter.yml", ".github/ci-history/failures.jsonl", ".github/ci-history/replay-accepted.txt",
        "Lite.Tests/Lite.Tests.csproj", "Darling/Darling.Tests/Darling.Tests.csproj"],
}
PRODUCT_ONLY = ["Darling/PerformanceMonitor.Darling.Storage/PgMigrations.cs", "Lite/Services/ServerManager.cs",
                "PerformanceMonitor.Common/Models/FilterOperator.cs", "Dashboard/MainWindow.xaml.cs"]

# The class scan: neither class carries Stage=Guard, so the Guard stage (trait Stage=Guard) and the plan's Guard classes leave them out.
classes = cs.scan_classes(root, reads=False)
for cls in INPUTS:
    check(f"{cls} is a Lite class the scan finds", cls in classes["lite"], True)
    check(f"{cls} is not in the Guard stage", "Stage=Guard" in classes["lite"].get(cls, set()), False)

# The patterns the nightly map would hold for each class: test-map.py's reading of the real source.
tracked = subprocess.run(["git", "-C", root, "ls-files"], capture_output=True, text=True, check=True).stdout.splitlines()
repo = tm.Repo(root, [f for f in tracked if f])
patterns = {}
for cls in INPUTS:
    rel = f"Lite.Tests/{cls}.cs"
    info = tm.analyze_source(tm.read_text(root, rel), repo, rel, {cls})
    patterns[cls] = info["patterns"]
    check(f"{cls}: test-map.py does not read the whole tree for it", info["tree"], False)
    for path in INPUTS[cls]:
        check(f"{cls}: the map holds a text pattern for {path}", path in info["patterns"], True)

fake_map = {"classes": {"lite": {cls: {} for cls in INPUTS}}, "text_patterns": patterns}
doc_patterns = cs.DOC_PATTERNS
for f in PRODUCT_ONLY:
    check(f"a product-only change ({f}) selects neither class", cs.text_pattern_classes(fake_map, [f], doc_patterns), {})
for cls, files in INPUTS.items():
    for f in files:
        check(f"a change to {f} selects {cls}", cls in cs.text_pattern_classes(fake_map, [f], doc_patterns).get("lite", set()), True)

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("ci input guards: all checks passed")
