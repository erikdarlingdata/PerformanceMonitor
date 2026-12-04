#!/usr/bin/env python3
"""Checks for test-map.py's store-setup plumbing rule (#10401). Run: python -I .github/scripts/tests/test-map-plumbing-test.py

plumbing_edges() is pure, so the checks feed it a small synthetic suite: a xunit collection whose members all ran the
store setup (Setup.cs) in their shared fixture, one member whose source names the setup, one that has nothing else to
be selected by, a bootstrap class, and classes outside the collection. The last check builds a map from the answer
and asks ci-select.py's map_select() what a change to Setup.cs runs, which is the #5459 question: a change that breaks
the setup for every live class must still select a class that fails on the pull request's own run.
No workflow runs this file: run it by hand when test-map.py's plumbing rule changes."""
import importlib.util
import os
import sys

here = os.path.dirname(os.path.abspath(__file__))


def load(name, file):
    spec = importlib.util.spec_from_file_location(name, os.path.join(here, "..", file))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


TM = load("tm", "test-map.py")
CS = load("cs", "ci-select.py")

failures = []


def check(name, actual, expected):
    if actual != expected:
        failures.append(f"{name}: expected {expected!r}, got {actual!r}")


SETUP = "Darling/Proj.Storage/Setup.cs"
HELPER = "Darling/Darling.Tests/LiveHelper.cs"


def reader(cls):
    return f"Darling/Proj.Service/{cls}Reader.cs"


plain = [f"Live{c}Tests" for c in "ABCDE"]
coverage = {c: {SETUP, HELPER, reader(c)} for c in plain}
coverage["LiveNamesSetupTests"] = {SETUP, HELPER, reader("LiveNamesSetup")}
coverage["LiveOnlySetupTests"] = {SETUP, HELPER}  # nothing else to be selected by
coverage["LiveWithPatternTests"] = {SETUP, HELPER}
coverage["BootstrapTests"] = {reader("Bootstrap")}  # in the collection, did not visit Setup.cs by coverage
coverage["OwnStoreTests"] = {SETUP, reader("OwnStore")}  # outside every collection
files = {c: set(v) for c, v in coverage.items()}
named = {c: set() for c in coverage}
named["LiveNamesSetupTests"] = {SETUP}
live = set(plain) | {"LiveNamesSetupTests", "LiveOnlySetupTests", "LiveWithPatternTests", "BootstrapTests"}
colls = {c: ({"live-postgres"} if c in live else set()) for c in coverage}

drop, add, plumbing = TM.plumbing_edges(coverage, files, named, colls, {"LiveWithPatternTests"}, bootstrap=("BootstrapTests",),
                                        share=0.5, suite_share=1.0)

check("the setup file is plumbing, the test helper and the readers are not", plumbing, {SETUP})
check("a plain live class loses the setup edge", [drop.get(c) for c in plain], [{SETUP}] * len(plain))
check("a class whose source names the setup keeps it", "LiveNamesSetupTests" in drop, False)
check("a class left with nothing else keeps it, or it would be a hole nothing selects", "LiveOnlySetupTests" in drop, False)
check("a class left with only a pattern loses it", drop.get("LiveWithPatternTests"), {SETUP})
check("the bootstrap class gains it", add, {"BootstrapTests": {SETUP}})
check("a class outside the collection keeps its own edge", "OwnStoreTests" in drop, False)

# A file one class in six visited is that class's own dependency, not plumbing.
few = {c: {reader(c)} for c in plain}
few["LiveANames"] = {"Darling/Proj.Storage/Rare.cs"}
d2, a2, p2 = TM.plumbing_edges(few, {c: set(v) for c, v in few.items()}, {c: set() for c in few},
                               {c: {"live-postgres"} for c in few}, set(), bootstrap=(), share=0.5, suite_share=1.0)
check("a file few classes visited is not plumbing", (d2, a2, p2), ({}, {}, set()))

# The suite as a population (no collection): a file more than suite_share of every class visited.
wide = {f"C{i}Tests": {SETUP, reader(f"C{i}")} for i in range(10)}
d3, a3, p3 = TM.plumbing_edges(wide, {c: set(v) for c, v in wide.items()}, {c: set() for c in wide}, {}, set(),
                               bootstrap=("C0Tests",), share=0.5, suite_share=0.5)
check("suite-wide plumbing is dropped from every class but the bootstrap one", sorted(d3), sorted(f"C{i}Tests" for i in range(1, 10)))
check("the bootstrap class keeps its own edge and gains nothing it already has", a3, {})

# A bootstrap class that did not run (absent from the coverage) is skipped, not invented.
d4, a4, _ = TM.plumbing_edges(coverage, files, named, colls, set(), bootstrap=("NoSuchTests",), share=0.5, suite_share=1.0)
check("an unknown bootstrap class adds nothing", a4, {})

# The #5459 question, end to end: build the map the builder would write and ask what a change to Setup.cs selects.
universe = sorted({f for v in files.values() for f in v})
index = {f: i for i, f in enumerate(universe)}
final = {c: (files[c] - drop.get(c, set())) | add.get(c, set()) for c in files}
classes = {c: {"own": index.get(f"Darling/Darling.Tests/{c}.cs", 0), "files": sorted(index[f] for f in final[c]), "seconds": 1.0}
           for c in final}
test_map = {"schema": 1, "sha": "0" * 40, "built_at": "2026-12-03T00:00:00Z", "tool": "test", "files": universe,
            "classes": {"darling": classes}, "text_patterns": {"LiveWithPatternTests": ["docs/**"]}}
found = {"darling": {c: set() for c in classes}}
sel = CS.map_select(test_map, [SETUP], [], found, event="pull_request", base_ref="dev", max_age_days=None)
picked = set(sel["selected"].get("darling", []))
check("a Setup.cs change is not FULL", sel["full"], False)
check("a Setup.cs change selects the bootstrap class, the class naming it, the hole guard and the own-store class", picked,
      {"BootstrapTests", "LiveNamesSetupTests", "LiveOnlySetupTests", "OwnStoreTests"})
check("it no longer selects a plain live class", sorted(picked & set(plain)), [])

check("the fixed bootstrap list names four classes", len(TM.BOOTSTRAP_CLASSES), 4)

if failures:
    print("\n".join(failures))
    print(f"FAILED {len(failures)}")
    sys.exit(1)
print("test-map-plumbing-test: all checks passed")
