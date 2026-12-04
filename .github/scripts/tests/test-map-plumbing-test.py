#!/usr/bin/env python3
"""Checks for test-map.py's store-setup plumbing rule (#10401). Run: python -I .github/scripts/tests/test-map-plumbing-test.py

plumbing_edges() is pure, so the checks feed it a small synthetic suite: a xunit collection whose members all ran the
store setup (Setup.cs) in their shared fixture, one member whose source names the setup, one that has nothing else to
be selected by, a bootstrap class, and classes outside the collection. The last check builds a map from the answer
and asks ci-select.py's map_select() what a change to Setup.cs runs, which is the #5459 question: a change that breaks
the setup for every live class must still select a class that fails on the pull request's own run.
Then build_map() runs over a small checkout: the test project's shared helper keeps its edge, and a bootstrap class that
the map lacks fails the build.
CI's scripts leg runs every .py file of this folder when a change touches only .github/scripts/ (ci-plan.py's
write_leg_extras lists the folder, run-ci-leg.ps1 runs each file)."""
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
                                        share=0.5)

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
                               {c: {"live-postgres"} for c in few}, set(), bootstrap=(), share=0.5)
check("a file few classes visited is not plumbing", (d2, a2, p2), ({}, {}, set()))

# Another collection is not plumbing: its members keep every file coverage saw (the spread serves it, not this rule).
other = {f"Theme{i}Tests": {SETUP, reader(f"Theme{i}")} for i in range(10)}
d3, a3, p3 = TM.plumbing_edges(other, {c: set(v) for c, v in other.items()}, {c: set() for c in other},
                               {c: {"application-theme"} for c in other}, set(), bootstrap=("Theme0Tests",), share=0.5)
check("a collection the rule does not name loses nothing", (d3, a3, p3), ({}, {}, set()))

# A bootstrap class that did not run (absent from the coverage) is skipped, not invented.
d4, a4, _ = TM.plumbing_edges(coverage, files, named, colls, set(), bootstrap=("NoSuchTests",), share=0.5)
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

# The builder end to end (#10401): build_map() over a small checkout and shard reports, for what the pure checks above cannot
# reach. The live-postgres collection's five members visited the setup file and a test-project helper, and a reader each.
import shutil
import tempfile

BOOTSTRAP = list(TM.BOOTSTRAP_CLASSES)
LATE = "LiveLateTests"  # a sixth member of the collection that did not visit the helper


def class_source(cls, collection=None, guard=False):
    attrs = ('[Collection("%s")]\n' % collection if collection else "") + ('[Trait("Stage", "Guard")]\n' if guard else "")
    return "namespace Darling.Tests;\n%spublic class %s { }\n" % (attrs, cls)


def build(missing=None, guard=None):
    """build_map()'s answer for the fixture, with bootstrap class `missing` left out of the shard (it never ran) or `guard`
    declared a Stage=Guard class."""
    root = tempfile.mkdtemp(prefix="test-map-plumbing-")
    try:
        tracked, rows = [], {}

        def put(rel, text):
            os.makedirs(os.path.dirname(os.path.join(root, rel)), exist_ok=True)
            with open(os.path.join(root, rel), "w", encoding="utf-8") as handle:
                handle.write(text)
            tracked.append(rel)

        put(SETUP, "namespace Proj { public static class Setup { } }\n")
        put(HELPER, "namespace Darling.Tests { public static class LiveHelper { } }\n")
        for cls in plain + [LATE] + BOOTSTRAP:
            put(f"Darling/Darling.Tests/{cls}.cs", class_source(cls, "live-postgres" if cls in plain + [LATE] else None, cls == guard))
            put(reader(cls), "namespace Proj { public static class R%s { } }\n" % cls)
            visited = [SETUP, HELPER, reader(cls)] if cls in plain else [reader(cls)]  # LATE visited neither
            if cls != missing:
                rows["Darling.Tests." + cls] = {"files": visited, "seconds": 1.0, "tests": 1, "skipped": 0, "seen": True}
        put("Lite.Tests/LiteATests.cs", "namespace Lite.Tests;\npublic class LiteATests { }\n")
        put("Lite/LiteA.cs", "namespace Lite { public static class LiteA { } }\n")
        lite = {"Lite.Tests.LiteATests": {"files": ["Lite/LiteA.cs"], "seconds": 1.0, "tests": 1, "skipped": 0, "seen": True}}
        shards = {"darling": [{"suite": "darling", "classes": rows, "listed": sorted(rows), "tests_exit": 0}],
                  "lite": [{"suite": "lite", "classes": lite, "listed": sorted(lite), "tests_exit": 0}]}
        built, _ = TM.build_map(root, tracked, shards, "0" * 40, "2026-12-03T00:00:00Z", "test", 25)
        names = built["files"]
        return {c: {names[i] for i in e["files"]} for c, e in built["classes"]["darling"].items()}
    finally:
        shutil.rmtree(root, ignore_errors=True)


built = build()
check("the builder drops the setup file from a plain live class", SETUP in built["LiveATests"], False)
check("the builder still spreads the test project's shared helper to a live class that did not visit it (only product setup files "
      "are plumbing)", HELPER in built[LATE], True)
check("the builder does not spread the setup file to that class", SETUP in built[LATE], False)
check("the builder gives every bootstrap class the setup file", [SETUP in built[c] for c in BOOTSTRAP], [True] * len(BOOTSTRAP))

# Every bootstrap class has to be in the map: one that was renamed, never ran or became a Guard class leaves the setup edges
# dropped with nothing to run in their place (the #5459 hole). The build fails, which makes every pull request run FULL.
for gone in BOOTSTRAP:
    for how, kwargs in (("is absent from the shard reports", {"missing": gone}), ("is a Guard class", {"guard": gone})):
        try:
            build(**kwargs)
            raised = None
        except SystemExit as exc:
            raised = str(exc)
        check(f"a build where {gone} {how} fails and names it", raised is not None and gone in raised, True)

if failures:
    print("\n".join(failures))
    print(f"FAILED {len(failures)}")
    sys.exit(1)
print("test-map-plumbing-test: all checks passed")
