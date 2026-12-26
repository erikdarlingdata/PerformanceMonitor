#!/usr/bin/env python3
"""Checks for test-map.py's store-setup plumbing rule (#10401) and its theme edges (#13358).
Run: python -I .github/scripts/tests/test-map-plumbing-test.py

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


def class_source(cls, collection=None, guard=False, body=""):
    attrs = ('[Collection("%s")]\n' % collection if collection else "") + ('[Trait("Stage", "Guard")]\n' if guard else "")
    return "namespace Darling.Tests;\n%spublic class %s { %s }\n" % (attrs, cls, body)


def build(missing=None, guard=None, bodies=None, extra=None, whole=False, ran=None):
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
            put(f"Darling/Darling.Tests/{cls}.cs", class_source(cls, "live-postgres" if cls in plain + [LATE] else None, cls == guard,
                                                                (bodies or {}).get(cls, "")))
            put(reader(cls), "namespace Proj { public static class R%s { } }\n" % cls)
            visited = [SETUP, HELPER, reader(cls)] if cls in plain else [reader(cls)]  # LATE visited neither
            visited = visited + (ran or {}).get(cls, [])
            if cls != missing:
                rows["Darling.Tests." + cls] = {"files": visited, "seconds": 1.0, "tests": 1, "skipped": 0, "seen": True}
        for rel, text in (extra or {}).items():
            put(rel, text)
        put("Lite.Tests/LiteATests.cs", "namespace Lite.Tests;\npublic class LiteATests { }\n")
        put("Lite/LiteA.cs", "namespace Lite { public static class LiteA { } }\n")
        lite = {"Lite.Tests.LiteATests": {"files": ["Lite/LiteA.cs"], "seconds": 1.0, "tests": 1, "skipped": 0, "seen": True}}
        shards = {"darling": [{"suite": "darling", "classes": rows, "listed": sorted(rows), "tests_exit": 0}],
                  "lite": [{"suite": "lite", "classes": lite, "listed": sorted(lite), "tests_exit": 0}]}
        built, _ = TM.build_map(root, tracked, shards, "0" * 40, "2026-12-03T00:00:00Z", "test", 25)
        if whole:
            return built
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

# Part 2 (#10401): naming a plumbing file only through a reference most of the collection makes is set-up, not a test of the file.
# Every member calls Setup.Migrate (the `PgMigrations.MigrateAsync` of the real store), one also calls Setup.Climb (a ladder test),
# one mentions the type with no member (a doc comment, a type annotation).
MIGRATE, CLIMB = "Setup.Migrate", "Setup.Climb"
live2 = [f"Live{c}Tests" for c in "ABCDE"] + ["LiveClimbTests", "LiveBareTests", "LiveOnlyMigrateTests"]
cov2 = {c: {SETUP, reader(c)} for c in live2}
cov2["LiveOnlyMigrateTests"] = {SETUP, HELPER}  # nothing else to be selected by
files2 = {c: set(v) for c, v in cov2.items()}
named2 = {c: {SETUP} for c in live2}
refs2 = {c: {MIGRATE: {SETUP}} for c in live2}
refs2["LiveClimbTests"][CLIMB] = {SETUP}
refs2["LiveBareTests"]["Setup"] = {SETUP}
colls2 = {c: {"live-postgres"} for c in live2}
d5, _, _ = TM.plumbing_edges(cov2, files2, named2, colls2, set(), bootstrap=(), share=0.5, refs=refs2, ref_share=0.5)
check("a class that names the setup only through the call every member makes loses the edge",
      [d5.get(f"Live{c}Tests") for c in "ABCDE"], [{SETUP}] * 5)
check("a class that also names it through a call few make keeps it", "LiveClimbTests" in d5, False)
check("a class that names the type with no member keeps it, the safe side", "LiveBareTests" in d5, False)
check("a class left with nothing else keeps it, or it would be a hole", "LiveOnlyMigrateTests" in d5, False)
d6, _, _ = TM.plumbing_edges(cov2, files2, named2, colls2, set(), bootstrap=(), share=0.5)
check("without references naming the setup keeps the edge, as in part 1", d6, {})
d7, _, _ = TM.plumbing_edges(cov2, files2, named2, colls2, set(), bootstrap=(), share=0.5, refs=refs2, ref_share=1.0)
check("a reference made by every member is not over a share of 1.0, so nothing is dropped", d7, {})

# The builder reads the sources: the references come from what the test source names, and a doc comment that says a class is not
# in the collection is no membership.
named_in_source = {c: "void Run() { Setup.Migrate(); }" for c in plain + [LATE]}
named_in_source[plain[-1]] = "void Run() { Setup.Migrate(); Setup.Climb(); }"
built2 = build(bodies=named_in_source)
check("the builder drops the setup file from a class that only calls the shared set-up", [SETUP in built2[c] for c in plain[:-1]], [False] * 4)
check("the builder drops it from a member that never visited it and only names it through that call", SETUP in built2[LATE], False)
check("the builder keeps it for a class that also calls a member few call", SETUP in built2[plain[-1]], True)
check("the builder still gives every bootstrap class the setup file", [SETUP in built2[c] for c in BOOTSTRAP], [True] * len(BOOTSTRAP))
doc = '/// <summary>own-store: deliberately NOT <c>[Collection("live-postgres")]</c></summary>\npublic sealed class OwnStoreLiveTests { }\n'
check("a collection named in a doc comment is not a membership", TM.class_collections(doc), {"OwnStoreLiveTests": set()})
check("a collection attribute is", TM.class_collections('[Collection("live-postgres")] // the store\npublic class RealTests { }\n'),
      {"RealTests": {"live-postgres"}})
# The own-store marker of about 350 test files is a block comment that names the collection it is not in (#10401).
block = ('/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The tests mint their own scratch database,\n'
         '   a shared one would race them, so it has its own. */\npublic sealed class BlockOwnStoreLiveTests { }\n')
check("a collection named in a block comment is not a membership", TM.class_collections(block), {"BlockOwnStoreLiveTests": set()})
# The 800 character window can start inside a long block comment, so the cut must come after the comment is blanked.
long_block = '/* #1776 own-store: ' + "x" * 760 + ' NOT [Collection("live-postgres")] */\npublic sealed class LongBlockLiveTests { }\n'
check("a block comment longer than the window is no membership", TM.class_collections(long_block), {"LongBlockLiveTests": set()})
check("a block comment beside the attribute keeps the attribute",
      TM.class_collections('/* the store */ [Collection("live-postgres")] /* shared */\npublic sealed class BesideLiveTests { }\n'),
      {"BesideLiveTests": {"live-postgres"}})
# A "/*" inside a string literal is no comment, so it must not hide the attribute of a class that follows it.
in_string = ('static string Open = "/*";\n[Collection("live-postgres")]\npublic sealed class AfterStringLiveTests { }\n'
             'static string Close = "*/";\n')
check("a slash-star inside a string does not open a comment", TM.class_collections(in_string), {"AfterStringLiveTests": {"live-postgres"}})

# #13358: a theme's only edge to a test is the address or path the test loads it by.
VIEWER = "Darling/Proj.Viewer/"
uri = "pack://application:,,,/Proj.Viewer;component/Themes/"
themed = build(whole=True, extra={
    VIEWER + "Proj.Viewer.csproj": "<Project />\n", VIEWER + "Themes/DarkTheme.xaml": "<R />\n", VIEWER + "Themes/LightTheme.xaml": "<R />\n",
    "Darling/Darling.Tests/ThemeHost.cs": 'namespace Darling.Tests { public static class ThemeHost { string U = $"%s{name}Theme.xaml"; } }\n' % uri,
}, bodies={"LiveATests": 'string U = "%sDarkTheme.xaml";' % uri, "LiveBTests": 'string U = $"%s{name}Theme.xaml";' % uri,
           "LiveCTests": 'string U = $"%s{(dark ? "Dark" : "Light")}Theme.xaml";' % uri, "LiveDTests": "object H = ThemeHost.Load();",
           "LiveETests": 'string U = $"%sThemes/{name}Theme.xaml";' % VIEWER})


def drawn_with(theme):
    hit = CS.text_pattern_classes(themed, [VIEWER + "Themes/" + theme], [])
    return sorted(set(hit["darling"]) & set(plain))


check("a dark theme change selects every class that loads it by address, a name put together at run time and a shared "
      "helper included", drawn_with("DarkTheme.xaml"), plain)
SHARED = "Darling/Proj.Ui/"
shared_uri = 'static string SharedUri => "pack://application:,,,/Proj.Ui;component/Themes/Shared.xaml";'
linked = build(whole=True, extra={
    SHARED + "Proj.Ui.csproj": "<Project />\n", SHARED + "Themes/Shared.xaml": "<R />\n",
    SHARED + "Themer.cs": "namespace Proj { public static class Themer { public %s } }\n" % shared_uri,
    VIEWER + "Proj.Viewer.csproj": "<Project />\n", VIEWER + "Win.xaml.cs": "namespace Proj { partial class Win { } }\n",
    VIEWER + "Win.xaml": '<ResourceDictionary Source="Local.xaml"/>\n',
    VIEWER + "Local.xaml": '<ResourceDictionary Source="pack://application:,,,/Proj.Ui;component/Themes/Shared.xaml"/>\n',
    "Darling/Darling.Tests/DrawHost.cs": "namespace Darling.Tests { public static class DrawHost { object U = Themer.SharedUri; } }\n",
}, bodies={"LiveATests": "object U = Themer.SharedUri;", "LiveBTests": "object H = DrawHost.Load();"}, ran={"LiveCTests": [VIEWER + "Win.xaml.cs"]})
names = {suite: {c: set() for c in entries} for suite, entries in linked["classes"].items()}
sel = CS.map_select(linked, [SHARED + "Themes/Shared.xaml"], [], names, event="pull_request", base_ref="dev", max_age_days=None)
check("a shared stylesheet change selects the class that loads it through a product property, the one that does so through a "
      "helper, and the one that ran a window whose markup merges it at one remove", (sel["full"], sorted(set(sel["selected"]["darling"]) & set(plain))),
      (False, plain[:3]))
check("a light theme change leaves out the class that loads only the dark theme", drawn_with("LightTheme.xaml"), plain[1:])

if failures:
    print("\n".join(failures))
    print(f"FAILED {len(failures)}")
    sys.exit(1)
print("test-map-plumbing-test: all checks passed")
