#!/usr/bin/env python3
"""Checks for ci-plan.py (#6656). Run: python -I .github/scripts/tests/ci-plan-test.py

The decision logic runs against small stand-in filter files (written to a temp dir) and a stand-in class catalog, so
an edit to the real filters cannot move these answers. The last block runs the real filters on three stable paths."""
import contextlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("cp", os.path.join(here, "..", "ci-plan.py"))
cp = importlib.util.module_from_spec(spec)
sys.modules["cp"] = cp
spec.loader.exec_module(cp)
cs = cp._CS
# Every estimate in a plan loads lite-shard-pack.py again from source (about 460 times in this file). It is a module of pure
# functions, so the plans here share one load.
_shard_pack = cp._load_shard_pack()
cp._load_shard_pack = lambda: _shard_pack

failures = []


def check(name, actual, expected):
    if actual != expected:
        failures.append(f"{name}: expected {expected!r}, got {actual!r}")


WORKFLOW = """\
jobs:
  build:
    steps:
      - uses: dorny/paths-filter
        with:
          filters: |
            root:
              - 'global.json'
            core:
              - 'PerformanceMonitor.Common/**/!(*.md)'
            lite:
              - 'Lite/**/!(*.md)'
            darling:
              - 'Darling/**/!(*.md)'
              - 'Lite/**/*.xaml'
              - 'Lite/**/*.cs'
            darling_full:
              - 'Darling/**/!(*.md)'
            docs:
              - '**/*.md'
              - 'LICENSE'
              - 'docs/**/*.{md,png}'
            all:
              - '**'
"""
TREE_FILTER = """\nworkflow:
  - '.github/workflows/build.yml'
lite_tree:
  - 'Lite/**/!(*.md)'
"""
DARLING_FILTER = """\
darling:
  - 'Darling/**/!(*.md)'
  - 'PerformanceMonitor.Common/**/!(*.md)'
"""
LITE_FILTER = """\
root_shard:
  - 'global.json'
core_shard:
  - 'PerformanceMonitor.Common/**/!(*.md)'
lite_shard:
  - 'Lite/**/!(*.md)'
  - 'Lite.Tests/**/!(*.md)'
darling_reads_shard:
  - 'Darling/Darling.Tests/**/!(*.md)'
  - 'Darling/PerformanceMonitor.Darling.Service/**/!(*.md)'
lite_linked_shard:
  - 'Darling/Darling.Tests/Probe.cs'
"""
tmp = tempfile.mkdtemp()
paths = {}
for name, text in (("build.yml", WORKFLOW), ("darling.yml", DARLING_FILTER), ("lite.yml", LITE_FILTER), ("tree.yml", TREE_FILTER)):
    paths[name] = os.path.join(tmp, name)
    with open(paths[name], "w", encoding="utf-8", newline="\n") as fh:
        fh.write(text)
rules = cs.Rules(paths["build.yml"], paths["darling.yml"], paths["lite.yml"], paths["tree.yml"])


def classes(names, reads=None, guard=()):
    out = {}
    for n in names:
        t = set()
        if reads and n in reads[0]:
            t.add(reads[1])
        if n in guard:
            t.add("Stage=Guard")
        out[n] = t
    return out


# Darling: 4 classes of 60 s each (4 min); one Guard, one reads Lite, one helper that holds no test.
d_cls = classes(["D1", "D2", "D3", "D4"], reads=({"D2"}, "Reads=Lite"), guard={"D1"})
d_cls["Helper"] = {cs.NO_TESTS_TRAIT}
# Lite: 3 classes of 600 s each (30 min); one reads Darling.
l_cls = classes(["L1", "L2", "L3"], reads=({"L3"}, "Reads=Darling"))
catalog = {"classes": {"darling": d_cls, "lite": l_cls},
           "darling_weights": {"D1": 60, "D2": 60, "D3": 60, "D4": 60},
           "lite_weights": {"L1": 600, "L2": 600, "L3": 600}}
big = {"classes": {"darling": classes([f"B{i}" for i in range(100)]), "lite": l_cls},
       "darling_weights": {f"B{i}": 600 for i in range(100)}, "lite_weights": {"L1": 600, "L2": 600, "L3": 600}}


SERVICE = "Darling/PerformanceMonitor.Darling.Service/X.cs"


def run(files, event="pull_request", base="dev", head="feature/x", labels=(), cat=catalog):
    return cp.plan(event, base, head, list(labels), files, rules, cat)


# --- the gate -------------------------------------------------------------------------------------------------
check("gate: a PR without labels runs", run(["README.md"], labels=())["outcome"], "run")
check("gate: an unrelated label runs", run(["README.md"], labels=("bug",))["outcome"], "run")
check("gate: no label, tests planned", run([SERVICE], labels=())["legs"], "4")
check("gate: draft runs", run(["Darling/X.cs"])["outcome"], "run")
check("gate: draft is run", run(["Darling/X.cs"])["run"], "true")
check("gate: train label", run(["Darling/X.cs"], labels=("merge-train",))["outcome"], "train-blocked")
check("gate: train label is not run", run(["Darling/X.cs"], labels=("merge-train",))["run"], "false")
check("gate: train branch runs", run(["Darling/X.cs"], head="train/2026-10-23")["outcome"], "run")
check("gate: train branch runs despite the train label",
      run(["Darling/X.cs"], head="train/a", labels=("merge-train",))["outcome"], "run")
check("gate: a dev push ignores the label", run(["README.md"], event="push", labels=())["outcome"], "run")

# --- the areas -------------------------------------------------------------------------------------------------
r = run(["README.md", "docs/a.png"])
check("docs-only: areas", r["areas"], "docs-only")
check("docs-only: no build", r["build"], "false")
check("docs-only: no legs", r["legs"], "0")
check("docs-only: scopes", (r["darling_scope"], r["lite_scope"]), ("none", "none"))

r = run([SERVICE])
check("darling: areas", r["areas"], "darling")
check("darling: scopes", (r["darling_scope"], r["lite_scope"]), ("full", "reads"))
check("darling: build", r["build"], "true")
check("darling: minutes (4 darling + the 10 min Lite reads class)", r["test_minutes"], "14.0")
check("darling: legs", (r["legs"], r["legs_json"]), ("4", "[1,2,3,4]"))

r = run(["Lite/Services/X.cs"])
check("lite: areas", r["areas"], "lite")
check("lite: scopes", (r["darling_scope"], r["lite_scope"]), ("reads-lite", "full"))
check("lite: minutes (Guard + reads-lite Darling = 2, Lite 30)", r["test_minutes"], "32.0")
check("lite: legs (32 minutes / 3.5)", r["legs"], "10")

r = run(["Lite/Controls/X.xaml", "README.md"])
check("lite xaml with docs: scopes", (r["darling_scope"], r["lite_scope"]), ("reads-lite", "full"))

r = run(["Darling/X.cs", "Lite/X.cs"])
check("darling + lite: all", r["areas"], "all")
check("darling + lite: minutes", r["test_minutes"], "34.0")

r = run(["PerformanceMonitor.Common/X.cs"])
check("shared library: all", r["areas"], "all")

r = run(["global.json"])
check("root build file: all", r["areas"], "all")

# --- all areas -------------------------------------------------------------------------------------------------
# #9441: a path the workflow marked unknown (a file list that cannot be trusted) and a build input stay every area.
r = run(["unknown/odd.txt"])
check("unknown path: all", (r["areas"], r["darling_scope"], r["lite_scope"]), ("all", "full", "full"))
check("unknown path among known ones: all", run(["README.md", "unknown/odd.txt"])["areas"], "all")
check("unknown path says which", "unknown/odd.txt" in run(["unknown/odd.txt"])["why"], True)
check("base main: all", run(["README.md"], base="main")["areas"], "all")
check("base main: builds", run(["README.md"], base="main")["build"], "true")
# #11283: a pull request into a release branch plans from its changed files as one into dev does. The release pull request into main
# (base main, above) still runs every area. A base that only starts like release/ is not on the line.
check("base release branch: planned as dev is (docs only)", run(["README.md"], base="release/3.16.0")["areas"], "docs-only")
check("base release branch: a Lite file gives the Lite suite", run(["Lite/X.cs"], base="release/3.16.0")["areas"], "lite")
check("base release branch: unknown path stays all", run(["unknown/odd.txt"], base="release/3.16.0")["areas"], "all")
check("base releases (no slash): all", run(["README.md"], base="releases/3.16.0")["areas"], "all")
check("base other branch: all", run(["README.md"], base="feature/x")["areas"], "all")
check("dev push: all", run(["README.md"], event="push", base="dev")["areas"], "all")
check("dev push of Lite files: all", run(["Lite/X.cs"], event="push")["areas"], "all")
check("empty file list: all", run([])["areas"], "all")
check("a list as long as the API cap: all", run(["README.md"] * cp.FILES_API_CAP)["areas"], "all")
check("a list under the cap: not widened", run(["README.md"] * (cp.FILES_API_CAP - 1))["areas"], "docs-only")

# --- the leg count ---------------------------------------------------------------------------------------------
check("legs: 0 minutes", cp.leg_count(0), 0)
check("legs: 1 second", cp.leg_count(0.02), 1)
check("legs: exactly one leg of minutes", cp.leg_count(cp.MINUTES_PER_LEG), 1)
check("legs: just over one leg of minutes", cp.leg_count(cp.MINUTES_PER_LEG + 0.1), 2)
check("legs: 131 weighted minutes, a full run, is 16", cp.leg_count(131), 16)
# #10924: a pull request is cut for 3.5 weighted minutes a leg, so 20 weighted minutes are ceil(20 / 3.5) = 6 legs, where 5.0 planned 4.
check("legs: 20 weighted minutes of a pull request are 6 (#10924)", cp.leg_count(20), 6)
twenty = {"classes": {"darling": classes([f"T{i}" for i in range(20)]), "lite": {}},
          "darling_weights": {f"T{i}": 60 for i in range(20)}, "lite_weights": {}}
r = run(["Darling/X.cs"], cat=twenty)
check("legs: a pull request planned at 20 weighted minutes has 6 legs (#10924)", (r["test_minutes"], r["legs"]), ("20.0", "6"))
check("legs: capped at the PR maximum", cp.leg_count(500), cp.MAX_LEGS)
check("legs: the PR maximum is 16", cp.MAX_LEGS, 16)
check("legs: a small push gets the floor of 6", cp.leg_count(0.02, "push"), 6)
check("legs: a push just over the floor follows the estimate", cp.leg_count(cp.MINUTES_PER_LEG * 7 - 0.1, "push"), 7)
check("legs: a push of 131 minutes is 12", cp.leg_count(131, "push"), 12)
check("legs: a push is capped at 12", cp.leg_count(500, "push"), cp.DEV_PUSH_MAX_LEGS)
check("legs: the push maximum is 12", cp.DEV_PUSH_MAX_LEGS, 12)
check("legs: a push with no tests is 0", cp.leg_count(0, "push"), 0)
check("legs: a narrowed push takes the PR count, no floor (#7819)", cp.leg_count(0.02, "push", narrowed=True), 1)
check("legs: a narrowed push follows the estimate", cp.leg_count(cp.MINUTES_PER_LEG * 3 - 0.1, "push", narrowed=True), 3)
check("legs: a narrowed push keeps the push cap", cp.leg_count(500, "push", narrowed=True), cp.DEV_PUSH_MAX_LEGS)
check("legs: a dispatch gets the push floor", cp.leg_count(0.02, "workflow_dispatch"), cp.DEV_PUSH_MIN_LEGS)
check("legs: a dispatch is capped at 12", cp.leg_count(500, "workflow_dispatch"), cp.DEV_PUSH_MAX_LEGS)

r = run(["Darling/X.cs"], cat=big)
check("big suite: capped legs", (r["legs"], r["legs_json"]), ("16", json.dumps(list(range(1, 17)), separators=(",", ":"))))
full = {"classes": {"darling": classes([f"F{i}" for i in range(131)]), "lite": l_cls},
        "darling_weights": {f"F{i}": 60 for i in range(131)}, "lite_weights": {"L1": 0, "L2": 0, "L3": 0}}
check("full all-areas PR run: 16 legs", run(["unknown/odd.txt"], cat=full)["legs"], "16")
# #10785: the same all-areas change plans no legs as a dev push, and 12 as the hourly dispatch (a dispatch has no file list).
check("same change as a dev push: no legs (#10785)", run(["unknown/odd.txt"], event="push", cat=full)["legs"], "0")
check("a dev push's legs_json is empty (#10785)", run(["README.md"], event="push", cat=full)["legs_json"], "[]")
check("the hourly dispatch still plans 12 legs", run([], event="workflow_dispatch", cat=full)["legs"], "12")
check("the hourly dispatch's legs_json", run([], event="workflow_dispatch", cat=full)["legs_json"], json.dumps(list(range(1, 13)), separators=(",", ":")))

# an unknown class weighs the mean; a missing Lite table falls back to the stand-in constants
mean_cat = {"classes": {"darling": classes(["D1", "D2", "New"]), "lite": {}},
            "darling_weights": {"D1": 60, "D2": 180}, "lite_weights": {}}
check("unweighted class weighs the mean of its kind (only kind known)", cp.estimate(mean_cat, "full", "none")[0], (60 + 180 + 120) / 60)
# #9262: a class missing from the table weighs the mean of its own kind, a live class and any other class apart (the other kind is
# skewed: median 12, mean 206)
kind_cat = {"classes": {"darling": classes(["A", "B", "C", "XLiveTests", "YLiveTests", "NewLiveTests", "NewPlain"]), "lite": {}},
            "darling_weights": {"A": 6, "B": 12, "C": 600, "XLiveTests": 60, "YLiveTests": 180}, "lite_weights": {}}
check("missing live class weighs the live mean, missing other class the other mean",
      cp.estimate(kind_cat, "full", "none")[0], (6 + 12 + 600 + 60 + 180 + 120 + (6 + 12 + 600) / 3) / 60)
no_lite = {"classes": {"darling": {}, "lite": l_cls}, "darling_weights": {}, "lite_weights": {}}
check("missing Lite weights: full fallback", cp.estimate(no_lite, "none", "full")[1], cp.LITE_FULL_FALLBACK_MINUTES)
check("missing Lite weights: reads fallback", cp.estimate(no_lite, "none", "reads")[1], cp.LITE_READS_FALLBACK_MINUTES)
check("missing Lite weights: nothing selected, nothing owed", cp.estimate(no_lite, "none", "none"), (0.0, 0.0))

# --- the tool checks -------------------------------------------------------------------------------------------
check("actionlint: a workflow changed", run([".github/workflows/pr.yml"])["actionlint"], "true")
check("actionlint: not otherwise", run(["Darling/X.cs"])["actionlint"], "false")
check("actionlint: a script beside the workflows", run([".github/scripts/x.py"])["actionlint"], "false")
js = "Darling/PerformanceMonitor.Darling.Service/wwwroot/js/app.js"
check("web js: changed", run([js])["check_web_js"], "true")
check("web js: other Service file", run(["Darling/PerformanceMonitor.Darling.Service/X.cs"])["check_web_js"], "false")
check("web js: a root-level wwwroot/js path", run(["wwwroot/js/a.js"])["check_web_js"], "true")
check("web js: not on a skipped run", run([js], labels=("merge-train",))["check_web_js"], "false")
check("actionlint: not on a skipped run", run([".github/workflows/pr.yml"], labels=("merge-train",))["actionlint"], "false")
check("pg old targets: a collector file", run(["PerformanceMonitor.Collectors/PgVersionSql.cs"])["pg_old_targets"], "true")
check("pg old targets: the catalog", run(["PerformanceMonitor.Collectors/CollectorCatalog.cs"])["pg_old_targets"], "true")
check("pg old targets: the fetch script", run(["Darling/tools/fetch-pg-target.ps1"])["pg_old_targets"], "true")
check("pg old targets: the start script", run([".github/scripts/start-test-pg.ps1"])["pg_old_targets"], "true")
check("pg old targets: the test class", run(["Darling/Darling.Tests/PgCollectorsOnOldTargetsLiveTests.cs"])["pg_old_targets"], "true")
check("pg old targets: a SQL Server collector", run(["PerformanceMonitor.Collectors/WaitStatsCollector.cs"])["pg_old_targets"], "false")
check("pg old targets: not on a push", run(["PerformanceMonitor.Collectors/PgVersionSql.cs"], event="push")["pg_old_targets"], "false")
check("pg old targets: not on a skipped run", run(["PerformanceMonitor.Collectors/PgVersionSql.cs"], labels=("merge-train",))["pg_old_targets"], "false")

# --- parsing ---------------------------------------------------------------------------------------------------
check("labels: JSON", cp.parse_labels('["ci-next", "bug"]'), ["ci-next", "bug"])
check("labels: comma list", cp.parse_labels("ci-next, bug"), ["ci-next", "bug"])
check("labels: empty", cp.parse_labels(""), [])
check("labels: empty array", cp.parse_labels("[]"), [])

# --- the changed-classes plan (#6734) ---------------------------------------------------------------------------
DT = "Darling/Darling.Tests/"
LT = "Lite.Tests/"
cc_files = {DT + "D1Tests.cs": {"suite": "darling", "classes": ["D1"], "tests": ["D1"], "safe": True},
            DT + "D3Tests.cs": {"suite": "darling", "classes": ["D3", "D4"], "tests": ["D3", "D4"], "safe": True},
            DT + "Helpers.cs": {"suite": "darling", "classes": ["Helper"], "tests": [], "safe": False},
            LT + "L1Tests.cs": {"suite": "lite", "classes": ["L1"], "tests": ["L1"], "safe": True},
            LT + "L2Tests.cs": {"suite": "lite", "classes": ["L2"], "tests": ["L2"], "safe": True}}
for i in range(14):
    cc_files[DT + f"B{i}Tests.cs"] = {"suite": "darling", "classes": [f"B{i}"], "tests": [f"B{i}"], "safe": True}
cc_cat = {**catalog, "files": cc_files}
big_cc = {**big, "files": cc_files}


def cc(files, cat=cc_cat):
    return run(files, cat=cat)


r = cc(["README.md", DT + "D1Tests.cs"])
check("classes: docs + one test class: areas", r["areas"], "classes")
check("classes: docs + one test class: scope", (r["darling_scope"], r["lite_scope"]), ("classes", "none"))
check("classes: docs + one test class: the class", r["darling_classes"], "D1")
check("classes: docs + one test class: build and legs", (r["build"], r["legs"], r["legs_json"]), ("true", "1", "[1]"))
check("classes: a file with two classes, then the Darling Guard class (#8355)", cc([DT + "D3Tests.cs"])["darling_classes"], "D3,D4,D1")
check("classes: a file with two classes runs one leg", cc([DT + "D3Tests.cs"])["legs"], "1")
r = cc(["README.md"] + [DT + f"B{i}Tests.cs" for i in range(14)], big_cc)
check("classes: docs + 14 test classes: scope", (r["areas"], r["darling_scope"]), ("classes", "classes"))
check("classes: 14 classes of 10 min: legs", r["legs"], "14")
check("classes: 14 classes named", r["darling_classes"], ",".join(f"B{i}" for i in range(14)))
check("classes: a helper beside a class is full", cc([DT + "D1Tests.cs", DT + "Helpers.cs"])["darling_scope"], "full")
check("classes: a helper beside a class is areas darling", cc([DT + "D1Tests.cs", DT + "Helpers.cs"])["areas"], "darling")
for odd in (DT + "Darling.Tests.csproj", DT + "packages.lock.json", DT + "Unmapped.cs"):
    r = cc(["README.md", DT + "D1Tests.cs", odd])
    check(f"classes: {odd} is full", (r["areas"], r["darling_scope"], r["darling_classes"]), ("darling", "full", ""))
r = cc([DT + "D1Tests.cs", SERVICE])
check("classes: product file keeps today's rules", (r["areas"], r["darling_scope"], r["darling_classes"]), ("darling", "full", ""))
r = cc([DT + "D1Tests.cs", "PerformanceMonitor.Common/X.cs"])
check("classes: core file keeps today's rules", (r["areas"], r["darling_scope"]), ("all", "full"))
check("classes: a class missing from the map is full", cc([DT + "Missing.cs"])["darling_scope"], "full")
check("classes: no file table at all is full", run([DT + "D1Tests.cs"], cat=catalog)["darling_scope"], "full")
check("classes: docs only", cc(["README.md"])["areas"], "docs-only")
check("classes: docs only builds nothing", (cc(["README.md"])["build"], cc(["README.md"])["legs"]), ("false", "0"))
r = cc(["README.md", LT + "L1Tests.cs"])
check("classes lite: scope", (r["areas"], r["darling_scope"], r["lite_scope"], r["lite_classes"]), ("classes", "none", "classes", "L1"))
check("classes lite: build and legs", (r["build"], r["legs"]), ("true", "1"))
check("classes lite: two classes", cc([LT + "L1Tests.cs", LT + "L2Tests.cs"])["lite_classes"], "L1,L2")
r = cc([LT + "L1Tests.cs", DT + "D1Tests.cs"])
check("classes both: scopes", (r["areas"], r["darling_scope"], r["lite_scope"]), ("classes", "classes", "classes"))
check("classes lite: csproj is full", cc([LT + "L1Tests.cs", LT + "Lite.Tests.csproj"])["lite_scope"], "full")
check("classes lite: lock file is full", cc([LT + "L1Tests.cs", LT + "packages.lock.json"])["lite_scope"], "full")
check("classes lite: missing from the map is full", cc([LT + "Gone.cs"])["lite_scope"], "full")
check("classes lite: product file keeps today's rules", cc([LT + "L1Tests.cs", "Lite/X.cs"])["lite_scope"], "full")
check("classes: a push is never narrowed", run([DT + "D1Tests.cs"], event="push", base="dev", cat=cc_cat)["areas"], "all")
check("classes: a non-dev base is never narrowed", run([DT + "D1Tests.cs"], base="main", cat=cc_cat)["areas"], "all")
# #11284: a pull request into main (a release) settles "every area" before any class scan, and the one scan it still needs for the
# estimate skips the Reads=Lite / Reads=Darling traits, which no full-scope estimate reads. It loaded the whole catalog, test files in
# the list or not, which took over 8 minutes on a runner for a plan whose answer was known from the base alone.
_loads = []
_real_load = cp.load_catalog
cp.load_catalog = lambda root=cp.ROOT, reads=True: (_loads.append(reads), cc_cat)[1]
try:
    _main_plan = cp.plan("pull_request", "main", "dev", [], [DT + "D1Tests.cs", "Lite/X.cs", "README.md"], rules)
    _dev_plan = cp.plan("pull_request", "dev", "x", [], [DT + "D1Tests.cs"], rules)
finally:
    cp.load_catalog = _real_load
check("base main: the catalog loads once, without the Reads scan, and the plan is every class", (_loads[:1], _main_plan["areas"], _main_plan["darling_scope"]),
      ([False], "all", "full"))
check("base dev: a narrowed plan still loads the whole catalog", _loads[1:2], [True])

# A same-file helper (no test) stays safe but is never picked: the test host's class listing may not name it (#6734).
with tempfile.TemporaryDirectory() as hroot:
    hdir = os.path.join(hroot, "Darling", "Darling.Tests")
    os.makedirs(hdir)
    with open(os.path.join(hdir, "WithHelperTests.cs"), "w", encoding="utf-8") as fh:
        fh.write("namespace N;\npublic class WithHelperTests\n{\n    [Fact]\n    public void A() { new FakeBox(); }\n}\n"
                 "internal class FakeBox\n{\n}\n")
    h_tbl = cp._file_table(hroot, cs.scan_classes(hroot))
    h_row = h_tbl[DT + "WithHelperTests.cs"]
    check("helper file: both classes recorded", h_row["classes"], ["WithHelperTests", "FakeBox"])
    check("helper file: only the test class is a test", (h_row["tests"], h_row["safe"]), (["WithHelperTests"], True))
    h_cat = {**catalog, "files": h_tbl}
    r = run(["README.md", DT + "WithHelperTests.cs"], cat=h_cat)
    check("helper file: the picks name only the test class, then the Guard class", (r["areas"], r["darling_classes"]), ("classes", "WithHelperTests,D1"))

# The real file table: a class file maps to its classes, a helper and a missing map do not narrow.
real_cat = cp.load_catalog()
# The tree does not change while this file runs and a plan never changes the catalog it reads, so every later plan that
# loads the real catalog (the command-line runs below) is given this one instead of scanning the test sources again.
_scan_catalog = cp.load_catalog
cp.load_catalog = lambda root=cp.ROOT: real_cat if root == cp.ROOT else _scan_catalog(root)
# --- a draft plans as a ready pull request does (#10387, was: a draft narrows the scope, #7727) ----------------------------------------------------------------------
def draft_run(files, draft=True, event="pull_request", base="dev", **kw):
    """The plan of a draft (or, with draft=False, of a pull request that is ready). A plan that has no draft input answers a draft
    with nothing, so its checks fail."""
    try:
        return cp.plan(event, base, "feature/x", [], files, rules, kw.get("cat", cc_cat), draft=draft)
    except TypeError:  # a plan with no draft input: a ready pull request still plans as before, a draft has no answer
        return {} if draft else cp.plan(event, base, "feature/x", [], files, rules, kw.get("cat", cc_cat))


LITE_SRC = "Lite/Services/X.cs"
# #8355: the Lite Stage=Guard classes join a narrow selection (a test-only change, below).
# LG1 and LG2 are Lite Guard classes with tests; LGHelper carries the trait and holds no test, so it is never named.
lg_cls = {"darling": d_cls, "lite": {**l_cls, "LG1": {"Stage=Guard"}, "LG2": {"Stage=Guard"}, "LGHelper": {"Stage=Guard", cs.NO_TESTS_TRAIT}}}
lg_cat = {**cc_cat, "classes": lg_cls, "lite_weights": {**cc_cat["lite_weights"], "LG1": 60, "LG2": 60}}
# #8355: a test-only change (rule 6) runs the changed classes with the Stage=Guard classes of each suite in its scope, on a draft and
# on a ready pull request alike. Most Guard classes scan the test sources, so a change to a test file is one that can trip them.
# Rule 6 is already narrow, so the Guard classes only add to it; documentation alone stays docs-only.
for flag in (True, False):
    r = draft_run(["README.md", LT + "L1Tests.cs"], draft=flag, cat=lg_cat)
    check(f"test-only guard (draft={flag}): a Lite test file lists its class, then every Lite Guard class that holds a test",
          (r.get("areas"), r.get("darling_scope"), r.get("darling_classes"), r.get("lite_classes")), ("classes", "none", "", "L1,LG1,LG2"))
    r = draft_run([DT + "D3Tests.cs"], draft=flag, cat=lg_cat)
    check(f"test-only guard (draft={flag}): a Darling test file lists its classes, then every Darling Guard class, and the Lite Guard "
          "classes of Lite's reads scope",
          (r.get("areas"), r.get("darling_classes"), r.get("lite_scope"), r.get("lite_classes")), ("classes", "D3,D4,D1", "classes", "LG1,LG2"))
    check(f"test-only guard (draft={flag}): the why line names the rule",
          "only documentation and test classes changed, so those classes run with the Stage=Guard classes of each suite in its scope"
          in r.get("why", ""), True)
    r = draft_run(["README.md"], draft=flag, cat=lg_cat)
    check(f"test-only guard (draft={flag}): documentation only lists no class",
          (r.get("areas"), r.get("darling_classes"), r.get("lite_classes")), ("docs-only", "", ""))
r = cp.plan("pull_request", "dev", "feature/x", [], [LT + "L1Tests.cs"], rules, {**lg_cat, "listed": lambda suite, name: name != "LG2"})
check("test-only guard: a Guard class the host does not list is dropped", r.get("lite_classes"), "L1,LG1")
r = draft_run([LT + "L1Tests.cs", DT + "D1Tests.cs"], cat=lg_cat)
check("test-only guard: a changed Guard class is listed once", (r.get("darling_classes"), r.get("lite_classes")), ("D1", "L1,LG1,LG2"))
# A changed test file that is not safe: the whole pull request runs in full, as it does for a ready pull request.
r = draft_run([SERVICE, DT + "Helpers.cs"])
check("draft: an unsafe test file: full", (r.get("areas"), r.get("darling_scope")), ("darling", "full"))
r = draft_run([SERVICE, DT + "NoSuchTests.cs"])
check("draft: a test file the map does not know: full", r.get("darling_scope"), "full")
r = draft_run([SERVICE, DT + "Probe.csproj"])
check("draft: a .csproj in the test tree: full", r.get("darling_scope"), "full")
# The same files on a pull request that is ready for review: as today.
for files in ([SERVICE, DT + "D3Tests.cs"], [SERVICE]):
    r = draft_run(files, draft=False)
    check(f"ready: {len(files)} file(s): full", (r.get("areas"), r.get("darling_scope"), r.get("darling_classes")), ("darling", "full", ""))
check("ready: the why line has no draft rule", "draft runs only" in draft_run([SERVICE], draft=False).get("why", ""), False)
# Docs-only, test-only, a dev push and a base other than dev: as today, draft or not.
for flag in (True, False):
    check(f"draft={flag}: docs-only", draft_run(["README.md"], draft=flag).get("areas"), "docs-only")
    r = draft_run(["README.md", DT + "D3Tests.cs"], draft=flag)
    check(f"draft={flag}: test-only runs its classes and the Darling Guard class (#8355)", (r.get("areas"), r.get("darling_classes")), ("classes", "D3,D4,D1"))
    check(f"draft={flag}: a dev push is every area", draft_run([SERVICE], draft=flag, event="push").get("darling_scope"), "full")
    check(f"draft={flag}: a base other than dev is every area",
          draft_run([SERVICE], draft=flag, base="main").get("areas"), "all")
    check(f"draft={flag}: a path the workflow marked unknown is every area",
          draft_run([SERVICE, "unknown/odd.bin"], draft=flag).get("areas"), "all")
check("draft: parse_bool", [cp.parse_bool(x) for x in ("true", "True", "false", "", "no")] if hasattr(cp, "parse_bool") else None,
      [True, True, False, False, False])

tbl = real_cat["files"]
one = next(f for f, e in sorted(tbl.items()) if e["suite"] == "darling" and e["safe"] and len(e["classes"]) == 1)
r = cp.plan("pull_request", "dev", "x", [], ["README.md", one], live_rules := cs.Rules(), real_cat)
real_guard = sorted(c for c, t in real_cat["classes"]["darling"].items() if "Stage=Guard" in t and cs.NO_TESTS_TRAIT not in t)
check("real table: one class file narrows to its class and the Darling Guard classes (#8355)",
      (r["areas"], r["darling_classes"].split(",")[0], sorted(set(r["darling_classes"].split(",")) - {tbl[one]["classes"][0]})),
      ("classes", tbl[one]["classes"][0], [c for c in real_guard if c != tbl[one]["classes"][0]]))
check("real table: every row has a class", all(e["classes"] for e in tbl.values()), True)
no_test = {(s, c) for s, m in real_cat["classes"].items() for c, t in m.items() if cs.NO_TESTS_TRAIT in t}
check("real table: no picked name is a class without tests",
      sorted((e["suite"], c) for e in tbl.values() for c in e["tests"] if (e["suite"], c) in no_test), [])
check("real table: some file has a helper beside its tests", any(set(e["classes"]) - set(e["tests"]) and e["tests"] for e in tbl.values()), True)
check("real table: every safe file picks a class", all(e["tests"] for e in tbl.values() if e["safe"]), True)
unsafe = [f for f, e in tbl.items() if not e["safe"]]
check("real table: some helper files are unsafe", bool(unsafe), True)
r = cp.plan("pull_request", "dev", "x", [], ["README.md", one, unsafe[0]], live_rules, real_cat)
check("real table: an unsafe file is full", r["darling_scope"], "full")

# --- a ready pull request picks its classes from the nightly test map (#7728) ----------------------------------
import datetime as _dt

NOW = _dt.datetime(2026, 11, 5, 12, 0, tzinfo=_dt.timezone.utc)
SVC_Y = "Darling/PerformanceMonitor.Darling.Service/Y.cs"
MAP_FILES = [SERVICE, SVC_Y, LITE_SRC, DT + "D1Tests.cs", DT + "D3Tests.cs", LT + "L1Tests.cs", LT + "L2Tests.cs",
             "PerformanceMonitor.Common/Shared.cs"]
MAP_FILES += [cs.RUNG_MIGRATIONS, cs.RUNG_VERSION]  # #11437: the two store files the rung rows change, known to the map as they are in the nightly one


def fid(path):
    return MAP_FILES.index(path)


def make_map(built="2026-11-05T06:00:00Z", gone=False):
    """A stand-in nightly map: D2 covers SERVICE, D3 covers Y.cs, L2 covers LITE_SRC; D1 is the Guard class."""
    darling = {"D1": {"own": fid(DT + "D1Tests.cs"), "files": [], "seconds": 60.0},
               "D2": {"own": fid(DT + "D3Tests.cs"), "files": [fid(SERVICE)], "seconds": 60.0},
               "D3": {"own": fid(DT + "D3Tests.cs"), "files": [fid(SVC_Y)], "seconds": 60.0},
               "D4": {"own": fid(DT + "D3Tests.cs"), "files": [], "seconds": 60.0}}
    if gone:  # a class the tree no longer has
        darling["Gone"] = {"own": fid(DT + "D3Tests.cs"), "files": [fid(SERVICE)], "seconds": 60.0}
    lite = {"L1": {"own": fid(LT + "L1Tests.cs"), "files": [], "seconds": 600.0},
            "L2": {"own": fid(LT + "L2Tests.cs"), "files": [fid(LITE_SRC)], "seconds": 600.0},
            "L3": {"own": fid(LT + "L2Tests.cs"), "files": [], "seconds": 600.0}}
    return {"schema": 1, "sha": "abc", "built_at": built, "tool": "ci-plan-test", "files": MAP_FILES,
            "classes": {"darling": darling, "lite": lite}, "text_patterns": {}}


def sel(**kw):
    return {"map": make_map(), "error": "", "now": NOW, "shared_diff": "", "named": None, **kw}


def ready_run(files, selection="default", draft=False, event="pull_request", base="dev", cat=cc_cat):
    """A plan with the map input. A plan that has no such input answers as it did before the map, so only the checks that need the
    map fail."""
    selection = sel() if selection == "default" else selection
    try:
        return cp.plan(event, base, "feature/x", [], files, rules, cat, draft=draft, selection=selection)
    except TypeError:
        return cp.plan(event, base, "feature/x", [], files, rules, cat, draft=draft)


r = ready_run([SERVICE])
check("map: a mapped product file selects its class and the Guard class", (r.get("areas"), r.get("darling_classes")), ("classes", "D1,D2"))
check("map: a mapped product file: Lite is not run", (r.get("darling_scope"), r.get("lite_scope"), r.get("lite_classes")), ("classes", "none", ""))
check("map: a mapped product file: minutes and legs", (r.get("test_minutes"), r.get("legs"), r.get("build")), ("2.0", "1", "true"))
check("map: the why line names the rule and the map's age",
      ("ready pull request runs the classes the nightly test map selects" in r.get("why", ""),
       "map built 2026-11-05 06:00 UTC, 6.0 hours old" in r.get("why", "")), (True, True))
r = ready_run([LITE_SRC])
check("map: a Lite product file: its Lite class and the Darling Guard class", (r.get("darling_classes"), r.get("lite_classes")), ("D1", "L2"))
check("map: a Lite product file: scopes", (r.get("areas"), r.get("darling_scope"), r.get("lite_scope")), ("classes", "classes", "classes"))
r = ready_run([SERVICE, DT + "D3Tests.cs"])
check("map: a changed test file's classes join the map's", r.get("darling_classes"), "D1,D2,D3,D4")
r = ready_run([SERVICE, DT + "D3Tests.cs", LT + "L1Tests.cs"])
check("map: a changed Lite test file's class joins", r.get("lite_classes"), "L1")
# A new test class the map has never seen runs, whatever the map holds.
new_cat = {**cc_cat, "classes": {"darling": {**d_cls, "NewOne": set()}, "lite": l_cls},
           "files": {**cc_files, DT + "NewOneTests.cs": {"suite": "darling", "classes": ["NewOne"], "tests": ["NewOne"], "safe": True}}}
r = ready_run([SERVICE, DT + "NewOneTests.cs"], cat=new_cat)
check("map: a new test file's class is picked", r.get("darling_classes"), "D1,D2,NewOne")
# A class the map holds and the tree no longer has is never named.
r = ready_run([SERVICE], selection=sel(map=make_map(gone=True)))
check("map: a class the tree lost is not named", r.get("darling_classes"), "D1,D2")
# Keep-full files and files the map does not know are every class of the areas.
for label, files in (("global.json", [SERVICE, "global.json"]), (".csproj", [SERVICE, "Darling/PerformanceMonitor.Darling.Service/X.csproj"])):
    r = ready_run(files)
    check(f"map: {label} is a keep-full file", (r.get("areas"), r.get("darling_scope")), ("all" if label == "global.json" else "darling", "full"))
    check(f"map: {label}: the why line", "is a keep-full file" in r.get("why", ""), True)
r = ready_run([SERVICE, "Darling/PerformanceMonitor.Darling.Service/NewFile.cs"])
check("map: an unknown product file is FULL", (r.get("areas"), r.get("darling_scope"), r.get("lite_scope")), ("darling", "full", "reads"))
check("map: an unknown product file: the why line", "unknown file: Darling/PerformanceMonitor.Darling.Service/NewFile.cs" in r.get("why", ""), True)
r = ready_run(["PerformanceMonitor.Common/Shared.cs"], selection=sel(shared_diff=None))
check("map: a shared-project file whose diff cannot be read is FULL", r.get("darling_scope"), "full")
# #10543: a shared const change runs its readers, given them: the classes that name it (D4) and the classes that cover a file
# that names it (D3 covers SVC_Y), with the Guard class, not every class. Without them it is FULL, as before.
SHARED = "PerformanceMonitor.Common/Shared.cs"
shared_const = ("diff --git a/%s b/%s\n--- a/%s\n+++ b/%s\n@@ -1,1 +1,1 @@ class Shared\n-    public const int Limit = 1;\n"
                "+    public const int Limit = 2;\n" % (SHARED, SHARED, SHARED, SHARED))
readers_10543 = {"named": {"darling": {"D4"}}, "files": [SVC_Y]}
r = ready_run([SHARED], selection=sel(shared_diff=shared_const))
check("map: a shared const change with no readers given is FULL", (r.get("areas"), r.get("darling_scope")), ("all", "full"))
r = ready_run([SHARED], selection=sel(shared_diff=shared_const, compiled=readers_10543))
check("map: a shared const change runs the classes that name it or cover a file that names it",
      (r.get("areas"), r.get("darling_classes"), r.get("lite_scope")), ("classes", "D1,D3,D4", "none"))
THEME = "PerformanceMonitor.Ui/ThemeManager.cs"
r = cs.map_select(make_map(), [THEME], [], cc_cat["classes"], max_age_days=None, shared_diff=shared_const.replace(SHARED, THEME),
                  compiled=readers_10543)
check("map: a registration file with a const change is still FULL", (r["full"], "registration file" in r["reason"]), (True, True))
r = ready_run([SHARED, "PerformanceMonitor.Common/Other.cs"], selection=sel(shared_diff=shared_const, compiled=readers_10543))
check("map: a shared file the diff does not hold is still FULL", r.get("darling_scope"), "full")
# A stale map is FULL, a fresh one is not, and the why line says the age.
r = ready_run([SERVICE], selection=sel(map=make_map(built="2026-11-03T11:00:00Z")))   # 49 hours
check("map: a map 49 hours old is FULL", (r.get("areas"), r.get("darling_scope"), r.get("darling_classes")), ("darling", "full", ""))
check("map: a stale map: the why line", ("older than 2 days" in r.get("why", ""), "49.0 hours old" in r.get("why", "")), (True, True))
r = ready_run([SERVICE], selection=sel(map=make_map(built="2026-11-03T13:00:00Z")))   # 47 hours
check("map: a map 47 hours old still selects", (r.get("areas"), r.get("darling_classes")), ("classes", "D1,D2"))
r = ready_run([SERVICE], selection=sel(map=make_map(built="not a time")))
check("map: a map with no build time is FULL", r.get("darling_scope"), "full")
# A missing, unreadable or unconsulted map is FULL, with the reason in `why`.
r = ready_run([SERVICE], selection={"map": None, "error": "no nightly run has a test-map artifact", "now": NOW})
check("map: a missing map is FULL", (r.get("areas"), r.get("darling_scope"), r.get("darling_classes")), ("darling", "full", ""))
check("map: a missing map: the why line", "no nightly run has a test-map artifact" in r.get("why", ""), True)
check("map: a map that is not a map is FULL", ready_run([SERVICE], selection={"map": ["x"], "error": "", "now": NOW}).get("darling_scope"), "full")
check("map: a broken map never raises", ready_run([SERVICE], selection=sel(map={"schema": 1, "files": 5, "classes": 7})).get("darling_scope"), "full")
check("map: no selection input leaves the rule off", cp.plan("pull_request", "dev", "x", [], [SERVICE], rules, cc_cat)["darling_scope"], "full")
# #7734: a class list no longer has a length cap, because the legs read it from a file. 1,200 classes stay a selection.
big_map = make_map()
for i in range(1200):
    big_map["classes"]["darling"][f"Big{i}Tests"] = {"own": fid(DT + "D3Tests.cs"), "files": [fid(SERVICE)], "seconds": 1.0}
big_sel_cat = {**cc_cat, "classes": {"darling": {**d_cls, **{f"Big{i}Tests": set() for i in range(1200)}}, "lite": l_cls}}
r = ready_run([SERVICE], selection=sel(map=big_map), cat=big_sel_cat)
check("map: a 1,200 class selection stays a selection", (r.get("areas"), len(r.get("darling_classes", "").split(","))), ("classes", 1202))
check("map: no cap is named in the why line", "characters" in r.get("why", ""), False)
class_dir = os.path.join(tmp, "lists")
lines = cp.write_class_lists(class_dir, {"darling_classes": r["darling_classes"], "lite_classes": ""})
with open(os.path.join(class_dir, "darling-classes.txt"), encoding="utf-8") as fh:
    written_names = fh.read().splitlines()
check("class lists: the Darling file holds one name a line", (len(written_names), written_names[0]), (1202, r["darling_classes"].split(",")[0]))
check("class lists: an empty Lite list writes no file", os.path.exists(os.path.join(class_dir, "lite-classes.txt")), False)
check("class lists: the output lines say so", lines, ["class_lists=true", "darling_class_count=1202", "lite_class_count=0"])
check("class lists: nothing selected says false", cp.write_class_lists(os.path.join(tmp, "none"), {"darling_classes": "", "lite_classes": ""})[0], "class_lists=false")
# classes_naming_files over a small tree: a path built from literals names the file, a comment does not, and a file name that
# too many classes name is matched by path only.
tree = os.path.join(tmp, "namedtree")
dt_dir = os.path.join(tree, "Darling", "Darling.Tests")
os.makedirs(dt_dir, exist_ok=True)
for fname, body in (("OneTests.cs", 'Path.Combine(root, "A", "Program.cs")'), ("TwoTests.cs", 'Path.Combine(root, "B", "Program.cs")'),
                    ("CommentTests.cs", "// reads A/Program.cs\n var x = 1;"), ("PathTests.cs", 'File.ReadAllText("PerformanceMonitor.Collectors/Foo.cs")')):
    with open(os.path.join(dt_dir, fname), "w", encoding="utf-8") as fh:
        fh.write("namespace Darling.Tests;\npublic class " + fname[:-3] + " {\n [Fact] public void T() { " + body + "; }\n}\n")
got, common = cs.classes_naming_files(["A/Program.cs"], tree, common=100)
check("naming: a file name names the classes that hold it in a literal, not a comment", (got["darling"], common), (["OneTests", "TwoTests"], []))
got, common = cs.classes_naming_files(["A/Program.cs"], tree, common=1)
check("naming: a common file name is matched by path", (got["darling"], common), (["OneTests"], ["Program.cs"]))
got, _ = cs.classes_naming_files(["PerformanceMonitor.Collectors/Foo.cs", "Darling/Darling.Tests/OneTests.cs", "README.md"], tree)
check("naming: a full path in a literal names the file, a test file and a document name nothing", got["darling"], ["PathTests"])
# --- the five shared projects are judged by the diff, like Common and PlanAnalysis (#7734) ------------------------
check("shared: all seven projects are shared projects", len(cs.SHARED_PROJECT_DIRS), 7)
live_args = cs.selection_args(cs.Rules())
check("shared: none of the core filter's projects is keep-full wholesale",
      [p for p in live_args["keep_full"] if p.startswith(cs.SHARED_PROJECT_DIRS)], [])
COLL = "PerformanceMonitor.Collectors/Foo.cs"
plain = "diff --git a/%s b/%s\n--- a/%s\n+++ b/%s\n@@ -1,1 +1,1 @@ class Foo\n-    var a = 1;\n+    var a = 2;\n" % (COLL, COLL, COLL, COLL)
const_diff = plain.replace("var a = 2;", "public const int Limit = 2;")
check("shared: an ordinary change in Collectors selects by the map", cs.shared_change_reason([COLL], plain), None)
check("shared: a const change in Collectors is FULL", "const" in (cs.shared_change_reason([COLL], const_diff) or ""), True)
check("shared: a Collectors change with no diff is FULL", cs.shared_change_reason([COLL], None) is not None, True)
check("shared: the Ui theme loader is a registration file",
      cs.shared_change_reason(["PerformanceMonitor.Ui/ThemeManager.cs"], plain) is not None, True)
# --- #10402: a private const no code outside its type can read selects like any other edit ----------------------------
def src_block(path, source):
    """The source block symbol_diff_text() appends: a header with the line count, then every line behind the marker."""
    body = source.split("\n")
    return "\n" + "\n".join([cs._SRC_MARK + "SOURCE %d %s" % (len(body), path)] + [cs._SRC_MARK + ln for ln in body]) + "\n"

def const_change(decl, source):
    """shared_change_reason() over a diff that changes `decl` in COLL, with `source` as the file after the change (None: no source block)."""
    diff = plain.replace("var a = 2;", decl).replace("var a = 1;", decl.replace("2", "1"))
    if source is not None:
        diff += src_block(COLL, source)
    return cs.shared_change_reason([COLL], diff)

PRIV = "private const int Limit = 2;"
CLS = "class Foo {\n    %s\n    int M() { return Limit; }\n}\n"
check("const: a plain private const selects by the map", const_change(PRIV, CLS % PRIV), None)
check("const: a const with no modifier is private in a class", const_change("const int Limit = 2;", CLS % "const int Limit = 2;"), None)
check("const: a private string const and a local const select by the map",
      (const_change("private const string Limit = \"x\";", CLS % PRIV), const_change("        const int Limit = 2;", CLS % PRIV)), (None, None))
check("const: a public const keeps the full suite", "not private" in (const_change("public const int Limit = 2;", CLS % PRIV) or ""), True)
check("const: an internal const keeps the full suite", "not private" in (const_change("internal const int Limit = 2;", CLS % PRIV) or ""), True)
check("const: a protected and a private protected const keep the full suite",
      ["not private" in (const_change(f"{m} const int Limit = 2;", CLS % PRIV) or "") for m in ("protected", "private protected")], [True, True])
check("const: a private const that changes from public keeps the full suite",
      "not private" in (cs.shared_change_reason([COLL], plain.replace("var a = 1;", "public const int Limit = 1;").replace("var a = 2;", PRIV) + src_block(COLL, "class Foo {}")) or ""), True)
check("const: a private const with no source block keeps the full suite", "source could not be read" in (const_change(PRIV, None) or ""), True)
check("const: a partial type keeps the full suite", "partial type" in (const_change(PRIV, "partial class Foo {\n    %s\n}\n" % PRIV) or ""), True)
check("const: a partial struct and a partial record keep the full suite",
      ["partial type" in (const_change(PRIV, f"{k} {{\n    {PRIV}\n}}\n") or "") for k in ("partial struct Foo", "public sealed partial record Foo")], [True, True])
check("const: the word partial in a comment, a string or an initializer does not keep the full suite",
      const_change(PRIV, '// partial class\nclass Foo {\n    %s\n    string s = "partial class";\n    object o = new { partial = IsPartial, other = 1 };\n}\n' % PRIV), None)
check("const: a modifier-less const in a file with an interface keeps the full suite",
      "interface" in (const_change("const int Limit = 2;", "interface IFoo { const int Limit = 2; }\n") or ""), True)
check("const: an explicit private const in a file with an interface selects by the map",
      const_change(PRIV, "interface IFoo { void M(); }\nclass Foo {\n    %s\n}\n" % PRIV), None)
check("const: an attribute argument keeps the full suite",
      "attribute argument" in (const_change(PRIV, "class Foo {\n    %s\n    [Range(0, Limit)] public int P { get; set; }\n}\n" % PRIV) or ""), True)
check("const: a multi-line attribute argument keeps the full suite",
      "attribute argument" in (const_change(PRIV, "class Foo {\n    %s\n    [Foo(\n        Name = \"x\",\n        Max = Limit)]\n    int P;\n}\n" % PRIV) or ""), True)
check("const: a parameter attribute argument keeps the full suite",
      "attribute argument" in (const_change(PRIV, "class Foo {\n    %s\n    void M([Range(1, Limit)] int a) { }\n}\n" % PRIV) or ""), True)
check("const: a default parameter value keeps the full suite",
      "default parameter" in (const_change(PRIV, "class Foo {\n    %s\n    void M(string s, int n = Limit) { }\n}\n" % PRIV) or ""), True)
check("const: a default value in a generic-typed parameter keeps the full suite",
      "default parameter" in (const_change(PRIV, "class Foo {\n    %s\n    void M(Dictionary<int, string> d, int n = Limit * 2) { }\n}\n" % PRIV) or ""), True)
check("const: the initializer of a public const keeps the full suite",
      "non-private const Other" in (const_change(PRIV, "class Foo {\n    %s\n    public const int Other = Limit + 1;\n}\n" % PRIV) or ""), True)
check("const: the initializer of a const in an interpolated string keeps the full suite",
      "non-private const Other" in (const_change(PRIV, "class Foo {\n    %s\n    internal const string Other = $\"n={Limit}\";\n}\n" % PRIV) or ""), True)
check("const: a private const read through another private const that an attribute reads keeps the full suite",
      "attribute argument" in (const_change(PRIV, "class Foo {\n    %s\n    private const int Twice = Limit * 2;\n    [Range(0, Twice)] int P;\n}\n" % PRIV) or ""), True)
check("const: a private const read through another private const that a public const reads keeps the full suite",
      "non-private const Pub" in (const_change(PRIV, "class Foo {\n    %s\n    const int Twice = Limit * 2;\n    public const int Pub = Twice;\n}\n" % PRIV) or ""), True)
check("const: a second name in one declaration is followed too",
      "attribute argument" in (const_change("private const int A = 1, Limit = 2;", "class Foo {\n    private const int A = 1, Limit = 2;\n    [Range(0, Limit)] int P;\n}\n") or ""), True)
check("const: a comparison, a switch label, an indexer, an unrelated attribute and a string do not keep the full suite",
      const_change(PRIV, 'class Foo {\n    %s\n    [Fact] [Obsolete("Limit")] int M(int[] a, int n = 3) {\n        if (n == Limit) return a[Limit];\n        switch (n) { case Limit: return 1; }\n        var x = new[] { Limit };\n        return n >= Limit ? 1 : 0;\n    }\n}\n' % PRIV), None)
check("const: a protected internal const keeps the full suite",
      "not private" in (const_change("protected internal const int Limit = 2;", CLS % PRIV) or ""), True)
check("const: a second attribute list right after the first keeps the full suite",
      "attribute argument" in (const_change(PRIV, "class Foo {\n    %s\n    [Required][Range(0, Limit)] public int P { get; set; }\n}\n" % PRIV) or ""), True)
check("const: an enum member that reads it keeps the full suite, on one line and on several",
      ["enum member" in (const_change(PRIV, src) or "") for src in (
          "class Foo {\n    %s\n    public enum Kind { A = Limit }\n}\n" % PRIV,
          "class Foo {\n    %s\n    public enum Kind\n    {\n        A = 1,\n        B = Limit + 1,\n    }\n}\n" % PRIV)], [True, True])
check("const: an enum that does not read it does not keep the full suite",
      const_change(PRIV, "class Foo {\n    %s\n    public enum Kind { A = 1, B }\n    int M() { return Limit; }\n}\n" % PRIV), None)
check("const: a source line that is exactly END does not cut the block short",
      "attribute argument" in (const_change(PRIV, 'class Foo {\n    %s\n    string q = @"\nEND\n";\n    [Range(0, Limit)] int P;\n}\n' % PRIV) or ""), True)
check("const: a loop bound reading it selects by the map, not a default parameter",
      const_change(PRIV, "class Foo {\n    %s\n    int M(int n = 3) {\n        for (int i = 0; i < Limit; i++) { }\n        return (int)Limit;\n    }\n}\n" % PRIV), None)
check("const: a cast default, a grouped default and an indexer default keep the full suite",
      ["default parameter" in (const_change(PRIV, src) or "") for src in (
          "class Foo {\n    %s\n    void M(long n = (long)Limit) { }\n}\n" % PRIV,
          "class Foo {\n    %s\n    void M(int n = (Limit + 1) * 2) { }\n}\n" % PRIV,
          "class Foo {\n    %s\n    int this[int i = Limit] => i;\n}\n" % PRIV)], [True, True, True])
check("const: a short cast, an enum cast and a nested cast in a default keep the full suite (review bot)",
      ["default parameter" in (const_change(PRIV, "class Foo {\n    %s\n    public void M(%s) { }\n}\n" % (PRIV, p)) or "")
       for p in ("short x = (short)Limit", "MyEnum x = (MyEnum)Limit", "int x = (int)(Limit + 1)")], [True, True, True])
check("const: a global:: typed public const that reads it keeps the full suite (review bot)",
      "non-private const Y" in (const_change(PRIV, "class Foo {\n    %s\n    public const global::System.String Y = Limit;\n}\n" % PRIV) or ""), True)
check("const: a one-line class with an enum member that reads it keeps the full suite (review bot)",
      "enum member" in (const_change(PRIV, "public class Foo { %s public enum Kind { Max = Limit } }\n" % PRIV) or ""), True)
check("const: a default that stops before it, then a body that reads it, selects by the map",
      const_change(PRIV, "class Foo {\n    %s\n    int M(int a = 3) { var y = (long)Limit; return a; }\n    int this[int i = 3] => arr[Limit];\n}\n" % PRIV), None)
for label, params in (
        ("a global:: typed parameter", "global::System.Int32 n = Limit"),
        ("a verbatim-named parameter", "int @event = Limit"),
        ("an attribute with a nested array before it", "[Foo(new[] {1})] int n = Limit"),
        ("an attribute with typeof of an array before it", "[Foo(typeof(int[]))] int n = Limit"),
        ("a preprocessor line before it", "int a,\n#if X\n        int b,\n#endif\n        int n = Limit")):
    check(f"const: a default read ({label}) keeps the full suite (#10409)",
          "default parameter" in (const_change(PRIV, "class Foo {\n    %s\n    void M(%s) { }\n}\n" % (PRIV, params)) or ""), True)
check("const: a for loop bound and an assignment outside parentheses select by the map (#10409)",
      const_change(PRIV, "class Foo {\n    %s\n    int M(int n = 3) {\n        int t = Limit;\n        for (int i = 0; i < Limit; i += Limit) { t += Limit; }\n        return t;\n    }\n}\n" % PRIV), None)
check("const: a const with a modifier written after const keeps the full suite (#10409)",
      "non-private const Z" in (const_change(PRIV, "class Foo {\n    %s\n    const public int Z = Limit;\n}\n" % PRIV) or ""), True)
check("const: public on the line above const keeps the full suite",
      "not private" in (const_change("const int Limit = 2;", "class Foo {\n    public\n    const int Limit = 2;\n}\n") or ""), True)
check("const: a private const on a line after an unrelated line that holds a modifier word selects by the map",
      const_change(PRIV, "class Foo {\n    public int P { get; set; }\n    %s\n}\n" % PRIV), None)
check("const: an enum member still keeps the full suite",
      "enum" in (cs.shared_change_reason([COLL], "diff --git a/%s b/%s\n--- a/%s\n+++ b/%s\n@@ -3,1 +3,1 @@ public enum Kind\n-    A = 1,\n+    A = 2,\n" % (COLL, COLL, COLL, COLL)) or ""), True)
# End to end through git: symbol_diff_text() attaches the source of a shared file whose diff changes a const, from the
# second rev of a range, and only for such a file.
with tempfile.TemporaryDirectory() as groot:
    def run_git(*args):
        return subprocess.run(["git", "-C", groot, *args], capture_output=True, text=True, check=True).stdout
    os.makedirs(os.path.join(groot, "PerformanceMonitor.Collectors"))
    os.makedirs(os.path.join(groot, "PerformanceMonitor.Common"))
    def put(rel, text):
        with open(os.path.join(groot, rel), "w", encoding="utf-8", newline="") as fh:
            fh.write(text)
    put(COLL, "class Foo {\n    private const int Limit = 1;\n    int M() { return Limit; }\n}\n")
    put("PerformanceMonitor.Common/Bar.cs", 'class Bar {\n    private const int Cap = 1;\n    string q = @"\nEND\n";\n    [Range(0, Cap)] int P;\n}\n')
    put("PerformanceMonitor.Common/Baz.cs", "class Baz {\n    int a = 1;\n}\n")
    run_git("init", "-q")
    run_git("add", "-A")
    run_git("-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-q", "-m", "one")
    put(COLL, "class Foo {\n    private const int Limit = 2;\n    int M() { return Limit; }\n}\n")
    put("PerformanceMonitor.Common/Bar.cs", 'class Bar {\n    private const int Cap = 2;\n    string q = @"\nEND\n";\n    [Range(0, Cap)] int P;\n}\n')
    put("PerformanceMonitor.Common/Baz.cs", "class Baz {\n    int a = 2;\n}\n")
    run_git("add", "-A")
    run_git("-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-q", "-m", "two")
    text = cs.symbol_diff_text(groot, "HEAD^1", "HEAD")
    check("const: the diff carries the source of the two files that change a const, not the third",
          sorted(ln.split(" ", 2)[2] for ln in text.split("\n") if ln.startswith(cs._SRC_MARK + "SOURCE ")),
          ["PerformanceMonitor.Collectors/Foo.cs", "PerformanceMonitor.Common/Bar.cs"])
    check("const: a private const that only its own type reads selects by the map",
          cs.shared_change_reason([COLL], text), None)
    check("const: a private const that an attribute argument reads keeps the full suite, from a real diff",
          "attribute argument" in (cs.shared_change_reason(["PerformanceMonitor.Common/Bar.cs"], text) or ""), True)
    check("const: the source block adds no changed symbol",
          cs.changed_symbols(text), cs.changed_symbols(text.split(cs._SRC_MARK)[0]))
    check("const: the same diff from the working tree carries the source too",
          cs._SRC_MARK + "SOURCE 5 " + COLL in cs.symbol_diff_text(groot, "HEAD^1"), True)
    # The local tools append an untracked file after the block: its section must still be read (an enum is FULL).
    put(COLL, "class Foo {\n    private const int Limit = 3;\n    int M() { return Limit; }\n}\n")
    put("PerformanceMonitor.Common/New.cs", "public enum K { A }\n")
    wt = cs.symbol_diff(groot, "HEAD")
    check("const: an untracked file after the source block keeps its own section",
          (cs.shared_change_reason([COLL], wt[1]), "enum" in (cs.shared_change_reason([COLL, "PerformanceMonitor.Common/New.cs"], wt[1]) or "")), (None, True))
    # #10543: the readers of a changed compiled value are the test classes that name it, with no cap, and the tracked product
    # files that name it (a test project's file is not one of them).
    os.makedirs(os.path.join(groot, "Lite.Tests"))
    os.makedirs(os.path.join(groot, "Lite"))
    put("Lite.Tests/FooTests.cs", "class FooTests { [Fact] public void T() { int x = Foo.Limit; } }\n")
    put("Lite/User.cs", "class User { int y = Foo.Limit; }\n")
    put("Lite/Other.cs", "class Other { int Limitless = 1; }\n")
    run_git("add", "-A")
    run_git("-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-q", "-m", "three")
    idx = [("lite", "Lite.Tests/FooTests.cs", ["FooTests"], False, {"FooTests", "Foo", "Limit", "Fact"}),
           ("darling", "Darling/Darling.Tests/OtherTests.cs", ["OtherTests"], False, {"OtherTests", "Other"})]
    got = cs.compiled_readers(groot, {"Limit"}, idx)
    check("compiled: the readers of a changed const are the classes and the product files that name it",
          (got["named"], sorted(got["files"])), ({"lite": {"FooTests"}}, sorted([COLL, "Lite/User.cs"])))
    check("compiled: no changed name gives no answer, so the change stays FULL (#10554)", cs.compiled_readers(groot, set(), idx), None)
    # #10554: a test file that holds a test and a helper class joins like a helper-only file. MixedTests names Limit and declares
    # FakeRecords and a const that reads it, and UserTests names only the helper class, UsesTwice only the const.
    put("Lite.Tests/MixedTests.cs", "class MixedTests {\n    [Fact]\n    public void T() { int x = Foo.Limit; }\n}\nclass FakeRecords { const int Twice = Foo.Limit * 2; }\n")
    idx_mixed = [("lite", "Lite.Tests/MixedTests.cs", ["MixedTests", "FakeRecords"], False, {"MixedTests", "FakeRecords", "Foo", "Limit", "Twice", "Fact"}),
                 ("lite", "Lite.Tests/UserTests.cs", ["UserTests"], False, {"UserTests", "FakeRecords", "Fact"}),
                 ("lite", "Lite.Tests/UsesTwiceTests.cs", ["UsesTwiceTests"], False, {"UsesTwiceTests", "Twice", "Fact"}),
                 ("lite", "Lite.Tests/NamesTestClassTests.cs", ["NamesTestClassTests"], False, {"NamesTestClassTests", "MixedTests", "Fact"}),
                 ("lite", "Lite.Tests/UnrelatedTests.cs", ["UnrelatedTests"], False, {"UnrelatedTests", "Other", "Fact"})]
    got = cs.compiled_readers(groot, {"Limit"}, idx_mixed)
    # A class that names a test class (not a helper) is not followed: nothing reads a test class.
    check("compiled: a test file with a test and a helper: the classes that use the helper or its const run too (#10554)",
          got["named"], {"lite": {"MixedTests", "FakeRecords", "UserTests", "UsesTwiceTests"}})
check("compiled: a folder git cannot list gives no answer, so the const change stays FULL",
      cs.compiled_readers(tempfile.mkdtemp(), {"Limit"}, []), None)
# compiled_names reads the names of the consts and enums a shared diff declares, changes or removes.
_names_diff = ("diff --git a/%s b/%s\n--- a/%s\n+++ b/%s\n@@ -1,1 +1,1 @@ class Foo\n-    internal const string Old = \"x\";\n"
               "+    public const int A = 1, B = 2;\n@@ -9,1 +9,1 @@ public enum Color\n-    Red = 1,\n+    Red = 2,\n"
               "@@ -20,0 +20,1 @@ class Foo\n+public enum Band { Low }\n" % (COLL, COLL, COLL, COLL))
check("compiled: the names of a shared diff's consts and enums", cs.compiled_names([COLL], _names_diff), {"Old", "A", "B", "Color", "Band"})
check("compiled: a file the change does not list as shared adds no name", cs.compiled_names(["PerformanceMonitor.Common/Other.cs"], _names_diff), set())
check("compiled: no diff, no name", cs.compiled_names([COLL], None), set())
# #10554: a const whose initializer holds a semicolon in a string literal still reads the name after it, and an enum word in a
# comment opens no enum body.
check("compiled: a SQL const that joins a string with a semicolon to a changed const is derived (#10554)",
      cs.derived_names({"TableName"}, ['class A { public const string Sql = "SET NOCOUNT ON; " + Shared.TableName; }']), {"TableName", "Sql"})
check("compiled: a const with a semicolon in a char literal and a comment is derived (#10554)",
      cs.derived_names({"Limit"}, ["class A { const int N = ';' + Limit; /* const int M = 1; */ }"]), {"Limit", "N"})
check("compiled: the words 'enum value' in a doc comment name no enum, a real enum still does (#10554)",
      cs.derived_names({"HealthSeverity"}, ["/// <summary>An enum value is set.</summary>\npublic class Foo\n{\n    HealthSeverity S;\n}\n"]), {"HealthSeverity"})
check("compiled: an enum whose member reads a changed const is derived (#10554)",
      cs.derived_names({"Limit"}, ["public enum Band { Low = Limit }\n"]), {"Limit", "Band"})
# A flagged const or enum change whose name cannot be read has no readers to narrow to, so the plan stays FULL.
_unnamed = ("diff --git a/%s b/%s\n--- a/%s\n+++ b/%s\n@@ -1,1 +1,1 @@ class Shared // enum\n-    var a = 1;\n+    var a = 2;\n" % ((SHARED,) * 4))
check("compiled: the enum header with no name flags the change and names nothing (#10554)",
      (cs.shared_change_reason([SHARED], _unnamed) is not None, cs.compiled_names([SHARED], _unnamed)), (True, set()))
r = ready_run([SHARED], selection=sel(shared_diff=_unnamed, compiled=cs.compiled_readers(tempfile.mkdtemp(), cs.compiled_names([SHARED], _unnamed), [])))
check("map: a const or enum change with no readable name is FULL, not narrowed to no readers (#10554)", (r.get("areas"), r.get("darling_scope")), ("all", "full"))
# On the real tree, a change to HealthSeverity names the classes that name it and not the whole suite (#10554: the words of
# the doc comments that say "enum <word>" had selected every class). The bound is the whole suite, not a share of it,
# because more classes name HealthSeverity as features land (#12346).
_real_idx = cs.test_file_index(cs.ROOT)
_hs = cs.compiled_readers(cs.ROOT, {"HealthSeverity"}, _real_idx)
_hs_named = {(s_, c_) for s_, v_ in _hs["named"].items() for c_ in v_}
_hs_direct = {(s_, c_) for s_, _f, cls_, _g, w_ in _real_idx if "HealthSeverity" in w_ for c_ in cls_}
_all_classes = {(s_, c_) for s_, _f, cls_, _g, _w in _real_idx for c_ in cls_}
check("compiled: a HealthSeverity change selects the classes that name it, not the whole suite (#10554)",
      (bool(_hs_direct), _hs_direct <= _hs_named, len(_hs_named) < len(_all_classes)), (True, True, True))
# #10590: a pull request that edits a single-line const and the continuation line of a multiline const (its `const T Name =` header
# is an unchanged context line) names both consts, so the readers of the multiline one run. A second multiline const sits in another
# shared file whose diff holds no const header line. A test-project file that holds only an enum whose member reads a changed const
# is not in test_file_index() (it declares no class), and the classes that read that enum run too.
with tempfile.TemporaryDirectory() as groot:
    def run_git(*args):
        return subprocess.run(["git", "-C", groot, *args], capture_output=True, text=True, check=True).stdout
    def put(rel, text):
        os.makedirs(os.path.dirname(os.path.join(groot, rel)), exist_ok=True)
        with open(os.path.join(groot, rel), "w", encoding="utf-8", newline="") as fh:
            fh.write(text)
    _BAR = "PerformanceMonitor.Common/Bar.cs"
    def _foo(small, tail):
        return ("class Foo {\n    public const int Small = %d;\n    public const int Mode = Small + 1;\n    public const string Sql =\n"
                '        "SELECT " +\n        "%s";\n}\n' % (small, tail))
    def _bar(tail):
        return 'class Bar {\n    public const string Other =\n        "%s";\n}\n' % tail
    put(COLL, _foo(1, "a"))
    put(_BAR, _bar("x"))
    put("Lite.Tests/SqlTests.cs", "class SqlTests { [Fact] public void T() { var s = Foo.Sql; } }\n")
    put("Lite.Tests/OtherTests.cs", "class OtherTests { [Fact] public void T() { var s = Bar.Other; } }\n")
    put("Lite.Tests/SmallTests.cs", "class SmallTests { [Fact] public void T() { var s = Foo.Small; } }\n")
    put("Lite.Tests/UnrelatedTests.cs", "class UnrelatedTests { [Fact] public void T() { var s = Foo.Nothing; } }\n")
    put("Lite.Tests/ModeFlag.cs", "public enum ModeFlag\n{\n    X = Foo.Mode,\n}\n")
    put("Lite.Tests/FlagTests.cs", "class FlagTests { [Fact] public void T() { var f = ModeFlag.X; } }\n")
    run_git("init", "-q")
    run_git("add", "-A")
    run_git("-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-q", "-m", "one")
    put(COLL, _foo(2, "b"))
    put(_BAR, _bar("y"))
    run_git("add", "-A")
    run_git("-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-q", "-m", "two")
    _diff = cs.symbol_diff_text(groot, "HEAD^1", "HEAD")
    _got_names = cs.compiled_names([COLL, _BAR], _diff)
    check("compiled: the continuation line of a multiline const names the const, beside a single-line const edit (#10590)",
          ("Small" in _got_names, "Sql" in _got_names), (True, True))
    check("compiled: the continuation line of a multiline const in another shared file names it too (#10590)", "Other" in _got_names, True)
    check("compiled: a const whose lines the diff does not touch is not named (#10590)", "Mode" in _got_names, False)
    _idx = cs.test_file_index(groot)
    check("compiled: the classes that read the multiline consts and the single-line one run (#10590)",
          cs.compiled_readers(groot, _got_names, _idx)["named"]["lite"] - {"FlagTests"}, {"SqlTests", "OtherTests", "SmallTests"})
    check("compiled: a class that reads an enum of a test file with no class, whose member reads the changed const, runs (#10590)",
          cs.compiled_readers(groot, {"Small"}, _idx)["named"], {"lite": {"SmallTests", "FlagTests"}})
    # #10590 (outside comment): a pull request that edits ONLY a continuation line of a multiline shared const (no `const` header
    # line in the diff, no other const edit) still selects the const's readers: shared_change_reason() reads the hunk against the
    # file's const spans. A private multiline const keeps the private_const_reason answer: no reason, so the map's edges select.
    _PRIV = "PerformanceMonitor.Common/Priv.cs"
    _commit = lambda msg: (run_git("add", "-A"), run_git("-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-q", "-m", msg))
    put(_PRIV, 'class Priv {\n    private const string P =\n        "a";\n}\n')
    _commit("three")
    put(_BAR, _bar("z"))
    _commit("four")
    _bar_only = cs.symbol_diff_text(groot, "HEAD^1", "HEAD")
    put(_PRIV, 'class Priv {\n    private const string P =\n        "b";\n}\n')
    _commit("five")
    _priv_only = cs.symbol_diff_text(groot, "HEAD^1", "HEAD")
    _only_map = {"schema": 1, "sha": "abc", "built_at": "2026-11-05T06:00:00Z", "tool": "ci-plan-test",
                 "files": [_BAR, _PRIV, "Lite.Tests/OtherTests.cs"],
                 "classes": {"lite": {"OtherTests": {"own": 2, "files": [], "seconds": 1.0}}}, "text_patterns": {}}
    _only_found = {"lite": {"OtherTests": set()}}
    _bar_readers = cs.compiled_readers(groot, cs.compiled_names([_BAR], _bar_only), _idx)
    check("compiled: a continuation-only edit of a multiline shared const names the const (#10590)", cs.compiled_names([_BAR], _bar_only), {"Other"})
    check("compiled: a continuation-only edit of a multiline shared const is a compiled change (#10590)",
          cs.shared_change_reason([_BAR], _bar_only) is not None, True)
    _bar_sel = cs.map_select(_only_map, [_BAR], [], _only_found, max_age_days=None, shared_diff=_bar_only, compiled=_bar_readers)
    check("map: a continuation-only edit of a multiline shared const runs the classes that read it (#10590)",
          (_bar_sel["full"], _bar_sel["why"]["lite"].get("OtherTests")), (False, "names a changed shared const or enum"))
    check("map: a continuation-only edit of a multiline shared const with no readers given is FULL (#10590)",
          cs.map_select(_only_map, [_BAR], [], _only_found, max_age_days=None, shared_diff=_bar_only, compiled=None)["full"], True)
    check("compiled: a continuation-only edit of a private multiline const is not a compiled change (#10590)",
          cs.shared_change_reason([_PRIV], _priv_only), None)
    _priv_sel = cs.map_select(_only_map, [_PRIV], [], _only_found, max_age_days=None, shared_diff=_priv_only,
                              compiled=cs.compiled_readers(groot, cs.compiled_names([_PRIV], _priv_only), _idx))
    check("map: a continuation-only edit of a private multiline const selects by the map's edges (#10590)",
          (_priv_sel["full"], _priv_sel["compiled"], _priv_sel["why"]["lite"]), (False, "", {}))
# #10608: a changed const is read through its declaring type. `Shown` is an ordinary word, so a test file that holds only the word
# (a variable, a property, a helper) reads some other `Shown` and does not run. A file runs when it names `Type.Shown` (a nested or
# namespace-qualified type too), imports the type with `using static`, or is code of the type (declares it, a partial of it, or a
# class that derives from it). A changed enum is read by its own name, as before.
with tempfile.TemporaryDirectory() as groot:
    def run_git(*args):
        return subprocess.run(["git", "-C", groot, *args], capture_output=True, text=True, check=True).stdout
    def put(rel, text):
        os.makedirs(os.path.dirname(os.path.join(groot, rel)), exist_ok=True)
        with open(os.path.join(groot, rel), "w", encoding="utf-8", newline="") as fh:
            fh.write(text)
    def _foo(shown):
        return ("namespace Ns {\nclass Outer {\n    public class Foo {\n        int M() {\n            const int Shown = %d;\n            return Shown;\n        }\n"
                "        public const int Wide = Shown + 1;\n    }\n}\npublic enum Color { Red }\n}\n" % shown)
    put(COLL, _foo(5))
    put("Lite.Tests/QualifiedTests.cs", "class QualifiedTests { [Fact] public void T() { var s = Ns.Outer.Foo.Shown; } }\n")
    put("Lite.Tests/NestedTests.cs", "class NestedTests { [Fact] public void T() { var s = Foo.Shown; } }\n")
    put("Lite.Tests/StaticTests.cs", "using static Ns.Outer.Foo;\nclass StaticTests { [Fact] public void T() { var s = Shown; } }\n")
    put("Lite.Tests/DerivedTests.cs", "class DerivedTests : Foo { [Fact] public void T() { var s = Shown; } }\n")
    put("Lite.Tests/DerivedWideTests.cs", "class DerivedWideTests { [Fact] public void T() { var s = Foo.Wide; } }\n")
    put("Lite.Tests/WordTests.cs", "class WordTests { [Fact] public void T() { var Shown = 3; var again = Shown + 1; } }\n")
    put("Lite.Tests/OtherTypeTests.cs", "class OtherTypeTests { [Fact] public void T() { var s = Other.Shown; } }\n")
    put("Lite.Tests/StaHelper.cs", "class StaHelper { public static int Shown; }\n")
    put("Lite.Tests/ColorTests.cs", "class ColorTests { [Fact] public void T() { var c = Color.Red; } }\n")
    put("Lite/User.cs", "class User { int y = Foo.Shown; }\n")
    put("Lite/Words.cs", "class Words { int Shown = 1; }\n")
    put("Lite/Status.cs", "public enum Status { Shown, Hidden }\n")
    put("Lite/Alert.cs", "public class AlertStatus { public const int Shown = 1; }\n")
    put("Lite.Tests/AlertTests.cs", "class AlertTests { [Fact] public void T() { var s = AlertStatus.Shown; } }\n")
    put("Lite.Tests/StatusTests.cs", "class StatusTests { [Fact] public void T() { var s = Status.Hidden; } }\n")
    run_git("init", "-q")
    run_git("add", "-A")
    run_git("-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-q", "-m", "one")
    put(COLL, _foo(6))
    run_git("add", "-A")
    run_git("-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-q", "-m", "two")
    _qdiff = cs.symbol_diff_text(groot, "HEAD^1", "HEAD")
    _qnames = cs.compiled_names([COLL], _qdiff)
    check("compiled: a local const edit names the const (#10608)", _qnames, {"Shown"})
    _qgot = cs.compiled_readers(groot, _qnames, cs.test_file_index(groot))
    check("compiled: a test file that names the changed const through its type, or imports it, runs; a file with the bare word does not (#10608)",
          _qgot["named"], {"lite": {"QualifiedTests", "NestedTests", "StaticTests", "DerivedTests", "DerivedWideTests"}})
    check("compiled: the product files that read the changed const are the type's own file and its qualified readers (#10608)",
          sorted(_qgot["files"]), sorted([COLL, "Lite/User.cs"]))
    check("compiled: an enum with a member that shares the const's name is not a changed value (#10608)", "StatusTests" in _qgot["named"]["lite"], False)
    _egot = cs.compiled_readers(groot, {"Color"}, cs.test_file_index(groot))
    check("compiled: a changed enum is read by its own name (#10608)", _egot["named"], {"lite": {"ColorTests"}})
# #10608: a name derives from a changed const only through a file that reads that const. `Cpu` is also another type's const, and that
# type's `All = { Cpu }` and `Tables = All` are not changed values: deriving them put every class that names an `All` of any type into
# the selection (#10547: 6733 classes for 11 names). A product const that names `Kinds.Cpu` through its type still derives.
with tempfile.TemporaryDirectory() as groot:
    def run_git(*args):
        return subprocess.run(["git", "-C", groot, *args], capture_output=True, text=True, check=True).stdout
    def put(rel, text):
        os.makedirs(os.path.dirname(os.path.join(groot, rel)), exist_ok=True)
        with open(os.path.join(groot, rel), "w", encoding="utf-8", newline="") as fh:
            fh.write(text)
    def _kinds(cpu):
        return ("namespace Ns {\npublic static class Kinds {\n    public const string Cpu = \"%s\";\n"
                "    public static readonly string[] Listed = { Cpu };\n}\n}\n" % cpu)
    put(COLL, _kinds("cpu"))
    put("Lite/Export.cs", 'public static class Export {\n    public const string Cpu = "system_health_cpu";\n'
        "    public static readonly string[] All = { Cpu };\n    public static readonly string[] Tables = All;\n}\n")
    put("Lite/Reader.cs", 'class Reader { public const string Joined = Kinds.Cpu + ":x"; }\n')
    put("Lite.Tests/KindsTests.cs", "class KindsTests { [Fact] public void T() { var s = Kinds.Cpu; } }\n")
    put("Lite.Tests/ListedTests.cs", "class ListedTests { [Fact] public void T() { var s = Kinds.Listed; } }\n")
    put("Lite.Tests/JoinedTests.cs", "class JoinedTests { [Fact] public void T() { var s = Reader.Joined; } }\n")
    put("Lite.Tests/ExportAllTests.cs", "class ExportAllTests { [Fact] public void T() { var s = Export.All; } }\n")
    put("Lite.Tests/ExportTablesTests.cs", "class ExportTablesTests { [Fact] public void T() { var s = Export.Tables; } }\n")
    put("Lite.Tests/ExportCpuTests.cs", "class ExportCpuTests { [Fact] public void T() { var s = Export.Cpu; } }\n")
    run_git("init", "-q")
    run_git("add", "-A")
    run_git("-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-q", "-m", "one")
    put(COLL, _kinds("cpu_ceiling"))
    run_git("add", "-A")
    run_git("-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-q", "-m", "two")
    _kdiff = cs.symbol_diff_text(groot, "HEAD^1", "HEAD")
    _knames = cs.compiled_names([COLL], _kdiff)
    check("compiled: the changed const of one type names itself (#10608)", set(_knames), {"Cpu"})
    _kgot = cs.compiled_readers(groot, _knames, cs.test_file_index(groot))
    check("compiled: a same-named const of another type derives nothing, so the classes that read that type's `All` do not run (#10608)",
          _kgot["named"], {"lite": {"KindsTests", "ListedTests", "JoinedTests"}})

# A dev push plans its areas and no legs (#10785), a base other than dev runs everything, docs-only and test-only are as before (a draft is planned as a ready pull request, #10387).
# #7819, rule 10: a dev push with the map picks its areas as a ready pull request does, and plans no test legs whatever it picks
# (#10785); without the map it plans every area. The hourly workflow_dispatch run plans every area and its legs. full_suite says
# which runs set the `CI full suite` status.
r = ready_run([SERVICE], event="push")
# #10785: it still builds and picks its areas, but plans no legs, no class list and no `CI full suite`.
check("map: a dev push with the map still picks its areas, and builds", (r.get("areas"), r.get("lite_scope"), r.get("build")), ("classes", "none", "true"))
check("map: a dev push with the map plans no legs and no class list (#10785)",
      (r.get("legs"), r.get("legs_json"), r.get("darling_classes"), r.get("lite_classes"), r.get("test_minutes"), r.get("full_suite")),
      ("0", "[]", "", "", "0", "false"))
_push_lists = os.path.join(tmp, "push-lists")
check("map: a dev push's class_lists is false, and it writes no list file (#10785)",
      (cp.write_class_lists(_push_lists, r)[0], os.path.exists(_push_lists)), ("class_lists=false", False))
check("map: the pull request of the same file still plans its leg and its classes", (ready_run([SERVICE]).get("legs"), ready_run([SERVICE]).get("darling_classes")), ("1", "D1,D2"))
check("map: a dev push's why line names the push", "a dev push picks the classes the nightly test map selects" in r.get("why", ""), True)
check("map: a dev push's why line says no legs run (#10785)", "plans no test legs" in r.get("why", ""), True)
r = ready_run([SERVICE], event="push", selection={"map": None, "error": "no nightly run has a test-map artifact", "now": NOW})
check("map: a dev push without a readable map plans its areas in full, as rule 5 says, and no legs (#10785)", (r.get("areas"), r.get("darling_scope"), r.get("legs"), r.get("full_suite")), ("darling", "full", "0", "false"))
check("map: a dev push without a readable map: the why line", "A dev push picks its classes from the nightly test map, but no nightly run has a test-map artifact" in r.get("why", ""), True)
r = ready_run(["unknown/odd.txt"], event="push", selection={"map": None, "error": "no nightly run has a test-map artifact", "now": NOW}, cat=full)
check("map: a dev push of a path the workflow marked unknown, without a map, plans every area but no legs and no full suite (#10785)", (r.get("areas"), r.get("legs"), r.get("full_suite")), ("all", "0", "false"))
r = ready_run([SERVICE, "global.json"], event="push")
check("map: a dev push of a keep-full file plans every area but is not the full suite (#10785)", (r.get("areas"), r.get("legs"), r.get("full_suite")), ("all", "0", "false"))
check("map: a dev push of documentation only builds nothing", (ready_run(["README.md"], event="push").get("areas"), ready_run(["README.md"], event="push").get("build")), ("docs-only", "false"))
check("map: a dev push of a path the workflow marked unknown is FULL", ready_run(["unknown/push-was-forced"], event="push").get("areas"), "all")
check("map: a dev push with an empty file list is FULL", ready_run([], event="push").get("areas"), "all")
check("map: a dev push without the map input plans every area, no legs and no full suite (#10785)",
      (run([SERVICE], event="push").get("areas"), run([SERVICE], event="push").get("legs"), run([SERVICE], event="push").get("full_suite")), ("all", "0", "false"))
r = run([SERVICE], event="workflow_dispatch", cat=full)
check("map: the hourly dispatch runs every area", (r.get("outcome"), r.get("areas"), r.get("legs"), r.get("full_suite")), ("run", "all", "12", "true"))
check("map: a dispatch given the map still runs every area", ready_run([SERVICE], event="workflow_dispatch").get("areas"), "all")
check("map: a pull request that runs every area says full_suite too", run(["unknown/odd.txt"]).get("full_suite"), "true")
check("map: a mapped pull request is not the full suite", ready_run([SERVICE]).get("full_suite"), "false")
check("map: a base other than dev is FULL", ready_run([SERVICE], base="main").get("areas"), "all")
check("map: docs-only stays docs-only", ready_run(["README.md"]).get("areas"), "docs-only")
r = ready_run(["README.md", DT + "D3Tests.cs"])
check("map: test-only stays test-only, its classes and the Guard class, not the map's (#8355)", (r.get("areas"), r.get("darling_classes")), ("classes", "D3,D4,D1"))
r = ready_run([SERVICE, "unknown/odd.bin"])
check("map: a path the workflow marked unknown is every area", r.get("areas"), "all")

# --- a file no area knows (#9441) --------------------------------------------------------------------------------
# A file no area filter names, and that is no build input, selects the classes that read it and nothing of its own. The readers
# come from readers_of here, a stand-in for the scan of the test sources (D3 reads the file; Gone is a class the tree lacks).
Q = "docs/darling/store-tables.csv"
TOOL_SRC = "tools/CompactionRepro/Program.cs"
READERS = lambda files: {"darling": ["D3", "Gone", "Helper"], "lite": []}
NO_READERS = lambda files: {"darling": [], "lite": []}


def quiet_run(files, readers=READERS, selection=None, draft=False, event="pull_request", cat=cc_cat, **kw):
    return cp.plan(event, "dev", "feature/x", [], files, rules, cat, draft=draft, selection=selection, readers_of=readers, **kw)


r = quiet_run([Q])
check("quiet: only the file, a class reads it: that class runs alone", (r["areas"], r["darling_classes"], r["lite_scope"], r["build"]), ("classes", "D3", "none", "true"))
check("quiet: the class that does not exist and the helper never reach the plan", ("Gone" in r["darling_classes"], "Helper" in r["darling_classes"]), (False, False))
check("quiet: one class is one leg, not the full suite", (r["legs"], r["full_suite"]), ("1", "false"))
check("quiet: the why line names the file", Q in r["why"], True)
r = quiet_run([Q], readers=NO_READERS)
check("quiet: only the file, no class reads it: nothing runs", (r["areas"], r["build"], r["legs"], r["full_suite"]), ("docs-only", "false", "0", "false"))
check("quiet: no reader: the why line says so", "no test class reads them" in r["why"], True)
r = quiet_run([Q, "README.md"], readers=NO_READERS)
check("quiet: with documentation, no reader: nothing runs", (r["areas"], r["build"]), ("docs-only", "false"))
for label, files in (("a repro tool source", [TOOL_SRC]), ("a repro tool script", ["tools/CompactionRepro/measure-sorted-threads.sh"]),
                     ("a repro tool project", ["tools/CompactionRepro/CompactionRepro.csproj"]), ("a release workflow", [".github/workflows/darling-msi.yml"]),
                     ("a generated page", ["docs/codemap.html"]), ("a generated index", ["docs/codemap.json"]), ("a schema script", [".github/sql/ci_validate_installation.sql"]),
                     ("an upgrade script", ["upgrades/3.0.0-to-3.1.0/01_x.sql"])):
    r = quiet_run(files, readers=NO_READERS)
    check(f"quiet: {label} with no reader runs nothing", (r["areas"], r["build"]), ("docs-only", "false"))
check("quiet: a workflow file still runs actionlint", quiet_run([".github/workflows/darling-msi.yml"], readers=NO_READERS)["actionlint"], "true")
# The same files with a product file: the rest of the change selects as before, and the readers join.
r = quiet_run([SERVICE, Q], selection=sel())
check("quiet: ready, with a product file: the map's classes plus the reader", (r["areas"], r["darling_classes"], r["lite_scope"]), ("classes", "D1,D2,D3", "none"))
check("quiet: ready, with a product file: not the full suite", r["full_suite"], "false")
r = quiet_run([SERVICE, TOOL_SRC], selection=sel(), readers=NO_READERS)
check("quiet: ready, a repro .cs file beside a product file adds nothing and is not FULL", (r["areas"], r["darling_classes"]), ("classes", "D1,D2"))
r = quiet_run([Q], selection=sel())
check("quiet: ready, only the file: the reader alone, no Guard class, never the map's tree readers", (r["areas"], r["darling_classes"], r["lite_scope"]), ("classes", "D3", "none"))
r = quiet_run([Q], selection=sel(), readers=NO_READERS)
check("quiet: ready, only the file, no reader: nothing runs", (r["areas"], r["build"], r["full_suite"]), ("docs-only", "false", "false"))
tp_map = make_map()
tp_map["text_patterns"] = {"D4": [Q], "D2": "tree"}        # the map saw D4 read the file as text, and D2 read the whole tree
r = quiet_run([Q], selection=sel(map=tp_map), readers=NO_READERS)
check("quiet: ready: a class the map says reads the file as text runs, a tree reader does not", (r["areas"], r["darling_classes"]), ("classes", "D4"))
r = quiet_run([Q], selection=sel(map=make_map(built="2026-10-01T06:00:00Z")), readers=NO_READERS)
check("quiet: ready: a stale map is no reason for FULL", (r["areas"], r["full_suite"]), ("docs-only", "false"))
r = quiet_run([SERVICE, Q], selection={"map": None, "error": "no nightly run has a test-map artifact", "now": NOW})
check("quiet: ready, a missing map: the product file's areas in full, the reader is inside them", (r["areas"], r["darling_scope"]), ("darling", "full"))
r = quiet_run([Q], selection={"map": None, "error": "no nightly run has a test-map artifact", "now": NOW})
check("quiet: ready, a missing map, only the file: the reader alone", (r["areas"], r["darling_classes"]), ("classes", "D3"))
r = quiet_run([SERVICE, Q], draft=True)
check("quiet: a draft with a product file and no map: the Darling suite in full holds the reader", (r["areas"], r["darling_scope"]), ("darling", "full"))
r = quiet_run([Q], draft=True)
check("quiet: a draft with only the file: the reader alone", (r["areas"], r["darling_classes"]), ("classes", "D3"))
r = quiet_run([SERVICE, Q])
check("quiet: neither draft nor map: the Darling suite in full holds the Darling reader", (r["areas"], r["darling_scope"]), ("darling", "full"))
r = quiet_run([Q, DT + "D3Tests.cs"])
check("quiet: with a test file: the test file's classes, the Guard class and the reader", (r["areas"], r["darling_classes"]), ("classes", "D3,D4,D1"))
# #10543: a reader in a suite the rest of the plan does not run in full joins it, and the plan is written out as class lists: the
# Lite suite in full is its every class, and the reader is added to what the Darling suite runs. Not every area.
r = quiet_run([LITE_SRC, Q])
check("quiet: a Darling reader beside a Lite file the Darling suite only partly runs: the Lite suite plus the reader",
      (r["areas"], "D3" in r["darling_classes"].split(","), r["lite_classes"], r["full_suite"]), ("classes", True, "L1,L2,L3", "false"))
check("quiet: ... and the why line names the readers", "adds the classes that read it (1 Darling, 0 Lite)" in r["why"], True)
r = quiet_run([Q], readers=lambda files: {"darling": [], "lite": ["L2"]})
check("quiet: a Lite reader runs on its own", (r["areas"], r["darling_scope"], r["lite_scope"], r["lite_classes"]), ("classes", "none", "classes", "L2"))
# A scan that fails is every area, never a red run.
def broken(files):
    raise OSError("unreadable")
r = quiet_run([SERVICE, Q], readers=broken)
check("quiet: a failed scan is every area", (r["areas"], "scan for test classes that read" in r["why"]), ("all", True))
# What keeps the whole suite.
for label, f in (("the workflow's unknown/ path", "unknown/forced"), ("a restore input", "Directory.Packages.props"), ("a lock file", "other/packages.lock.json"),
                 ("a project file outside tools/", "other/X.csproj"), ("a props file", "other/Y.props"),
                 ("the quarantine list", ".github/ci-quarantine.txt"), ("global.json beside nothing else", "global.json")):
    r = quiet_run([Q, f], readers=NO_READERS, selection=sel())
    check(f"keeps the whole suite: {label}", r["areas"], "all")
# #11437: the compiler settings are read by the build alone: .editorconfig plans the build and the Guard classes, not every class.
r = quiet_run([".editorconfig"], readers=NO_READERS, selection=sel())
check("editorconfig alone: the build and the Guard classes, not every area",
      (r["areas"], r["build"], r["darling_classes"], r["full_suite"], r["script_tests"]), ("classes", "true", "D1", "false", "false"))
r = quiet_run([".editorconfig"], readers=NO_READERS)
check("editorconfig alone, no map: still the Guard classes, not every area", (r["areas"], r["darling_classes"]), ("classes", "D1"))
r = quiet_run([".editorconfig"], readers=lambda files: {"darling": ["D3"], "lite": []}, selection=sel())
check("editorconfig alone: a class that reads it as text joins", r["darling_classes"], "D1,D3")
r = quiet_run([".editorconfig", SERVICE], readers=NO_READERS, selection=sel())
check("editorconfig beside a product file: the map's classes plus the Guard classes", (r["areas"], r["darling_classes"]), ("classes", "D1,D2"))
r = quiet_run([".editorconfig", "Directory.Packages.props"], readers=NO_READERS, selection=sel())
check("editorconfig beside Directory.Packages.props stays the whole suite", r["areas"], "all")
r = quiet_run([".editorconfig"], readers=NO_READERS, selection=sel(), event="push")
check("editorconfig on a dev push: the same plan as a pull request (a push runs no test leg)", r["areas"], "classes")
# #11437: TestMapShadowGuardTests and CiSelectReplayGuardTests carry no Guard trait, so a pull request runs one only when the map holds
# a text pattern for a file it changes. Here L3 stands for the class that reads ci-select.py and D4 for the one that reads build.yml.
SELECT_PY = ".github/scripts/ci-select.py"
BUILD_YML = ".github/workflows/build.yml"
input_map = make_map()
input_map["text_patterns"] = {"L3": [SELECT_PY], "D4": [BUILD_YML]}


def input_classes(files):
    r = quiet_run(files, readers=NO_READERS, selection=sel(map=input_map))
    return ("L3" in r["lite_classes"].split(","), "D4" in r["darling_classes"].split(","))


check("a product-only diff selects neither input-guard class", input_classes([SERVICE, LITE_SRC]), (False, False))
check("a diff that touches ci-select.py selects the class that reads it", input_classes([SERVICE, SELECT_PY]), (True, False))
check("a diff that touches build.yml selects the class that reads it", input_classes([SERVICE, BUILD_YML]), (False, True))
# A composite action every job runs before its build (#10384): a change of only the action file plans the full suite, draft or ready,
# else a later PR that edits it plans docs-only, builds nothing and breaks every build on dev.
ACTION = ".github/actions/setup-pinned-dotnet/action.yml"
for label, draft in (("a ready pull request", False), ("a draft", True)):
    r = quiet_run([ACTION], readers=NO_READERS, selection=sel(), draft=draft)
    check(f"keeps the whole suite: only the pinned-SDK composite action, {label}", r["areas"], "all")
check("keeps_full: a composite action under .github/actions/", cp.keeps_full(ACTION), True)
# #10543: the CI's own workflows and scripts run through the pull request's own run, so beside a quiet file they add the script
# tests, the Guard classes and the self-test leg, not every area.
for label, f in (("the CI workflow", ".github/workflows/pr.yml"), ("the release workflow", ".github/workflows/build.yml"),
                 ("a CI script", ".github/scripts/ci-plan.py")):
    r = quiet_run([Q, "tools/x.py", f], readers=NO_READERS, selection=sel())
    check(f"CI files: {label} with a quiet file is the Guard classes, the script tests and the self-test leg",
          (r["areas"], r["darling_classes"], r["script_tests"], bool(r["self_test_note"])), ("classes", "D1", "true", True))
check("keeps the whole suite: a cut-off list",
      quiet_run([Q] + [f"docs/f{i}.csv" for i in range(cp.FILES_API_CAP)], readers=NO_READERS)["areas"], "all")
check("keeps the whole suite: a base other than dev", cp.plan("pull_request", "main", "x", [], [Q], rules, cc_cat, readers_of=NO_READERS)["areas"], "all")
check("keeps the whole suite: a dev push without the map", quiet_run([Q], event="push", readers=NO_READERS)["areas"], "all")
check("keeps the whole suite: the hourly dispatch", cp.plan("workflow_dispatch", "dev", "", [], [], rules, cc_cat, readers_of=NO_READERS)["areas"], "all")
for f in ("tools/CompactionRepro/CompactionRepro.csproj", "tools/SliceRepairRepro/SliceRepairRepro.csproj"):
    check(f"keeps_full: {f} is a repro of its own, not a build input", cp.keeps_full(f), False)
check("keeps_full: a csproj elsewhere is a build input", cp.keeps_full("Lite/X.csproj"), True)
# map_select: a quiet file the map does not know selects nothing; without the quiet set it is FULL as before.
qmap = make_map()
args = dict(event="pull_request", base_ref="dev", now=NOW, max_age_days=2.0, **cs.selection_args(rules))
disc = {"darling": d_cls, "lite": l_cls}
check("map_select: an unknown non-.cs file is FULL without the quiet set", cs.map_select(qmap, [Q], [], disc, **args)["full"], True)
got = cs.map_select(qmap, [Q], [], disc, quiet={Q}, **args)
check("map_select: with the quiet set it is not FULL and the file is named as selecting nothing", (got["full"], Q in got["unknown"]), (False, True))
check("map_select: a quiet .cs file the map does not know is not FULL", cs.map_select(qmap, [TOOL_SRC], [], disc, quiet={TOOL_SRC}, **args)["full"], False)
check("map_select: an unknown .cs file outside the quiet set is FULL", cs.map_select(qmap, [TOOL_SRC], [], disc, **args)["full"], True)
check("map_select: a composite action stays FULL even when it is passed as quiet (#10384)",
      cs.map_select(qmap, [ACTION], [], disc, quiet={ACTION}, **args)["full"], True)
check("map_select: a quiet file does not hide an unknown product file", cs.map_select(qmap, [Q, SERVICE + ".new"], [], disc, quiet={Q}, **args)["full"], True)

# The command line: a pull request with a map error is FULL and the why line says why; a map file that is not at hand says so.
real_rules2 = cs.Rules
cs.Rules = lambda: rules
try:
    for extra, needle in ((["--map", "", "--map-error", "no nightly run has a test-map artifact"], "no nightly run has a test-map artifact"),
                          (["--map", os.path.join(tmp, "absent.json.gz")], "no test map was downloaded")):
        with open(os.path.join(tmp, "svc.txt"), "w", encoding="utf-8") as fh:
            fh.write(SERVICE + "\n")
        buf = io.StringIO()
        try:
            with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(io.StringIO()):
                code = cp.main(["--event", "pull_request", "--base", "dev", "--files-file", os.path.join(tmp, "svc.txt")] + extra)
        except SystemExit as exc:  # a command line that does not know --map
            code = exc.code
        lines = dict(x.split("=", 1) for x in buf.getvalue().splitlines() if "=" in x)
        check(f"main: map error {needle!r}: exit and scope", (code, lines.get("darling_scope")), (0, "full"))
        check(f"main: map error {needle!r}: the why line", needle in lines.get("why", ""), True)
finally:
    cs.Rules = real_rules2

# --- the command line writes $GITHUB_OUTPUT --------------------------------------------------------------------
files_path = os.path.join(tmp, "files.txt")
out_path = os.path.join(tmp, "out.txt")
with open(files_path, "w", encoding="utf-8") as fh:
    fh.write("README.md\n\n")
real_rules = cs.Rules
cs.Rules = lambda: rules  # the command line builds its own Rules; give it the stand-ins
try:
    with contextlib.redirect_stdout(io.StringIO()):
        code = cp.main(["--event", "pull_request", "--base", "dev", "--labels", '["bug"]',
                        "--files-file", files_path, "--github-output", out_path])
finally:
    cs.Rules = real_rules
check("main: exit code", code, 0)
with open(out_path, encoding="utf-8") as fh:
    written = dict(ln.split("=", 1) for ln in fh.read().splitlines())
check("main: output file", (written["areas"], written["run"], written["legs"]), ("docs-only", "true", "0"))

# --- CI scripts only (#7743) ------------------------------------------------------------------------------------
# A change to files under .github/scripts that no area knows runs the script tests, the build and the Guard classes of both suites,
# not every class. One of the selection or leg scripts also adds a last leg that runs the classes the map selects for a sample diff.
sc_cls = {"darling": d_cls, "lite": {**l_cls, "LG": {"Stage=Guard"}}}
sc_cat = {**cc_cat, "classes": sc_cls, "lite_weights": {**cc_cat["lite_weights"], "LG": 60}}
SCRIPT = ".github/scripts/ci-map-helper.py"          # a script that is no trigger
TRIGGER = ".github/scripts/ci-select.py"
SAMPLE = getattr(cp, "SELF_TEST_SAMPLE", "Darling/README.md")
MAXC = getattr(cp, "SELF_TEST_MAX_CLASSES", 150)


def scripts_run(files, map_=None, error="", cat=sc_cat, event="pull_request", draft=False, fetched=None):
    def lazy():
        if fetched is not None:
            fetched.append(1)
        return map_, error
    try:
        return cp.plan(event, "dev", "feature/x", [], files, rules, cat, draft=draft, self_test_map=lazy, now=NOW)
    except TypeError:  # a plan without the scripts area (dev's) has no such input: its answer is what the checks measure
        return cp.plan(event, "dev", "feature/x", [], files, rules, cat, draft=draft)


sc_map = make_map()
sc_map["text_patterns"] = {"D3": [SAMPLE], "L2": [SAMPLE]}      # the classes that read the sample document as text
r = scripts_run([SCRIPT])
check("scripts: a script is its own area, not every area", (r.get("areas", ""), r.get("darling_scope", ""), r.get("lite_scope", "")), ("classes", "classes", "classes"))
check("scripts: the Guard classes of both suites", (r.get("darling_classes", ""), r.get("lite_classes", "")), ("D1", "LG"))
check("scripts: the build runs, the script tests run", (r.get("build", ""), r.get("script_tests", "")), ("true", "true"))
check("scripts: no self-test leg for a script that decides no selection", (r.get("self_test_darling", ""), r.get("self_test_lite", ""), r.get("self_test_note", ""), r.get("legs", "")), ("", "", "", "1"))
check("scripts: the why line names the rule", "CI scripts only: script tests, build, Guard and the classes that read them." in r.get("why", ""), True)
r = scripts_run([TRIGGER], sc_map)
check("scripts: a selection script adds the self-test leg, the last one", (r.get("legs", ""), r.get("legs_json", "")), ("2", "[1,2]"))
check("scripts: the self-test classes are the map's for the sample", (r.get("self_test_darling", ""), r.get("self_test_lite", "")), ("D3", "L2"))
check("scripts: the main classes are still the Guard classes", (r.get("darling_classes", ""), r.get("lite_classes", "")), ("D1", "LG"))
check("scripts: the why line names the rule with the map-selected leg",
      "CI scripts only: script tests, build, Guard, the classes that read them, and one map-selected leg." in r.get("why", ""), True)
check("scripts: the note names the sample and the map's age", (SAMPLE in r.get("self_test_note", ""), "6.0 hours old" in r.get("self_test_note", "")), (True, True))
check("scripts: a script of the run itself is a trigger too",
      [scripts_run([".github/scripts/" + n], sc_map).get("legs", "") for n in ("ci-plan.py", "run-ci-leg.ps1", "test-map.py", "ci-map-replay.py")], ["2"] * 4)
check("scripts: a test file is no trigger", scripts_run([".github/scripts/tests/ci-plan-test.py"], sc_map).get("legs", ""), "1")
check("scripts: documentation beside the script", scripts_run(["README.md", TRIGGER], sc_map).get("areas", ""), "classes")
check("scripts: a draft gets the same plan", scripts_run([TRIGGER], sc_map, draft=True).get("self_test_darling", ""), "D3")
# #10405: the MCP read timer is a tool outside .github/scripts whose test is a Python test, so a change to it runs the script tests.
TOOL = "Darling/tools/time-mcp-reads.py"
r = scripts_run([TOOL])
check("scripts: the MCP read timer alone runs the script tests", (r.get("areas", ""), r.get("script_tests", "")), ("classes", "true"))
r = scripts_run([TOOL, ".github/scripts/tests/time-mcp-reads-test.py"])
check("scripts: the MCP read timer with its test runs the script tests", (r.get("areas", ""), r.get("script_tests", "")), ("classes", "true"))
# #10456: the seed layer's offline test sits beside it and runs on the same plans.
TOOL_SEEDS_TEST = ".github/scripts/tests/time-mcp-reads-seeds-test.py"
r = scripts_run([TOOL, TOOL_SEEDS_TEST])
check("scripts: the MCP read timer with its seed test runs the script tests", (r.get("areas", ""), r.get("script_tests", "")), ("classes", "true"))
r = scripts_run([TOOL_SEEDS_TEST])
check("scripts: the seed test alone runs the script tests", (r.get("areas", ""), r.get("script_tests", "")), ("classes", "true"))
r = scripts_run([TOOL, SERVICE])
check("scripts: the MCP read timer with a product file is that file's areas, as class lists, and runs the script tests",
      (r.get("areas", ""), r.get("darling_classes", ""), r.get("script_tests", "")), ("classes", "D1,D2,D3,D4", "true"))
fetched = []
scripts_run([SCRIPT], fetched=fetched)
scripts_run([SERVICE], fetched=fetched)
check("scripts: the map is fetched only for a self-test leg", fetched, [])
scripts_run([TRIGGER], sc_map, fetched=fetched)
check("scripts: the map is fetched for a self-test leg", fetched, [1])
# #10543: a script together with a file of another area is that file's plan plus what the script adds: the Guard classes of both
# suites (LG is the Lite one), the script tests and the self-test leg. Not every area.
r = scripts_run([TRIGGER, SERVICE], sc_map)
check("scripts: with a product file it is the product file's plan plus the Guard classes and the self-test leg",
      (r.get("areas", ""), r.get("darling_classes", ""), "LG" in r.get("lite_classes", "").split(","), r.get("script_tests", ""),
       r.get("self_test_darling", "")), ("classes", "D1,D2,D3,D4", True, "true", "D3"))
r = scripts_run([TRIGGER, "no-such-area/odd.bin"], sc_map)
check("scripts: with a path no area knows it is the Guard classes and the self-test leg",
      (r.get("areas", ""), r.get("darling_classes", ""), r.get("lite_classes", ""), r.get("self_test_darling", "")), ("classes", "D1", "LG", "D3"))
check("scripts: a CI script with a keep-full file is still every area", scripts_run([TRIGGER, "global.json"], sc_map).get("areas", ""), "all")
check("scripts: a dev push is every area", scripts_run([TRIGGER], sc_map, event="push").get("areas", ""), "all")
check("scripts: no Guard class in the catalog is every area", scripts_run([TRIGGER], sc_map, cat={**cc_cat, "classes": {"darling": {"D3": set()}, "lite": l_cls}}).get("areas"), "all")
# #10424: the script tests run whenever a CI script changed, whatever else the change touches and whatever areas the plan picks.
r = scripts_run([SCRIPT, DT + "D3Tests.cs"], sc_map)
check("script tests: a script with a test class runs them", r.get("script_tests", ""), "true")
r = scripts_run([SCRIPT, SERVICE], sc_map)
check("script tests: a script with a product file runs them", (r.get("areas", ""), r.get("script_tests", "")), ("classes", "true"))
r = scripts_run([".github/scripts/tests/ci-plan-test.py", DT + "D3Tests.cs", SERVICE], sc_map)
check("script tests: a script test with a test class and a product file runs them", r.get("script_tests", ""), "true")
r = scripts_run(["Darling/tools/time-mcp-reads.py", DT + "D3Tests.cs"], sc_map)
check("script tests: a SCRIPT_TOOL_FILES file with a test class runs them", r.get("script_tests", ""), "true")
r = scripts_run([SERVICE], sc_map)
check("script tests: a product file alone does not run them", r.get("script_tests", ""), "false")
check("script tests: a test class alone does not run them", scripts_run([DT + "D3Tests.cs"], sc_map).get("script_tests", ""), "false")
check("script tests: documentation alone does not run them", scripts_run(["README.md"], sc_map).get("script_tests", ""), "false")
r = scripts_run([SERVICE, "global.json"], sc_map)
# #10424: a pull request that plans every area without a script or workflow file does not pay leg 1 for the script tests.
check("script tests: a product file that plans every area on a pull request does not run them", (r.get("areas", ""), r.get("script_tests", "")), ("all", "false"))
# #10717: a pull request whose file list could not be fetched (ci-plan-run.sh writes one unknown/ path) plans every area, so it runs the script tests too.
for u in ("unknown/changed-files-unavailable", "unknown/changed-files-cut-off"):
    r = scripts_run([u], sc_map)
    check("script tests: a pull request with an untrusted file list (" + u + ") runs them", (r.get("areas", ""), r.get("script_tests", "")), ("all", "true"))
# #10735: the same untrusted list turns on the workflow, web JS and old PostgreSQL target checks, which otherwise look only at listed files.
for u in ("unknown/changed-files-unavailable", "unknown/changed-files-cut-off"):
    r = scripts_run([u], sc_map)
    check("untrusted file list (" + u + ") on a pull request: actionlint, check_web_js and pg_old_targets run",
          (r.get("actionlint", ""), r.get("check_web_js", ""), r.get("pg_old_targets", "")), ("true", "true", "true"))
r = scripts_run(["unknown/changed-files-unavailable"], sc_map, event="push")
check("untrusted file list on a push: actionlint and check_web_js run, pg_old_targets stays for pull requests",
      (r.get("actionlint", ""), r.get("check_web_js", ""), r.get("pg_old_targets", "")), ("true", "true", "false"))
r = scripts_run([SERVICE], sc_map)
check("a trusted list with no workflow, web JS or old target file runs none of the three",
      (r.get("actionlint", ""), r.get("check_web_js", ""), r.get("pg_old_targets", "")), ("false", "false", "false"))
r = scripts_run([SERVICE, "unknown/odd.bin"], sc_map, event="push")
check("script tests: a dev push that plans every area runs them",(r.get("areas", ""), r.get("script_tests", "")), ("all", "true"))
check("script tests: a dev push of every area runs them", scripts_run([SERVICE], event="push").get("script_tests", ""), "true")
check("script tests: the hourly full run runs them", scripts_run([], event="workflow_dispatch").get("script_tests", ""), "true")
r = scripts_run([".github/workflows/pr.yml"], sc_map)
check("script tests: a workflow file alone runs them, with the Guard classes and the self-test leg",
      (r.get("areas", ""), r.get("script_tests", ""), r.get("self_test_darling", "")), ("classes", "true", "D3"))
cp.write_leg_extras(os.path.join(tmp, "e4"), scripts_run([SCRIPT, SERVICE], sc_map))
check("script tests: a script with a product file writes script-tests.txt", os.path.exists(os.path.join(tmp, "e4", "script-tests.txt")), True)
# The self-test leg never fails for the map: the Guard classes run instead, and the note says why.
for label, kw, word in (("a missing map", {"map_": None, "error": "no nightly run has a test-map artifact"}, "no nightly run has a test-map artifact"),
                        ("a map nobody gave", {"map_": None}, "no test map was given"),
                        ("an old map", {"map_": make_map(built="2026-11-03T11:00:00Z")}, "older than 2 days"),
                        ("a broken map", {"map_": {"schema": 1, "files": 5, "classes": 7}}, "map")):
    r = scripts_run([TRIGGER], **kw)
    check(f"scripts: {label} runs the Guard classes in the last leg", (r.get("self_test_darling", ""), r.get("self_test_lite", ""), r.get("legs", "")), ("D1", "LG", "2"))
    check(f"scripts: {label}: the note says why", ("instead of a map-selected list" in r.get("self_test_note", ""), word in r.get("self_test_note", "")), (True, True))
no_hit = make_map()
no_hit["text_patterns"] = {}
check("scripts: a sample that selects no class runs the Guard classes", "selected no class" in scripts_run([TRIGGER], no_hit).get("self_test_note", ""), True)
many = make_map()
for i in range(MAXC + 1):
    many["classes"]["darling"][f"Many{i}"] = {"own": fid(DT + "D3Tests.cs"), "files": [], "seconds": 1.0}
    many["text_patterns"][f"Many{i}"] = [SAMPLE]
many_cat = {**sc_cat, "classes": {**sc_cls, "darling": {**d_cls, **{f"Many{i}": set() for i in range(MAXC + 1)}}}}
check("scripts: a sample that selects too many classes runs the Guard classes",
      f"more than {MAXC}" in scripts_run([TRIGGER], many, cat=many_cat).get("self_test_note", ""), True)
# write_leg_extras: the files run-ci-leg.ps1 reads.
if not hasattr(cp, "write_leg_extras"):
    failures.append("leg extras: ci-plan.py has no write_leg_extras")
    print("\n".join(failures))
    sys.exit(1)
extras = os.path.join(tmp, "extras")
r = scripts_run([TRIGGER], sc_map)
cp.write_leg_extras(extras, r)
with open(os.path.join(extras, "script-tests.txt"), encoding="utf-8") as fh:
    listed_tests = fh.read().splitlines()
check("leg extras: the script tests are every .py of the tests folder",
      (listed_tests == sorted(listed_tests), all(t.startswith(".github/scripts/tests/") and t.endswith(".py") for t in listed_tests),
       ".github/scripts/tests/ci-plan-test.py" in listed_tests), (True, True, True))
check("leg extras: both MCP read timer tests are listed",
      [t for t in (".github/scripts/tests/time-mcp-reads-test.py", TOOL_SEEDS_TEST) if t in listed_tests],
      [".github/scripts/tests/time-mcp-reads-test.py", TOOL_SEEDS_TEST])
with open(os.path.join(extras, "self-test-darling-classes.txt"), encoding="utf-8") as fh:
    check("leg extras: the self-test Darling list", fh.read(), "D3\n")
with open(os.path.join(extras, "self-test.txt"), encoding="utf-8") as fh:
    check("leg extras: the note", SAMPLE in fh.read(), True)
check("leg extras: the self-test Lite list", os.path.exists(os.path.join(extras, "self-test-lite-classes.txt")), True)
r = scripts_run([SCRIPT])
cp.write_leg_extras(os.path.join(tmp, "e2"), r)
check("leg extras: no self-test leg writes the script tests and no self-test file",
      (os.path.exists(os.path.join(tmp, "e2", "script-tests.txt")), os.path.exists(os.path.join(tmp, "e2", "self-test.txt"))), (True, False))
cp.write_leg_extras(os.path.join(tmp, "e3"), run([SERVICE]))
check("leg extras: an ordinary plan writes none", os.path.exists(os.path.join(tmp, "e3")), False)

# --- the WPF smoke harness restore (#8529) -----------------------------------------------------------------------
# pr.yml's plan job asks ci-select.py whether the build job restores tools/ui-smoke-wpf in locked mode. The harness is
# outside the solution and referenced by no test project, so that restore is the one a pull request has for its lock file.
if not hasattr(cs, "harness_restore") or not hasattr(cs, "restore_input"):
    failures.append("harness restore: ci-select.py has no harness_restore and restore_input")
    print("\n".join(failures))
    sys.exit(1)
HARNESS = "tools/ui-smoke-wpf/"
LITE_SOURCE = "Lite/Services/LocalDataService.cs"
SOLUTION_LOCKS = [d + "/packages.lock.json" for d in (
    "Lite", "Lite.Tests", "Darling/Darling.Tests", "Darling/PerformanceMonitor.Darling.Viewer",
    "Exporter/PerformanceMonitor.Exporter", "Exporter/PerformanceMonitor.Exporter.Tests")]


def harness(files, event="pull_request", base="dev", areas="classes"):
    return cs.harness_restore(event, base, areas, files)


for name, files in (
        ("the central package versions alone", ["Directory.Packages.props"]),
        ("the central package versions with the solution's lock files", ["Directory.Packages.props"] + SOLUTION_LOCKS),
        ("one solution lock file among sources", [LITE_SOURCE, "Lite/packages.lock.json"]),
        ("the harness lock file alone", [HARNESS + "packages.lock.json"]),
        ("a harness source file", [HARNESS + "LiteWalkTests.cs"]),
        ("the harness project file", [HARNESS + "UiSmokeWpf.csproj"]),
        ("the Lite project file", ["Lite/PerformanceMonitorLite.csproj"]),
        ("a shared library's project file", ["PerformanceMonitor.Common/PerformanceMonitor.Common.csproj"]),
        ("global.json", ["global.json"]),
        ("NuGet.Config in mixed case", ["NuGet.Config"]),
        ("Directory.Build.props", ["Directory.Build.props"]),
        ("Directory.Build.targets", ["Directory.Build.targets"]),
        ("a props file in a project folder", ["Lite/Version.props"]),
        ("a targets file in a project folder", ["Darling/Build/Publish.targets"]),
        ("the solution", ["PerformanceMonitor.sln"]),
        ("an slnx solution", ["PerformanceMonitor.slnx"]),
        ("an empty file list", []),
        ("a file list that cannot be trusted", ["unknown/over-the-cap"])):
    check(f"harness restore: {name} restores", harness(files), True)
for name, files in (
        ("a Lite source file", [LITE_SOURCE]),
        ("a test class", ["Darling/Darling.Tests/OneTests.cs"]),
        ("a docs change", ["README.md"]),
        ("a file that only names the harness folder further down its path", ["docs/" + HARNESS + "notes.md"]),
        ("a file whose name only starts like a lock file", ["Lite/packages.lock.json.orig"])):
    check(f"harness restore: {name} does not restore", harness(files), False)
check("harness restore: a plan of every area restores", harness([LITE_SOURCE], areas="all"), True)
check("harness restore: a pull request into main restores", harness([LITE_SOURCE], base="main"), True)
check("harness restore: a pull request into a release branch is planned as dev is", harness([LITE_SOURCE], base="release/3.16.0"), False)
check("harness restore: a pull request into a non-release branch restores", harness([LITE_SOURCE], base="feature/x"), True)
check("harness restore: a dispatch restores", harness([LITE_SOURCE], event="workflow_dispatch"), True)
check("harness restore: a dev push with a source file does not restore", harness([LITE_SOURCE], event="push"), False)
check("harness restore: a dev push with a restore input restores", harness(["Directory.Packages.props"], event="push"), True)
# The file kinds, one by one: the gate reads the same names and suffixes as the slow-class skip, so dropping one there for
# that rule's sake has to show up here.
for name in ("Directory.Build.props", "Directory.Build.targets", "Directory.Packages.props", "global.json", "nuget.config",
             "packages.lock.json"):
    check(f"harness restore: {name} is a restore input at the root and in a folder",
          (cs.restore_input(name), cs.restore_input("Some/Folder/" + name)), (True, True))
for suffix in (".csproj", ".props", ".targets", ".sln", ".slnx"):
    check(f"harness restore: a {suffix} file is a restore input", cs.restore_input("Some/Folder/Thing" + suffix), True)
check("harness restore: a source file under the harness folder is not itself a restore input",
      cs.restore_input(HARNESS + "LiteWalkTests.cs"), False)
# The three Directory.* names end in a listed suffix too, so restore_input answers the same with one of them gone and no
# row above can fail for it. These read the set, so each of the eleven names and suffixes has a row that fails without it.
for name in ("directory.build.props", "directory.build.targets", "directory.packages.props"):
    check(f"harness restore: {name} is listed by name", name in cs._BUILD_INPUT_NAMES, True)

# --- the real filters, three stable paths ----------------------------------------------------------------------
live = cs.Rules()
check("real filters: README.md is docs-only", cp.classify(live, "pull_request", "dev", ["README.md"])["areas"], "docs-only")
check("real filters: Darling file is the Darling suite",
      cp.classify(live, "pull_request", "dev", ["Darling/PerformanceMonitor.Darling.Service/X.cs"])["darling_scope"], "full")
check("real filters: a path the workflow marked unknown runs everything",
      cp.classify(live, "pull_request", "dev", ["unknown/odd.bin"])["areas"], "all")
check("real filters: a CI script alone is the scripts area, not every area",
      cp.classify(live, "pull_request", "dev", [".github/scripts/ci-plan.py", ".github/scripts/tests/ci-plan-test.py"], sc_cat)["areas"], "classes")
for wf in (".github/workflows/pr.yml", ".github/workflows/build.yml"):
    check(f"real filters: {wf} with a CI script is the scripts area (#10543)",
          cp.classify(live, "pull_request", "dev", [".github/scripts/ci-plan.py", wf], sc_cat).get("scripts_only"), True)
check("real filters: a workflow file alone is the scripts area (#10543)",
      cp.classify(live, "pull_request", "dev", [".github/workflows/pr.yml"], sc_cat).get("scripts_only"), True)
check("real filters: a CI script beside a Darling product file is not every area (#10543)",
      cp.classify(live, "pull_request", "dev", [".github/workflows/pr.yml", "Darling/PerformanceMonitor.Darling.Service/X.cs"], sc_cat)["areas"],
      "classes")

# --- a draft plans exactly as a ready pull request does (#10387) -------------------------------------------------------------
# Marking a pull request ready starts no run, so the run on a draft's head commit is the one a merge relies on. Every field of the
# plan is the same for the two, with the nightly map and without it. The draft flag is accepted and changes nothing.
def plan_pair(files, selection, cat=cc_cat):
    ready = cp.plan("pull_request", "dev", "feature/x", [], files, rules, cat, draft=False, selection=selection)
    draft = cp.plan("pull_request", "dev", "feature/x", [], files, rules, cat, draft=True, selection=selection)
    return draft, ready


same_cases = {
    "a product change": [SERVICE],
    "a product change and a changed test file": [SERVICE, DT + "D3Tests.cs"],
    "a Lite product change": [LITE_SRC],
    "a test-only change": [DT + "D3Tests.cs"],
    "a Lite test-only change": [LT + "L1Tests.cs"],
    "a docs-only change": ["README.md"],
    "a build input": ["global.json"],
    "a build input beside a product file": [SERVICE, "Directory.Packages.props"],
    "a project file": [SERVICE, "Darling/PerformanceMonitor.Darling.Service/X.csproj"],
}
for name, files in same_cases.items():
    for label, selection in (("with the map", sel()), ("without the map", None), ("with a missing map", {"map": None, "error": "none", "now": NOW})):
        d, rd = plan_pair(files, selection)
        check(f"draft = ready: {name}, {label}: the plan", d, rd)
        check(f"draft = ready: {name}, {label}: no draft rule in the why line", "a draft runs" in d["why"], False)

# The three outcomes that matter, spelled out so a regression names itself.
d, rd = plan_pair([SERVICE], sel())
check("draft = ready: a product change selects the map's classes and the Guard class",
      (d["areas"], d["darling_classes"], d["lite_scope"], d["full_suite"]), ("classes", "D1,D2", "none", "false"))
d, rd = plan_pair([SERVICE], None)
check("draft = ready: a product change with no map runs the Darling suite in full",
      (d["areas"], d["darling_scope"], d["darling_classes"]), ("darling", "full", ""))
d, rd = plan_pair([SERVICE, DT + "D3Tests.cs"], sel())
check("draft = ready: a product change beside a test file takes the map's classes, not the changed file's alone",
      d["darling_classes"], rd["darling_classes"])
check("draft = ready: ... and that is the map's selection", "D2" in d["darling_classes"].split(","), True)
d, rd = plan_pair([DT + "D3Tests.cs"], sel())
check("draft = ready: a test-only change runs its classes and the Guard class", (d["areas"], d["darling_classes"]), ("classes", "D3,D4,D1"))
d, rd = plan_pair(["README.md"], sel())
check("draft = ready: a docs-only change builds nothing", (d["areas"], d["build"], d["legs"]), ("docs-only", "false", "0"))
d, rd = plan_pair(["global.json"], sel())
check("draft = ready: a build input runs the full suite", (d["areas"], d["full_suite"], d["darling_scope"], d["lite_scope"]), ("all", "true", "full", "full"))
d, rd = plan_pair([SERVICE, "global.json"], sel())
check("draft = ready: a build input beside a product file runs the full suite", (d["areas"], d["full_suite"]), ("all", "true"))
# The command line takes --draft and ignores it: the two runs write the same outputs.
cli_dir = tempfile.mkdtemp()
cli_files = os.path.join(cli_dir, "files.txt")
with open(cli_files, "w", encoding="utf-8") as fh:
    fh.write("global.json\n")
cli_out = {}
for flag in ("true", "false"):
    out_path = os.path.join(cli_dir, f"out-{flag}.txt")
    with contextlib.redirect_stdout(io.StringIO()):
        cp.main(["--event", "pull_request", "--base", "dev", "--draft", flag, "--files-file", cli_files, "--github-output", out_path,
                 "--map", "", "--map-error", "no map in this test"])
    with open(out_path, encoding="utf-8") as fh:
        cli_out[flag] = fh.read()
check("draft = ready: the command line's --draft changes no output", cli_out["true"], cli_out["false"])
check("draft = ready: the command line plans a build input as the full suite", "full_suite=true" in cli_out["true"], True)

# --- decide_only: the build jobs' early check (#10053) ---------------------------------------------------------------------------
# The build jobs start with the plan job and ask only run and build, with no catalog and no map. Both must be the plan's own
# answers on every change, except documentation plus a file no area knows: decide_only builds that, the plan may not.
NO_MAP = {"map": None, "error": "", "now": None, "shared_diff": None, "named": None}
UNKNOWN = "decide-only-fixture/unknown-file.dat"
decide_cases = {
    "docs only": (["README.md", "docs/guide.md"], {}),
    "a Darling file": (["Darling/PerformanceMonitor.Darling.Service/X.cs"], {}),
    "a Lite file": (["Lite/Services/X.cs"], {}),
    "a workflow": ([".github/workflows/pr.yml"], {}),
    "a CI script": ([".github/scripts/ci-plan.py"], {}),
    "docs and a Darling file": (["README.md", "Darling/PerformanceMonitor.Darling.Service/X.cs"], {}),
    "no files": ([], {}),
    "a file list that cannot be trusted": (["unknown/changed-files-unavailable"], {}),
    "docs, a draft": (["README.md"], {"draft": True}),
    "a product file, a draft": (["Lite/Services/X.cs"], {"draft": True}),
    "docs, base main": (["README.md"], {"base": "main"}),
    "docs, a merge-train label": (["README.md"], {"labels": ["merge-train"]}),
    "docs, a train branch": (["README.md"], {"head": "train/1"}),
    "docs, a dev push": (["README.md"], {"event": "push"}),
    "a product file, a dev push": (["Lite/Services/X.cs"], {"event": "push"}),
    "the hourly dispatch": ([], {"event": "workflow_dispatch"}),
}
for name, (files, kw) in decide_cases.items():
    event = kw.get("event", "pull_request")
    shared = dict(draft=kw.get("draft", False), selection=NO_MAP if event == "push" else None)
    args = (event, kw.get("base", "dev"), kw.get("head", "feature/x"), list(kw.get("labels", [])), files, live, sc_cat)
    full = cp.plan(*args, **shared)
    quick = cp.plan(*args, **shared, decide_only=True)
    check(f"decide_only: {name}: run", quick["run"], full["run"])
    check(f"decide_only: {name}: build", quick["build"], full["build"])
check("decide_only: docs alone builds nothing", cp.plan("pull_request", "dev", "feature/x", [], ["README.md"], live, sc_cat, decide_only=True)["build"], "false")
blocked = cp.plan("pull_request", "dev", "feature/x", ["merge-train"], ["README.md"], live, sc_cat, decide_only=True)
check("decide_only: a train-blocked run neither runs nor builds", (blocked["run"], blocked["build"]), ("false", "false"))
odd = cp.plan("pull_request", "dev", "feature/x", [], ["README.md", UNKNOWN], live, sc_cat, decide_only=True)
check("decide_only: documentation plus a file no area knows builds (the plan may not)", odd["build"], "true")

# #10400: the CI quarantine decision the plan makes for a run. A pull request leaves a live entry out unless its own selection
# reaches the test; a dev run (a push or the hourly full run on dev) honors it; any other run ignores the file; every honored
# entry is listed in the summary lines.
import datetime as _dt
_now = _dt.datetime(2026, 12, 4, 12, 0, tzinfo=_dt.timezone.utc)
_q_test = "Lite.Tests.OwnTests.Runs"
with tempfile.TemporaryDirectory() as _qd:
    _qtext = f"{_q_test} | 1 | 2026-12-04T10:00:00Z | #5999\nLite.Tests.OldTests.Runs | 1 | 2026-11-30T10:00:00Z | #5998\nnot an entry\n"
    _unrelated = {"sel": {"full": False, "why": {"lite": {"OtherTests": "covers a changed file"}}}}
    _reached = {"sel": {"full": False, "why": {"lite": {"OwnTests": "own file changed"}}}}
    _pr, _lines = cp.quarantine_for_run("pull_request", False, _qtext, _unrelated, _now)
    check("quarantine plan: a pull request honors the live entry and leaves the test out", json.loads(_pr)["mode"], "pull_request")
    check("quarantine plan: the honored test", [h["name"] for h in json.loads(_pr)["honored"]], [_q_test])
    check("quarantine plan: the summary names the honored entry", any(_q_test in l and "#5999" in l for l in _lines), True)
    check("quarantine plan: the summary names the expired and malformed lines", sum(1 for l in _lines if "not honored" in l), 2)
    check("quarantine plan: a pull request that reaches the test runs it", cp.quarantine_for_run("pull_request", False, _qtext, _reached, _now)[0], "")
    check("quarantine plan: a pull request with no selection runs it", cp.quarantine_for_run("pull_request", False, _qtext, None, _now)[0], "")
    # #10554: a test the pull request reaches only through a changed shared const or enum runs, whichever of the two reasons reaches it.
    _shared_sel = cs.map_select(make_map(), [SHARED], [], cc_cat["classes"], max_age_days=None, shared_diff=shared_const, compiled=readers_10543)
    for _cls, _reason in (("D4", "names a changed shared const or enum"),
                          ("D3", "covers a file a changed shared const or enum is compiled into")):
        _qt = f"Darling.Tests.{_cls}.Runs | 1 | 2026-12-04T10:00:00Z | #6001\n"
        check(f"quarantine plan: {_cls} is selected for '{_reason}'", _shared_sel["why"]["darling"].get(_cls), _reason)
        check(f"quarantine plan: a pull request that reaches {_cls} only through '{_reason}' runs it",
              cp.quarantine_for_run("pull_request", False, _qt, {"sel": _shared_sel}, _now)[0], "")
    # #10590: a Stage=Guard class and a Gate=Env class that a changed shared const reaches (the compiled readers name them) stays
    # reached for the quarantine whatever the display `why` says: the guard stage and the environment gate used to take the reason
    # first, and with the guard stage run on its own the display reads "run in the guard stage".
    _gate_cls = {**cc_cat["classes"], "darling": {**cc_cat["classes"]["darling"], "D4": {"Gate=Env"}}}
    _gate_readers = {"named": {"darling": {"D1", "D4"}}, "files": []}
    for _sep in (True, False):
        _gate_sel = cs.map_select(make_map(), [SHARED], [], _gate_cls, max_age_days=None, shared_diff=shared_const,
                                  compiled=_gate_readers, guard_stage_separate=_sep)
        for _cls in ("D1", "D4"):
            _qt = f"Darling.Tests.{_cls}.Runs | 1 | 2026-12-04T10:00:00Z | #6002\n"
            check(f"quarantine plan: a pull request that reaches {_cls} through a changed shared const runs it (guard stage separate {_sep}, #10590)",
                  cp.quarantine_for_run("pull_request", False, _qt, {"sel": _gate_sel}, _now)[0], "")
    # The same two classes with no change that reaches them are still left out of the run, as before.
    _gate_far = cs.map_select(make_map(), [LITE_SRC], [], _gate_cls, max_age_days=None, guard_stage_separate=True)
    for _cls in ("D1", "D4"):
        _qt = f"Darling.Tests.{_cls}.Runs | 1 | 2026-12-04T10:00:00Z | #6002\n"
        check(f"quarantine plan: a pull request that does not reach {_cls} still leaves it out (#10590)",
              [h["name"] for h in json.loads(cp.quarantine_for_run("pull_request", False, _qt, {"sel": _gate_far}, _now)[0])["honored"]],
              [f"Darling.Tests.{_cls}.Runs"])
    # #10590 (outside comment): a class the map's text rule reads as "reads the tree" is selected for that reason first, and the
    # changed shared const that also reaches it used to be dropped from `reach`, so its quarantined test was still left out.
    _tree_map = make_map()
    _tree_map["text_patterns"] = {"D3": "tree", "D4": "tree"}
    _tree_sel = cs.map_select(_tree_map, [SHARED], [], cc_cat["classes"], max_age_days=None, shared_diff=shared_const, compiled=readers_10543)
    check("quarantine plan: a tree-reading class keeps 'reads the tree' as its display reason (#10590)",
          (_tree_sel["why"]["darling"].get("D3"), _tree_sel["why"]["darling"].get("D4")), ("reads the tree", "reads the tree"))
    for _cls, _reason in (("D4", "names a changed shared const or enum"), ("D3", "covers a file a changed shared const or enum is compiled into")):
        _qt = f"Darling.Tests.{_cls}.Runs | 1 | 2026-12-04T10:00:00Z | #6003\n"
        check(f"quarantine plan: {_cls} reads the tree and '{_reason}' reaches it, so reach says so (#10590)",
              _tree_sel["reach"]["darling"].get(_cls), _reason)
        check(f"quarantine plan: a pull request that reaches the tree-reading {_cls} runs its quarantined test (#10590)",
              cp.quarantine_for_run("pull_request", False, _qt, {"sel": _tree_sel}, _now)[0], "")
    # A reached class of one suite does not refuse a same-named quarantined test of the other suite.
    _scoped = {"sel": {"full": False, "why": {"lite": {"OwnTests": "run in the guard stage"}}, "reach": {"lite": {"OwnTests": "own file changed"}}}}
    check("quarantine plan: a reached Lite class does not refuse a same-named Darling test (#10590)",
          [h["name"] for h in json.loads(_dec)["honored"]] if (_dec := cp.quarantine_for_run("pull_request", False, "Darling.Tests.OwnTests.Runs | 1 | 2026-12-04T10:00:00Z | #6004\n", _scoped, _now)[0]) else [],
          ["Darling.Tests.OwnTests.Runs"])
    check("quarantine plan: a reached Lite class still runs its own quarantined test (#10590)",
          cp.quarantine_for_run("pull_request", False, "Lite.Tests.OwnTests.Runs | 1 | 2026-12-04T10:00:00Z | #6004\n", _scoped, _now)[0], "")
    # #13669: the test projects hold more than one root namespace, and a name of each belongs to its suite.
    for _root, _suite in (("PerformanceMonitorLite.Tests", "lite"), ("PerformanceMonitor.Darling.Tests", "darling")):
        _line = " | 1 | 2026-12-04T10:00:00Z | #6005\n"
        _dec = cp.quarantine_for_run("pull_request", False, f"{_root}.OwnTests.Runs{_line}", {"sel": {"full": False, "why": {}}}, _now)[0]
        check(f"quarantine plan: a {_root} test is honored for {_suite} (#13669)",
              [(h["name"], h["suite"]) for h in json.loads(_dec or '{"honored": []}')["honored"]], [(f"{_root}.OwnTests.Runs", _suite)])
        check(f"quarantine plan: a {_root} class with no method is not honored (#13669)",
              cp.quarantine_for_run("pull_request", False, f"{_root}.OwnTests{_line}", {"sel": {"full": False, "why": {}}}, _now)[0], "")
    for _event in ("push", "workflow_dispatch"):
        _dev = cp.quarantine_for_run(_event, True, _qtext, None, _now)[0]
        check(f"quarantine plan: a {_event} on dev honors the entry in dev mode", (json.loads(_dev)["mode"], len(json.loads(_dev)["honored"])), ("dev", 1))
    check("quarantine plan: a run on another branch ignores the file", cp.quarantine_for_run("workflow_dispatch", False, _qtext, None, _now), ("", []))
    check("quarantine plan: an unreadable list honors nothing", cp.quarantine_for_run("push", True, cp.quarantine_list_text("push", os.path.join(_qd, "none.txt")), None, _now), ("", []))

    # A list that is not UTF-8 is an unreadable list, not a crash of the plan job.
    _bad = os.path.join(_qd, "bad.txt")
    with open(_bad, "wb") as _fh:
        _fh.write(b"Lite.Tests.A.B | 1 | 2026-12-04T10:00:00Z | #5\xff\xfe\n")
    check("quarantine plan: a list that is not UTF-8 honors nothing", cp.quarantine_list_text("push", _bad), None)

    # A pull request reads the list from its base (HEAD^1 of the merge commit), so a line it adds takes no effect on its own run.
    import subprocess as _sp
    _repo = os.path.join(_qd, "repo")
    os.makedirs(os.path.join(_repo, ".github"))
    _list = os.path.join(_repo, ".github", "ci-quarantine.txt")

    def _git(*a):
        _sp.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false", *a], cwd=_repo, check=True, capture_output=True)

    _git("init", "-q")
    with open(_list, "w", encoding="utf-8", newline="\n") as _fh:
        _fh.write("# empty\n")
    _git("add", ".")
    _git("commit", "-q", "-m", "base")
    with open(_list, "w", encoding="utf-8", newline="\n") as _fh:
        _fh.write("# empty\n" + _qtext)
    _git("commit", "-q", "-am", "the pull request adds a line")
    _own = cp.quarantine_list_text("pull_request", ".github/ci-quarantine.txt", _repo)
    check("quarantine plan: a pull request reads the list from its base, without its own added line", (_own or "").strip(), "# empty")
    check("quarantine plan: a pull request whose base list is missing honors nothing",
          cp.quarantine_list_text("pull_request", ".github/ci-quarantine.txt", _qd), None)
    check("quarantine plan: a dev push reads the checked-out list, with the line",
          _q_test in (cp.quarantine_list_text("push", ".github/ci-quarantine.txt", _repo) or ""), True)
    check("quarantine plan: the base's list leaves nothing honored for the pull request",
          cp.quarantine_for_run("pull_request", False, _own, _unrelated, _now)[0], "")

# --- misses a code check found in the narrowing of #10543 --------------------------------------------------------------------------
# A workflow changed alone still runs the classes that read it (the scripts-only plan used to hold the Guard classes alone).
PR_YML, BUILD_YML = ".github/workflows/pr.yml", ".github/workflows/build.yml"
WF_READERS = {PR_YML: {"darling": ["D3"], "lite": ["L2"]}, BUILD_YML: {"darling": ["D3", "D4"], "lite": []}}


def readers_of_workflows(files):
    out = {"darling": [], "lite": []}
    for f in files:
        for suite, names in WF_READERS.get(f, {}).items():
            out[suite] += [n for n in names if n not in out[suite]]
    return out


def ci_only_plan(files, event="pull_request", cat=sc_cat, readers=readers_of_workflows):
    return cp.plan(event, "dev", "feature/x", [], files, rules, cat, selection=None if event == "pull_request" else sel(),
                   self_test_map=lambda: (sc_map, ""), now=NOW, readers_of=readers)


r = ci_only_plan([PR_YML])
check("misses: pr.yml alone runs the classes that read it, with the Guard classes",
      (r["areas"], r["darling_classes"], r["lite_classes"], r["script_tests"]), ("classes", "D1,D3", "LG,L2", "true"))
r = ci_only_plan([BUILD_YML, "README.md"])
check("misses: build.yml with documentation runs the classes that read it, with the Guard classes",
      (r["areas"], r["darling_classes"], r["lite_classes"]), ("classes", "D1,D3,D4", "LG"))
r = ci_only_plan([".github/scripts/ci-map-helper.py"], readers=NO_READERS)
check("misses: a script nothing reads is still the Guard classes", (r["darling_classes"], r["lite_classes"]), ("D1", "LG"))

# pr.yml defines the plan's non-leg jobs, so a change to it runs the exporter and restores the WPF harness: an edit to a job is
# exercised by its own run, whatever classes the plan narrows to.
check("misses: a change to pr.yml runs the exporter job",
      getattr(cs, "exporter_run", lambda *a: None)("pull_request", "dev", "classes", [PR_YML]), True)
check("misses: a change to pr.yml restores the WPF harness", cs.harness_restore("pull_request", "dev", "classes", [PR_YML]), True)
check("misses: a Lite file leaves the exporter job and the harness restore off",
      (getattr(cs, "exporter_run", lambda *a: None)("pull_request", "dev", "classes", [LITE_SRC]),
       cs.harness_restore("pull_request", "dev", "classes", [LITE_SRC])), (False, False))
check("misses: a change to build.yml keeps the exporter job on (a root file)",
      getattr(cs, "exporter_run", lambda *a: None)("pull_request", "dev", "classes", [BUILD_YML]), True)

# #10785: a dev push with a workflow or a plan script still plans every area (and the script tests), but plans no leg and sets no `CI full
# suite`, so the next hourly run is the first full suite on that tip.
for f in (PR_YML, BUILD_YML, ".github/scripts/ci-plan.py"):
    r = ci_only_plan([f], event="push")
    check(f"misses: a dev push of {f} plans no legs and no full suite", (r["areas"], r["legs"], r["legs_json"], r["full_suite"], r["script_tests"]), ("all", "0", "[]", "false", "true"))
    check(f"misses: a dev push of {f} plans no self-test leg", (r["self_test_darling"], r["self_test_lite"]), ("", ""))
r = ci_only_plan([".github/scripts/ci-map-helper.py"], event="push")
check("misses: a dev push of a script that decides no selection still takes the scripts rule", (r["areas"], r["full_suite"]), ("classes", "false"))
r = ci_only_plan([PR_YML])
check("misses: a pull request of pr.yml is not the full suite", r["full_suite"], "false")

# The self-test leg counts in MAX_LEGS: a CI file beside a product file in a suite of many classes plans 16 legs, not 17.
big_guard = {**big, "classes": {"darling": classes([f"B{i}" for i in range(100)], guard={"B0"}), "lite": {}}}
r = cp.plan("pull_request", "dev", "feature/x", [], [PR_YML, SERVICE], rules, big_guard, selection=None,
            self_test_map=lambda: (None, "none"), readers_of=NO_READERS)
check("misses: the self-test leg stays inside MAX_LEGS", (int(r["legs"]) <= cp.MAX_LEGS, r["legs"], r["self_test_note"] != ""), (True, str(cp.MAX_LEGS), True))

# Readers of a changed const: a git repository with a shared const (and one derived from it), a private const an enum reads, a
# const a tool's [Description] reads, and test classes that name each. build_selection reads the change as CI does (a dev push).
MISS_SHARED = "PerformanceMonitor.Common/Shared.cs"
MISS_HELPERS = "PerformanceMonitor.Common/Mcp/McpHelpers.cs"
MISS_TOOL = "Darling/PerformanceMonitor.Darling.Service/Mcp/ToolsA.cs"
MISS_USES = "Darling/PerformanceMonitor.Darling.Service/Uses.cs"
MISS_HELPER_FILE = "Darling/Darling.Tests/LimitHelper.cs"
MISS_FACT = "using Xunit;\npublic class %s\n{\n    [Fact]\n    public void Runs() { var x = %s; }\n}\n"


def miss_sources(v):
    return {
        MISS_SHARED: ("namespace C;\npublic static class Shared\n{\n    public const int Limit = %d;\n    public const int LimitHalf = Limit / 2;\n"
                      "    private const int Mask = %d;\n    public enum Kind { A = Mask }\n}\n" % (v, v)),
        MISS_HELPERS: 'namespace C;\npublic static class McpHelpers\n{\n    public const string AsOfDescription = "v%d";\n}\n' % v,
        MISS_TOOL: ("[McpServerToolType]\npublic static class ToolsA\n{\n    [McpServerTool, Description(McpHelpers.AsOfDescription)]\n"
                    "    public static string Read() => \"x\";\n}\n"),
        MISS_USES: "public static class Uses { public static int V = Shared.LimitHalf; }\n",
        MISS_HELPER_FILE: "public sealed class LimitHelper { public int V = Shared.LimitHalf; }\n",
        "Darling/Darling.Tests/LimitHalfTests.cs": MISS_FACT % ("LimitHalfTests", "Shared.LimitHalf"),
        "Darling/Darling.Tests/HelperUserTests.cs": MISS_FACT % ("HelperUserTests", "new LimitHelper()"),
        "Darling/Darling.Tests/KindTests.cs": MISS_FACT % ("KindTests", "Shared.Kind.A"),
        "Darling/Darling.Tests/McpToolGuideTests.cs": MISS_FACT % ("McpToolGuideTests", "1"),
        "Darling/Darling.Tests/McpToolsListBudgetTests.cs": MISS_FACT % ("McpToolsListBudgetTests", "1"),
        "Darling/Darling.Tests/McpToolGuideHeadsFooTests.cs": MISS_FACT % ("McpToolGuideHeadsFooTests", "1"),
        "Darling/Darling.Tests/OtherTests.cs": MISS_FACT % ("OtherTests", "1"),
        "Darling/Darling.Tests/D2Tests.cs": MISS_FACT % ("D2", "new LimitHelper()"),
        "Darling/Darling.Tests/D4Tests.cs": MISS_FACT % ("D4", "Shared.LimitHalf"),
    }


def miss_write(root, v):
    for rel, text in miss_sources(v).items():
        os.makedirs(os.path.dirname(os.path.join(root, rel)), exist_ok=True)
        with open(os.path.join(root, rel), "w", encoding="utf-8", newline="\n") as fh:
            fh.write(text)


import subprocess as _sp


def miss_git(root, *a):
    return _sp.run(["git", "-C", root, "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false", *a],
                   capture_output=True, text=True, check=True).stdout.strip()


with tempfile.TemporaryDirectory() as miss_root, tempfile.TemporaryDirectory() as miss_dir:
    miss_git(miss_root, "init", "-q")
    miss_write(miss_root, 1)
    miss_git(miss_root, "add", ".")
    miss_git(miss_root, "commit", "-q", "-m", "one")
    miss_write(miss_root, 2)
    miss_git(miss_root, "add", ".")
    miss_git(miss_root, "commit", "-q", "-m", "two")
    miss_map = os.path.join(miss_dir, "map.json")
    with open(miss_map, "w", encoding="utf-8") as fh:
        json.dump(make_map(), fh)
    got = cp.build_selection(miss_map, "", miss_root, "push", [MISS_SHARED, MISS_HELPERS])
    check("misses: the selection is read", got["error"], "")
    check("misses: a changed MCP description const selects the description classes through the tool files that name it",
          {"McpToolGuideHeadsFooTests", "McpToolGuideTests", "McpToolsListBudgetTests"} <= set((got["named"] or {}).get("darling", ())), True)
    comp = got["compiled"] or {"named": {}, "files": []}
    check("misses: a const derived from the changed one, and a private const an enum reads, are followed to their readers",
          sorted(comp["named"].get("darling", ())), ["D2", "D4", "HelperUserTests", "KindTests", "LimitHalfTests", "LimitHelper"])
    check("misses: the product files that name a derived const are covered, and a test helper file that names one is kept",
          (MISS_USES in comp["files"], MISS_HELPER_FILE in comp["files"], MISS_TOOL in comp["files"]), (True, True, True))
    check("misses: a test file that holds a test is not a covered file", "Darling/Darling.Tests/LimitHalfTests.cs" in comp["files"], False)

    # The replay passes the readers as the plan does, so a const change is narrowed there too, not FULL.
    rspec = importlib.util.spec_from_file_location("mr_plan_test", os.path.join(here, "..", "ci-map-replay.py"))
    mr = importlib.util.module_from_spec(rspec)
    sys.modules["mr_plan_test"] = mr
    rspec.loader.exec_module(mr)
    old_root = mr.ROOT
    mr.ROOT = miss_root
    try:
        rp = mr.Replay.__new__(mr.Replay)
        rp.map, rp.tree_root = make_map(), miss_root
        rp.found, rp.index, rp.extra = cc_cat["classes"], cs.test_file_index(miss_root), cs.selection_args(cs.Rules())
        miss_head = miss_git(miss_root, "rev-parse", "HEAD")
        rsel = rp.select([MISS_SHARED], miss_head, base_sha=miss_head + "^")
        check("misses: the replay narrows a shared const change by its readers", (rsel["full"], {"D2", "D4"} <= set(rsel["selected"].get("darling", ()))),
              (False, True))
    finally:
        mr.ROOT = old_root

# #10625: a nested class is keyed Outer+Inner in the weights table and named Inner by scan_classes, so load_weights keys it by
# Inner and suite_minutes counts its own weight, not the fill weight.
_wf = os.path.join(tmp, "nested-weights.json")
with open(_wf, "w", encoding="utf-8") as _fh:
    json.dump({"classes": {"Darling.Tests.Outer": 6.0, "Darling.Tests.Outer+Inner": 600.0, "Plain": 6.0}}, _fh)
_nested = cp.load_weights(_wf)
check("load_weights: a nested class is keyed by its own name", sorted(_nested), ["Inner", "Outer", "Plain"])
check("suite_minutes: a nested class counts its table weight", cp.suite_minutes(["Inner"], _nested, 0.0), 10.0)

# #11437: a change that only adds a migration rung runs the fixed rung classes, not the map's edges of the three store files.
# End to end through git: build_selection() reads the rung check from a real two-commit repo, and the plan is the one the run would make.
RUNG_MIG, RUNG_VER = cs.RUNG_MIGRATIONS, cs.RUNG_VERSION
_rung_ladder = ("namespace X;\npublic static class PgMigrations\n{\n    public static IReadOnlyList<Migration> Scripts { get; } = new[]\n    {\n"
                '        new Migration(1, "one", V1Sql),\n        new Migration(354, "grant", V354Sql),\n%s    };\n\n'
                '    private static string Helper() { return "%s"; }\n}\n')
_rung_entry = '        new Migration(355, "n", V355Sql),\n'


def _rung_version(n):
    return "namespace X;\npublic static class StorageVersion\n{\n    public const int SchemaVersion = %d;\n}\n" % n


def rung_selection(head_files):
    """Two commits in a temp repo: the base ladder at V354, and `head_files` ({path: text}) on top. The selection is built from the
    second, with the stand-in map and the clock of the other map checks."""
    with tempfile.TemporaryDirectory() as rroot:
        def rgit(*args):
            return subprocess.run(["git", "-C", rroot, *args], capture_output=True, text=True, check=True).stdout

        def rput(rel, text):
            os.makedirs(os.path.dirname(os.path.join(rroot, rel)), exist_ok=True)
            with open(os.path.join(rroot, rel), "w", encoding="utf-8", newline="") as fh:
                fh.write(text)
        rput(RUNG_MIG, _rung_ladder % ("", "a"))
        rput(RUNG_VER, _rung_version(354))
        rput(SERVICE, "class X { int a = 1; }\n")
        rput(DT + "D4Tests.cs", "public class D4\n{\n    [Fact]\n    public void T() { var v = StorageVersion.SchemaVersion; }\n}\n")
        rgit("init", "-q")
        rgit("add", "-A")
        rgit("-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-q", "-m", "base")
        for rel, text in head_files.items():
            rput(rel, text)
        rgit("add", "-A")
        rgit("-c", "user.email=t@example.com", "-c", "user.name=t", "commit", "-q", "-m", "head")
        files = [ln for ln in rgit("diff", "--name-only", "--no-renames", "HEAD^1", "HEAD").split("\n") if ln.strip()]
        mpath = os.path.join(rroot, "test-map.json")
        with open(mpath, "w", encoding="utf-8") as fh:
            json.dump(make_map(), fh)
        built = cp.build_selection(mpath, "", root=rroot, event="push", files=files)
        built["now"] = NOW
        return files, built, ready_run(files, selection=built)


_rung_pair = {RUNG_MIG: _rung_ladder % (_rung_entry, "a"), RUNG_VER: _rung_version(355)}
files, built, r = rung_selection(_rung_pair)
check("rung: a change that only adds a rung passes the check", (sorted(files), built.get("rung", {}).get("versions"), built.get("rung_reason")),
      (sorted([RUNG_MIG, RUNG_VER]), [355], None))
check("rung: it runs the Guard class and the rung classes, not every class", (r.get("darling_scope"), r.get("darling_classes")), ("classes", "D1,D4"))
check("rung: the why line says the rung rule applied", "migration rung rule applied" in r.get("why", ""), True)
files, built, r = rung_selection({**_rung_pair, SERVICE: "class X { int a = 2; }\n"})
check("rung: with another file, the check still passes", built.get("rung", {}).get("versions"), [355])
check("rung: with another file, the other file's class joins the rung classes", r.get("darling_classes"), "D1,D2,D4")
files, built, r = rung_selection({RUNG_MIG: _rung_ladder % (_rung_entry, "b"), RUNG_VER: _rung_version(355)})
check("rung: an edit of a helper beside the new rung fails the check", ("rung" in built, bool(built.get("rung_reason"))), (False, True))
check("rung: an edit beside the rung keeps today's plan, which names no rung rule", "migration rung rule" in r.get("why", ""), False)

# --- comment-only files (#13084, rule 13) ----------------------------------------------------------------------------------------
def cchange(path, old, new):
    return cp.comment_change(path, old if isinstance(old, bytes) else old.encode(), new if isinstance(new, bytes) else new.encode())


CS_BASE = 'class X\n{\n    // old\n    string u = "https://a/b"; /* one */\n    char c = \'a\';\n#pragma warning disable CS1 // why\n    int n = 1;\n}\n'
for label, path, old, new, want in (
        ("a .cs line, block and doc comment", "a.cs", CS_BASE, CS_BASE.replace("// old", "/// new\n    // two").replace("/* one */", "").replace("// why", "// because"), ""),
        ("a changed string", "a.cs", CS_BASE, CS_BASE.replace("a/b", "a/c"), "literal"),
        ("a string that holds // is no comment", "a.cs", 'var a = "x // y";', 'var a = "x // z";', "literal"),
        ("a changed char literal", "a.cs", CS_BASE, CS_BASE.replace("'a'", "'b'"), "literal"),
        ("a string that becomes verbatim", "a.cs", 'var a = "x\\n";', 'var a = @"x\\n";', "code"),
        ("a slash char literal is no comment start", "a.cs", "var a = '/'; int b = 1;", "var a = '/'; int b = 2;", "code"),
        ("an interpolation hole", "a.cs", 'var a = $"{b:N1}";', 'var a = $"{b:N2}";', "literal"),
        ("changed code", "a.cs", CS_BASE, CS_BASE.replace("n = 1", "n = 2"), "code"),
        ("a changed #pragma", "a.cs", CS_BASE, CS_BASE.replace("CS1", "CS2"), "code"),
        ("code joined to a directive line", "a.cs", "#pragma warning disable CS1\nA\n", "#pragma warning disable CS1 A\n", "code"),
        ("code put in a comment", "a.cs", "a();\nb();\n", "a();\n// b();\n", "code"),
        ("a comment that spans a directive", "a.cs", "#if X\n/*\n#endif\nint a = 1;\n/* */", "#if X\n/*\n#endif\nint a = 2;\n/* */", "unreadable"),
        ("bytes that are not UTF-8", "a.cs", b"// \xff\n", b"// \xfe\n", "unreadable"),
        ("a .json comment", "a.json", '{ // a\n "u": "https://x" /* b */ }', '{ "u": "https://x" // c\n }', ""),
        ("a .json comment after a last comma", "a.json", '{"u": [1, 2,], // a\n}', '{"u": [1, 2,], // b\n}', ""),
        ("a .json string that holds a last comma", "a.json", '{"u": "a,]"}', '{"u": "a ]"}', "code"),
        ("a .json comma with no value", "a.json", '{"u": []}', '{"u": [,]}', "unreadable"),
        ("a .json value that holds //", "a.json", '{"u": "https://x"}', '{"u": "https://y"}', "code"),
        ("a .json true that becomes 1", "a.json", '{"u": true}', '{"u": 1}', "code"),
        ("a .json file that does not parse", "a.json", '{"u": }', '{"u": } // c', "unreadable"),
        ("a .xaml comment", "a.xaml", '<A>\n  <!-- a <B/> -->\n  <C T="x  y"/>\n</A>', '<A>\n  <!-- b -->\n  <C T="x  y"/>\n</A>', ""),
        ("a .xaml attribute", "a.xaml", '<C T="x  y"/>', '<C T="x y"/>', "literal"),
        ("a .xaml comment mark in CDATA", "a.xaml", "<A><![CDATA[<!-- a -->]]></A>", "<A><![CDATA[<!-- b -->]]></A>", "literal"),
        ("a .xaml element put in a comment", "a.xaml", "<A><B/></A>", "<A><!--<B/>--></A>", "code")):
    check(f"comment only: {label}", cchange(path, old, new), want)

# From git: which files of a change count. Only product files that both sides have, with the same content without comments.
SVC = "Darling/PerformanceMonitor.Darling.Service/"
with tempfile.TemporaryDirectory() as croot:
    def cgit(*args):
        return subprocess.run(["git", "-C", croot, "-c", "user.email=t@example.com", "-c", "user.name=t", "-c", "core.autocrlf=false", *args],
                              capture_output=True, text=True, check=True).stdout

    def cput(rel, text):
        os.makedirs(os.path.dirname(os.path.join(croot, rel)), exist_ok=True)
        with open(os.path.join(croot, rel), "w", encoding="utf-8", newline="") as fh:
            fh.write(text)
    both = [SVC + "Said.cs", SVC + "Said.json", LITE_SRC, "PerformanceMonitor.Common/Said.cs"]
    cother = [SVC + "Code.cs", SVC + "Gone.cs", DT + "D3Tests.cs", "Darling/Darling.Tests/ScratchPostgres.cs"]
    const_line = "class K\n{\n    public const int SaidWidth = 1; // %s\n}\n"
    for rel in both + cother:
        cput(rel, "{} // a\n" if rel.endswith(".json") else const_line % "a")
    cgit("init", "-q")
    cgit("add", "-A")
    cgit("commit", "-q", "-m", "base")
    for rel in both + cother:
        cput(rel, "{} // b\n" if rel.endswith(".json") else const_line % "b")
    cput(SVC + "Code.cs", const_line.replace("1;", "2;") % "b")
    cput(SVC + "New.cs", "// only a comment\n")
    os.remove(os.path.join(croot, SVC + "Gone.cs"))
    cgit("add", "-A")
    cgit("commit", "-q", "-m", "head")
    cfiles = cgit("diff", "--name-only", "--no-renames", "HEAD^1", "HEAD").split()
    said = cp.comment_only_files(rules, "push", cfiles, croot)
    check("comment only: of a real change, not the new, deleted, code, test or keep-full file", sorted(said), sorted(both))
    check("comment only: a checkout that is not a merge commit leaves the rule off for a pull request",
          cp.comment_only_files(rules, "pull_request", cfiles, croot), frozenset())
    check("comment only: a file list that cannot be trusted leaves the rule off",
          cp.comment_only_files(rules, "push", cfiles + ["unknown/forced"], croot), frozenset())
    cmap = os.path.join(croot, "test-map.json")
    with open(cmap, "w", encoding="utf-8") as fh:
        json.dump(make_map(), fh)
    built = cp.build_selection(cmap, "", root=croot, event="push", files=cfiles, comment_only=said)
    check("comment only: the diff the scans read holds no comment-only file and still holds the others",
          ([f for f in said if f in built["shared_diff"]], SVC + "Code.cs" in built["shared_diff"]), ([], True))
    plain = cp.build_selection(cmap, "", root=croot, event="push", files=cfiles)
    check("comment only: ... which it holds when the rule is off", "PerformanceMonitor.Common/Said.cs" in plain["shared_diff"], True)

# The plan. D1 is the Guard class, D2 the class the map picks for SERVICE, D3 the class that names the file.
SAID = frozenset([SERVICE])
r = quiet_run([SERVICE], selection=sel(), comment_only=SAID)
check("comment only alone: the build, the Guard class and the class that names it, not the map's", (r["areas"], r["build"], r["darling_classes"], r["full_suite"]),
      ("classes", "true", "D1,D3", "false"))
check("comment only alone: the why line says so", "Only comments changed in " + SERVICE in r["why"], True)
r = quiet_run([SERVICE, "README.md"], selection=sel(), comment_only=SAID)
check("comment only with documentation: the same", (r["areas"], r["darling_classes"]), ("classes", "D1,D3"))
r = quiet_run([SERVICE], comment_only=SAID)
check("comment only with no map: the same", (r["areas"], r["darling_classes"]), ("classes", "D1,D3"))
r = quiet_run([SERVICE], selection=sel(map=tp_map | {"text_patterns": {"D4": [SERVICE]}}), comment_only=SAID)
check("comment only: a class the map saw read it as text stays out", r["darling_classes"], "D1,D3")
SAID_CS = "Darling/PerformanceMonitor.Darling.Service/Said.cs"
r = quiet_run([SERVICE, SAID_CS], selection=sel(), comment_only=frozenset([SAID_CS]))
check("comment only beside a code file: the map's classes of the code file plus the picks", (r["areas"], sorted(r["darling_classes"].split(","))),
      ("classes", ["D1", "D2", "D3"]))
r = quiet_run([SAID_CS, "global.json"], selection=sel(), comment_only=frozenset([SAID_CS]))
check("comment only beside a build input: every area", r["areas"], "all")
OLD_PG, OLD_PG_CODE = "PerformanceMonitor.Collectors/PgVersionSql.cs", "PerformanceMonitor.Collectors/CollectorCatalog.cs"
check("comment only: a collector file does not start the old PostgreSQL targets, and one beside it with a code change does",
      [quiet_run(files, comment_only=frozenset([OLD_PG]))["pg_old_targets"] for files in ([OLD_PG], [OLD_PG, OLD_PG_CODE])], ["false", "true"])
check("comment only: a failed scan plans as today", quiet_run([SERVICE], selection=sel(), readers=broken, comment_only=SAID)["darling_classes"],
      quiet_run([SERVICE], selection=sel())["darling_classes"])
check("comment only: a base other than dev runs every area",
      cp.plan("pull_request", "main", "dev", [], [SERVICE], rules, cc_cat, comment_only=SAID)["areas"], "all")
# A repeat run: D1 is Guard and always runs. D3 names the file and D2 is the code file's.
said_repeat = {"use": True, "run_id": 7, "passed": {"darling": ["D1", "D2", "D3"], "lite": []}, "failed": {"darling": [], "lite": []},
               "changed": [SAID_CS], "gone": [], "earlier": [SERVICE], "old_symbols": ""}
r = quiet_run([SERVICE, SAID_CS], selection=sel(), comment_only=frozenset([SAID_CS]), repeat=said_repeat)
check("comment only, repeat: a file new to the pull request runs the class that names it, and the other passed class is left out",
      (r["darling_classes"], r.get("carried_darling")), ("D1,D3", "D2"))
seen_args = []
real_since = cp._changed_since_picks
cp._changed_since_picks = lambda *a: (seen_args.append(a[3]), (None, "x since run"))[1]
for earlier in ([SERVICE, SAID_CS], None):
    rep = {k: v for k, v in {**said_repeat, "earlier": earlier}.items() if v is not None}
    quiet_run([SERVICE, SAID_CS], selection=sel(), comment_only=frozenset([SAID_CS]), repeat=rep)
cp._changed_since_picks = real_since
check("comment only, repeat: a file the earlier run had changed, or may have, counts as changed", seen_args, [[SAID_CS], [SAID_CS]])

if failures:
    print("\\n".join(failures))
    sys.exit(1)
print("ci-plan: all checks passed")
