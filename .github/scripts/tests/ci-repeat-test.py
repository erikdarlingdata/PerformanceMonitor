#!/usr/bin/env python3
"""Checks for a pull request's repeat run (#13072): ci-repeat.py reads the earlier run, ci-plan.py's rule 12 leaves out what it passed.
Each scenario is a real git repository with a dev branch, a pull request branch and their merge commit, a small stand-in catalog and
test map, and a fake gh that serves the runs published so far. No network.
Run: python -I .github/scripts/tests/ci-repeat-test.py"""
import datetime
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import zipfile

here = os.path.dirname(os.path.abspath(__file__))
failures = []
count = 0


def check(name, actual, expected):
    global count
    count += 1
    if actual != expected:
        failures.append(f"{name}: expected {expected!r}, got {actual!r}")


def load(name, file):
    spec = importlib.util.spec_from_file_location(name, os.path.join(here, "..", file))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


cp = load("cp", "ci-plan.py")
cr = load("cr", "ci-repeat.py")
rules = cp._CS.Rules()

SVC = "Darling/PerformanceMonitor.Darling.Service/"
A, B, C = SVC + "A.cs", SVC + "B.cs", SVC + "C.cs"
SHARED = "PerformanceMonitor.Common/Shared.cs"
TESTS = "Darling/Darling.Tests/AllTests.cs"
LITE_TESTS = "Lite.Tests/AllTests.cs"
NOW = datetime.datetime(2026, 11, 5, 12, 0, tzinfo=datetime.timezone.utc)
COVERS = {"darling": {"TestA": [A], "TestAB": [A, B], "TestB": [B], "TestC": [C], "TestShared": [SHARED], "GuardD": []},
          "lite": {"LiteA": [A], "GuardL": [A], "LiteC": [C]}}
MAP_FILES = [A, B, C, SHARED, TESTS, LITE_TESTS]
MAP = {"schema": 1, "sha": "abc", "built_at": "2026-11-05T06:00:00Z", "tool": "t", "files": MAP_FILES, "text_patterns": {},
       "classes": {s: {c: {"own": MAP_FILES.index(TESTS if s == "darling" else LITE_TESTS), "files": [MAP_FILES.index(f) for f in fs],
                           "seconds": 60.0} for c, fs in m.items()} for s, m in COVERS.items()}}
CATALOG = {"classes": {s: {c: ({"Stage=Guard"} if c.startswith("Guard") else set()) for c in m} for s, m in COVERS.items()},
           "files": {}, "darling_weights": {c: 60 for c in COVERS["darling"]}, "lite_weights": {c: 60 for c in COVERS["lite"]}}
# What a pull request that changes A and B runs with nothing left out.
WHOLE_AB = ["GuardD", "GuardL", "LiteA", "TestA", "TestAB", "TestB"]

FAKE_GH = """import json, os, sys, time
index = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.json"), encoding="utf-8"))
path = sys.argv[2].split("?")[0]
if path in index.get("slow", []):
    time.sleep(30)
if path not in index:
    sys.stderr.write("HTTP 404 " + path)
    sys.exit(1)
sys.stdout.buffer.write(bytes.fromhex(index[path]))
"""


def zipped(files):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as z:
        for name, text in files.items():
            z.writestr(name, text)
    return out.getvalue()


def xml(results, errors=0):
    """results: {class: result}. Every class gets a passing test beside the given result, so a class that failed has a pass too."""
    rows = "".join(f'<test type="Some.Tests.{c}" result="{r}" /><test type="Some.Tests.{c}" result="{"Skip" if r == "Skip" else "Pass"}" />'
                   for c, r in results.items())
    return f'<assemblies><assembly errors="{errors}" failed="0"><collection>{rows}</collection></assembly></assemblies>'


class World:
    """One pull request: its repository, its runs so far and the GitHub answers about them."""

    def __init__(self, folder):
        self.dir = folder
        self.repo = os.path.join(folder, "repo")
        os.makedirs(self.repo)
        self.index, self.runs, self.next_id = {"slow": []}, [], 100
        with open(os.path.join(folder, "gh.py"), "w", encoding="utf-8") as fh:
            fh.write(FAKE_GH)
        self.git("init", "-q", "-b", "dev")
        self.write("dev", {f: "".join(f"// line {i}\n" for i in range(40)) for f in (A, B, C, SHARED)})
        self.git("branch", "pr")

    def git(self, *args):
        return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false", "-c",
                               "core.autocrlf=false", *args], cwd=self.repo, check=True, capture_output=True, text=True).stdout.strip()

    def write(self, branch, files):
        """Commits {path: text, bytes or None to delete} on a branch."""
        if self.git("branch", "--list", branch):
            self.git("checkout", "-q", branch)
        for path, text in files.items():
            full = os.path.join(self.repo, path)
            if text is None:
                os.remove(full)
                continue
            os.makedirs(os.path.dirname(full), exist_ok=True)
            with open(full, "wb") as fh:
                fh.write(text if isinstance(text, bytes) else text.encode())
        self.git("add", "-A")
        self.git("commit", "-q", "-m", "x")

    def edit(self, branch, path, line, text):
        """Replaces one line of a file (counted from 0) on a branch."""
        self.git("checkout", "-q", branch)
        with open(os.path.join(self.repo, path), encoding="utf-8") as fh:
            lines = fh.read().split("\n")
        lines[line] = text
        self.write(branch, {path: "\n".join(lines)})

    def start(self, test_map=MAP, labels="[]", head_repo="o/r", limit=60, catalog=CATALOG):
        """A run of the merge commit: ci-repeat.py, then the plan. Returns the plan's output with `ran`, the classes it runs."""
        self.git("checkout", "-q", "--detach", "dev")
        self.git("merge", "-q", "--no-ff", "-m", "m", "pr")
        self.id, self.next_id = self.next_id, self.next_id + 1
        self.sha = self.git("rev-parse", "pr")
        self.lists = os.path.join(self.dir, f"lists-{self.id}")
        answer = os.path.join(self.dir, f"repeat-{self.id}.json")
        listing = sorted(self.runs, key=lambda r: r["id"])
        self.index["repos/o/r/actions/workflows/pr.yml/runs"] = json.dumps({"workflow_runs": listing}).encode().hex()
        with open(os.path.join(self.dir, "index.json"), "w", encoding="utf-8") as fh:
            json.dump(self.index, fh)
        cr.GH, cr.TIME_LIMIT_SECONDS = [sys.executable, "-I", os.path.join(self.dir, "gh.py")], limit
        cp.ROOT = self.repo
        stdout, sys.stdout = sys.stdout, io.StringIO()
        try:
            code = cr.main(["--repo", "o/r", "--pr", "7", "--run-id", str(self.id), "--base", "dev", "--head-ref", "fix/x", "--head-repo",
                            head_repo, "--head-sha", self.sha, "--labels", labels, "--root", self.repo, "--class-lists-dir", self.lists,
                            "--out", answer])
        finally:
            sys.stdout = stdout
        check(f"run {self.id}: ci-repeat.py exits 0", code, 0)
        files = self.git("diff", "--name-only", "--no-renames", "HEAD^1", "HEAD").split("\n")
        selection = {"map": test_map, "error": "" if test_map else "no map", "now": NOW, "named": None,
                     "shared_diff": cp._CS.symbol_diff_text(self.repo, "HEAD^1", "HEAD")}
        out = cp.plan("pull_request", "dev", "fix/x", [], files, rules, catalog, selection=selection, repeat=cp.read_repeat(answer),
                      readers_of=lambda fs: {"darling": [], "lite": []})
        cp.write_class_lists(self.lists, out)
        cp.write_repeat_lists(self.lists, {**out, "quarantine": getattr(self, "quarantine", "")})
        self.planned = {s: [c for c in out[f"{s}_classes"].split(",") if c] for s in ("darling", "lite")}
        if out["leg_areas"] != "classes":  # a suite in full is no list: the legs run what the assembly holds
            self.planned = {s: list(m) for s, m in COVERS.items()}
        out["ran"] = sorted(self.planned["darling"] + self.planned["lite"])
        return out

    def finish(self, conclusion, results=None, legs=None, record=True, **run):
        """Publishes the run just planned. results: {class: result} for the ones that did not pass, None for a class with no result.
        legs: {leg: {job fields, "files": {name: xml}, "at": the artifact's time}} instead of leg 1 (Darling) and leg 2 (Lite)."""
        given = {c: (results or {}).get(c, "Pass") for m in self.planned.values() for c in m}
        if legs is None:
            legs = {}
            for n, s in ((1, "darling"), (2, "lite")):
                rows = {c: given[c] for c in self.planned[s] if given[c]}
                legs[n] = {"files": {f"TestResults/{s}-timing-0-main-1-a1.xml": xml(rows)},
                           "conclusion": "failure" if "Fail" in rows.values() else "success"}
        jobs, artifacts = [{"name": "CI plan", "conclusion": "success"}], []
        base = "repos/o/r/actions"

        def upload(name, blob, at="2026-11-05T10:09:00Z"):
            number = self.id * 100 + len(artifacts)
            artifacts.append({"id": number, "name": name, "expired": run.get("expired", False), "created_at": at})
            self.index[f"{base}/artifacts/{number}/zip"] = blob.hex()
        for n, leg in legs.items():
            jobs.append({"name": f"Test leg {n}/{len(legs)}", "conclusion": leg.get("conclusion", "success"),
                         "started_at": "2026-11-05T10:00:00Z", "completed_at": leg.get("completed_at", "2026-11-05T10:10:00Z")})
            if leg.get("files") is not None:
                upload(f"ci-test-results-{n}", zipped(leg["files"]), leg.get("at", "2026-11-05T10:09:00Z"))
        lists = {f: open(os.path.join(self.lists, f), encoding="utf-8").read() for f in os.listdir(self.lists)}
        if not record:
            lists.pop("pr-patch.json")
        upload("ci-class-lists", zipped(lists))
        self.index[f"{base}/runs/{self.id}/artifacts"] = json.dumps({"total_count": len(artifacts), "artifacts": artifacts}).encode().hex()
        self.index[f"{base}/runs/{self.id}/jobs"] = json.dumps({"total_count": len(jobs), "jobs": jobs}).encode().hex()
        self.runs.append({"id": self.id, "status": "completed", "conclusion": conclusion, "event": "pull_request", "head_branch": "fix/x",
                          "head_repository": {"full_name": run.get("repo", "o/r")}, "head_sha": self.sha,
                          "pull_requests": [{"number": run.get("number", 7)}]})


tmp_root = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)


def world(name):
    """A pull request that changes A and B, before its first run."""
    w = World(os.path.join(tmp_root.name, name))
    w.edit("pr", A, 5, "// pr")
    w.edit("pr", B, 5, "// pr")
    return w


def after_first(name, conclusion="failure", results=None, **kw):
    """The world after a first run in which TestB failed, unless told otherwise."""
    w = world(name)
    w.start()
    w.finish(conclusion, {"TestB": "Fail"} if results is None else results, **kw)
    return w


def used(out):
    return "are left out" in out["repeat_note"]


# --- the first run, and the plain repeat -----------------------------------------------------------------------
w = world("first")
r = w.start()
check("a first run runs every picked class", (r["ran"], used(r)), (WHOLE_AB, False))
check("a first run says why in one sentence", r["repeat_note"],
      "No class is left out as already passed: no earlier run of this pull request finished (#13072).")

w = after_first("dev-merge")
w.edit("dev", C, 9, "// dev")
w.edit("dev", A, 30, "// dev, in a file the pull request changes too")
r = w.start()
check("only dev was merged: the failed class and the Guard classes run", r["ran"], ["GuardD", "GuardL", "TestB"])
check("the legs run by class lists", (r["leg_areas"], r["darling_scope"], r["lite_scope"]), ("classes", "classes", "classes"))
check("the plan says which run it relies on and what it left out", r["repeat_note"],
      "3 classes that run 100 of this pull request passed are left out, and 3 run: 1 failed there, 0 have no passing result there, "
      "0 are picked for the 0 files changed since, 0 are in or use test files of this pull request, 2 are Guard classes (#13072).")
check("the sentence is part of why", r["repeat_note"] in r["why"], True)
check("the legs are counted for the narrowed set", (r["test_minutes"], r["legs"]), ("3.0", "1"))

w = after_first("product-change")
w.edit("pr", A, 6, "// fix")
r = w.start()
check("a changed product file brings every class the map picks for it, also one that passed", r["ran"],
      ["GuardD", "GuardL", "LiteA", "TestA", "TestAB", "TestB"])
w = after_first("product-change-b")
w.edit("pr", B, 6, "// fix")
r = w.start()
check("a class the changed file does not reach is left out", r["ran"], ["GuardD", "GuardL", "TestAB", "TestB"])

w = after_first("dev-conflict")
w.edit("dev", A, 5, "// dev's own")
w.git("checkout", "-q", "pr")
w.git("merge", "-q", "-X", "ours", "-m", "resolve", "dev")
r = w.start()
check("a resolved conflict counts as a change of that file", {"TestA", "TestAB", "LiteA"} <= set(r["ran"]), True)

for dev_too in (False, True):
    w = World(os.path.join(tmp_root.name, f"moved-line-{dev_too}"))
    w.edit("pr", A, 5, "// line 5\n// added")
    w.start()
    w.finish("success")
    w.write("pr", {A: "".join(f"// line {i}\n" + ("// added\n" if i == 20 else "") for i in range(40))})
    if dev_too:
        w.edit("dev", A, 35, "// dev")
    r = w.start()
    check(f"the same added line at another place is a change (dev changed the file too: {dev_too})", "TestA" in r["ran"], True)

# --- a class with no good result runs -----------------------------------------------------------------------------
r = after_first("no-result", results={"TestA": None}, conclusion="success").start()
check("a class with no result runs", r["ran"], ["GuardD", "GuardL", "TestA"])
r = after_first("only-skipped", results={"TestA": "Skip"}, conclusion="success").start()
check("a class whose every test was skipped runs", r["ran"], ["GuardD", "GuardL", "TestA"])

DARLING_XML, LITE_XML = "TestResults/darling-timing-0-main-1-a1.xml", "TestResults/lite-timing-0-main-1-a1.xml"
D_ALL = {c: "Pass" for c in ("GuardD", "TestA", "TestAB", "TestB")}
LITE_LEG = {"files": {LITE_XML: xml({"LiteA": "Pass", "GuardL": "Pass"})}}
D_RUN = ["GuardD", "GuardL", "TestA", "TestAB", "TestB"]


def one_leg(name, leg):
    return after_first(name, legs={1: leg, 2: LITE_LEG}).start()


check("a leg with no results at all: its classes run", one_leg("no-artifact", {"conclusion": "failure"})["ran"], D_RUN)
check("a leg whose results hold no XML: its classes run", one_leg("no-xml", {"conclusion": "failure", "files": {"a.log": "x"}})["ran"], D_RUN)
check("an XML with errors: its classes run", one_leg("errors", {"files": {DARLING_XML: xml(D_ALL, errors=1)}})["ran"], D_RUN)
check("a leg that failed with no failed test: its classes run",
      one_leg("silent", {"conclusion": "failure", "files": {DARLING_XML: xml(D_ALL)}})["ran"], D_RUN)
check("a cancelled leg: its classes run", one_leg("leg-cancelled", {"conclusion": "cancelled", "files": {DARLING_XML: xml({**D_ALL, "TestB": "Fail"})}})["ran"], D_RUN)
check("a leg that ran into its time limit: its classes run",
      one_leg("leg-long", {"conclusion": "failure", "completed_at": "2026-11-05T10:38:00Z",
                           "files": {DARLING_XML: xml({**D_ALL, "TestB": "Fail"})}})["ran"], D_RUN)
check("results an earlier attempt of the leg left behind: its classes run",
      one_leg("stale", {"files": {DARLING_XML: xml(D_ALL)}, "at": "2026-11-05T09:00:00Z"})["ran"], D_RUN)
newer = DARLING_XML.replace("-a1", "-a2")
check("the newest attempt counts: it failed",
      one_leg("attempt-fail", {"conclusion": "failure", "files": {DARLING_XML: xml(D_ALL), newer: xml({**D_ALL, "TestA": "Fail"})}})["ran"],
      ["GuardD", "GuardL", "TestA"])
check("the newest attempt counts: it passed",
      one_leg("attempt-pass", {"files": {DARLING_XML: xml({**D_ALL, "TestA": "Fail"}), newer: xml(D_ALL)}})["ran"], ["GuardD", "GuardL"])

w = world("quarantine")
w.quarantine = json.dumps({"honored": [{"name": "Darling.Tests.TestA.Sometimes", "suite": "darling"}]})
w.start()
w.finish("success")
check("a class with a quarantined test left out was not tested whole, so it runs", w.start()["ran"], ["GuardD", "GuardL", "TestA"])

# --- fail, fix, fail, fix ------------------------------------------------------------------------------------------
w = after_first("chain")
w.edit("pr", B, 6, "// fix 1")
r = w.start()
check("chain, run 2: what failed and what the fix reaches", r["ran"], ["GuardD", "GuardL", "TestAB", "TestB"])
w.finish("failure", {"TestAB": "Fail"})
w.edit("pr", B, 7, "// fix 2")
r = w.start()
check("chain, run 3: TestA and LiteA passed in run 1 and are carried through run 2", r["ran"], ["GuardD", "GuardL", "TestAB", "TestB"])
w.finish("success")
w.edit("pr", A, 7, "// a change to A")
r = w.start()
check("chain, run 4: a carried class the change reaches runs again", r["ran"], ["GuardD", "GuardL", "LiteA", "TestA", "TestAB"])

w = after_first("chain-cancelled")
w.edit("pr", A, 6, "// fix 1")
w.start()
w.finish("cancelled")
w.edit("pr", B, 6, "// fix 2")
r = w.start()
check("run 2 was cancelled: run 1 is used, and what run 2 changed counts as changed", (r["ran"], "run 100" in r["repeat_note"]), (WHOLE_AB, True))

w = after_first("six-cancelled")
for _ in range(5):
    w.start()
    w.finish("cancelled")
check("only the last five runs are looked at", used(w.start()), False)

# --- every picked class runs ----------------------------------------------------------------------------------------
VIEWER = "Darling/PerformanceMonitor.Darling.Viewer/"
XAML, RESX, CSS = VIEWER + "Some.xaml", VIEWER + "Some.resx", "Darling/PerformanceMonitor.Darling.Service/wwwroot/css/app.css"
OTHER_MAP = {**MAP, "files": MAP_FILES + [XAML, RESX, CSS]}


def whole(name, change=None, start=None, tweak=None, **kw):
    w = after_first(name, **kw)
    if change:
        change(w)
    if tweak:
        tweak(w)
    r = w.start(**(start or {}))
    check(f"{name}: every picked class runs", (used(r), set(WHOLE_AB) <= set(r["ran"]), r["leg_areas"] == r["areas"]), (False, True, True))
    return r


r = whole("label", start={"labels": '["bug", "full-ci"]'})
check("the label is named", "has the label full-ci" in r["repeat_note"], True)
whole("fork", start={"head_repo": "someone/r"})
whole("no record", record=False)
whole("expired", expired=True)
whole("other head repository", repo="someone/r")
whole("other pull request on the branch", number=8)
whole("broken XML", legs={1: {"files": {DARLING_XML: xml(D_ALL)[:-30]}}, 2: LITE_LEG})
whole("results cannot be downloaded", tweak=lambda w: w.index.pop("repos/o/r/actions/artifacts/10000/zip"))
whole("too slow", start={"limit": 1}, tweak=lambda w: w.index["slow"].append("repos/o/r/actions/artifacts/10000/zip"))
whole("a CI script changed", lambda w: w.write("pr", {".github/scripts/ci-new.py": "x\n"}))
whole("a workflow changed", lambda w: w.write("pr", {".github/workflows/other.yml": "x\n"}))
whole("a composite action changed", lambda w: w.write("pr", {".github/actions/a/action.yml": "x\n"}))
# Files the map answers nothing for and no other rule stops: only the rule for build inputs does.
for path in (".editorconfig", ".github/ci-quarantine.txt"):
    r = whole(f"a build input changed, {path}", lambda w: w.write("pr", {path: "x\n"}))
    check(f"{path} is named", f"{path} changed since run 100" in r["repeat_note"], True)
r = whole("a product file that is not code changed", lambda w: w.write("pr", {RESX: "<root />\n"}), start={"test_map": OTHER_MAP})
check("the product file is named", f"{RESX}, whose users" in r["repeat_note"], True)
whole("the map does not know a changed file", lambda w: w.write("pr", {SVC + "New.cs": "class New { }\n"}))


def with_c(name):
    """A first run of a pull request that changes C too."""
    w = world(name)
    w.edit("pr", C, 5, "// pr")
    w.start()
    w.finish("failure", {"TestB": "Fail"})
    return w


w = with_c("gone")
w.edit("pr", C, 5, "// line 5")
r = w.start()
check("a file is gone from the pull request: every picked class runs", (r["ran"], "is gone from" in r["repeat_note"]), (WHOLE_AB, True))

w = world("const")
w.edit("pr", SHARED, 5, "    public const int Limit = 5;")
w.edit("pr", SHARED, 20, "// pr")
w.start()
w.finish("success")
w.edit("pr", SHARED, 5, "// line 5")
r = w.start()
check("a shared const taken back since the earlier run is still a changed const", (used(r), "TestA" in r["ran"]), (False, True))

TWO_LINES = '    public const string Sql =\n        "{}";'
for name, before, after in (("edited", "base", "two"), ("taken back", "one", "base")):
    w = world(f"const-continued-{after}")
    w.edit("dev", SHARED, 5, TWO_LINES.format("base"))
    w.git("checkout", "-q", "pr")
    w.git("merge", "-q", "-m", "m", "dev")
    if before != "base":
        w.edit("pr", SHARED, 6, f'        "{before}";')
    w.edit("pr", SHARED, 25, "// pr")
    w.start()
    w.finish("success")
    w.edit("pr", SHARED, 6, f'        "{after}";')
    r = w.start()
    check(f"the second line of a shared const {name} since the earlier run: every picked class runs",
          (used(r), "const" in r["repeat_note"]), (False, True))

# --- calls the pull request itself adds, which the map does not hold --------------------------------------------------
w = world("linked")
w.edit("pr", C, 5, "// pr")
w.edit("pr", B, 7, "public class Bravo {")
w.edit("pr", A, 7, "var x = Bravo.Run();")
w.start()
w.finish("success")
w.edit("pr", B, 20, "// fix")
r = w.start()
check("a changed file the pull request newly calls brings the classes of the caller", r["ran"], WHOLE_AB)
check("the linked file is counted", "for the 1 files changed since and the 1 files of the pull request that use them" in r["repeat_note"], True)

w = world("linked-declared-on-dev")
w.edit("pr", C, 5, "// pr")
w.edit("dev", B, 30, "public class Bravo {")  # below the fix, so no hunk header shows it
w.git("checkout", "-q", "pr")
w.git("merge", "-q", "-m", "m", "dev")
w.edit("pr", A, 9, "var x = Bravo.Run();")
w.start()
w.finish("success")
w.edit("pr", B, 20, "// fix")
check("a name the changed file holds outside its diff links too", w.start()["ran"], WHOLE_AB)

w = world("linked-chain")
w.edit("pr", C, 7, "public class Charlie {")
w.edit("pr", B, 7, "public class Bravo { Charlie c; }")
w.edit("pr", A, 7, "var x = Bravo.Run();")
w.start()
w.finish("success")
w.edit("pr", C, 20, "// fix")
check("a chain of two links", w.start()["ran"], sorted(WHOLE_AB + ["LiteC", "TestC"]))

CASES = ((XAML, '<Grid x:Name="BravoGrid" />\n', "BravoGrid.Hide();", True), (XAML, '<Style x:Key="BravoStyle" />\n', 'Find("BravoStyle");', True),
         (XAML, '<Grid x:Name="BravoGrid" />\n', "Other.Hide();", False), (CSS, ".bravo { }\n", "Bravo.Hide();", False))
for n, (path, text, use, ran) in enumerate(CASES):
    w = world(f"linked-file-{n}")
    w.write("pr", {path: text})
    w.edit("pr", A, 7, use)
    w.start(test_map=OTHER_MAP)
    w.finish("success")
    w.write("pr", {path: text + "<!-- fix -->\n"})
    r = w.start(test_map=OTHER_MAP)
    check(f"{path[-9:]} changed, {use}: the classes of the file that names it run", (used(r), "TestA" in r["ran"]), (True, ran))

PANELS, UTIL = SVC + "wwwroot/js/panels.js", SVC + "wwwroot/js/util.js"
JS_MAP = {**MAP, "text_patterns": {"TestC": [PANELS], "TestShared": [UTIL]}}
w = world("linked-js")
w.write("pr", {UTIL: "export function bravoText() {\n  return 1;\n}\n", PANELS: "show(bravoText());\n"})
w.start(test_map=JS_MAP)
w.finish("success")
w.write("pr", {UTIL: "export function bravoText() {\n  return 2;\n}\n"})
r = w.start(test_map=JS_MAP)
check("a changed script brings the classes that read the script calling it as text", (used(r), r["ran"]),
      (True, ["GuardD", "GuardL", "TestC", "TestShared"]))

FOO, FOO_BASE = "Darling/Darling.Tests/FooTests.cs", "Darling/Darling.Tests/FooBase.cs"
FOO_FILES = MAP_FILES + [FOO, FOO_BASE]
FOO_COVERS = {"FooTests": [], "FooMate": [], "FooUser": [FOO_BASE], "FooOther": []}
FOO_MAP = {**MAP, "files": FOO_FILES, "classes": {**MAP["classes"], "darling": {**MAP["classes"]["darling"], **{
    c: {"own": FOO_FILES.index(FOO if c == "FooTests" else TESTS), "files": [FOO_FILES.index(f) for f in fs], "seconds": 60.0}
    for c, fs in FOO_COVERS.items()}}}}
FOO_CATALOG = {**CATALOG, "files": {FOO: {"suite": "darling", "classes": ["FooNew", "FooTests"], "tests": ["FooNew", "FooTests"], "safe": True}},
               "classes": {**CATALOG["classes"], "darling": {**CATALOG["classes"]["darling"], "FooTests": {"Collection=foo"},
                                                             "FooMate": {"Collection=foo"}, "FooNew": set(), "FooUser": set(), "FooOther": set()}},
               "darling_weights": {**CATALOG["darling_weights"], "FooNew": 60, **{c: 60 for c in FOO_COVERS}}}
FOO_START = {"test_map": FOO_MAP, "catalog": FOO_CATALOG}
w = world("own-tests")
w.write("dev", {FOO: "// foo\n", FOO_BASE: "// base\n"})
w.git("checkout", "-q", "pr")
w.git("merge", "-q", "-m", "m", "dev")
w.write("pr", {FOO: "// a new test that reaches B through a service\n", FOO_BASE: "// a new step\n"})
w.start(**FOO_START)
w.finish("success")
w.edit("pr", B, 20, "// fix")
r = w.start(**FOO_START)
check("the classes in the pull request's test files, their collection mates and the users of its test helpers run", r["ran"],
      ["FooMate", "FooNew", "FooTests", "FooUser", "GuardD", "GuardL", "TestAB", "TestB"])
check("they are counted as their own reason", "3 are in or use test files of this pull request" in r["repeat_note"], True)
w.finish("success")
check("they run when only dev was merged too, also a class the map does not hold", w.start(**FOO_START)["ran"],
      ["FooMate", "FooNew", "FooTests", "FooUser", "GuardD", "GuardL"])

# --- a plan with no class list ----------------------------------------------------------------------------------------
w = world("no-map")
r = w.start(test_map=None)
check("no map: the whole suite", (r["areas"], r["leg_areas"]), ("darling", "darling"))
w.finish("failure", {"TestB": "Fail"})
r = w.start(test_map=None)
check("a whole suite with only dev merged: the failed class and Guard run", (r["ran"], r["areas"], r["leg_areas"], r["build"]),
      (["GuardD", "TestB"], "darling", "classes", "true"))
w.edit("pr", A, 6, "// fix")
r = w.start(test_map=None)
check("a whole suite with a change and no map: every class runs", (used(r), r["leg_areas"]), (False, "darling"))

# --- what the plan does with an odd answer ---------------------------------------------------------------------------
GOOD = {"use": True, "run_id": 1, "passed": {"darling": ["TestA"], "lite": []}, "failed": {"darling": [], "lite": []}, "changed": [],
        "gone": [], "old_symbols": ""}
PICKED = {"areas": "classes", "darling_classes": ["TestA", "TestB"], "lite_classes": []}


def narrow(files=(A,), picked=None, **kw):
    return cp.narrow_repeat(rules, "dev", list(files), CATALOG, None, {**GOOD, **kw}, picked or PICKED)[0]


check("the stand-in answer narrows", (narrow() or {}).get("darling_classes"), ["TestB"])
check("a class both passed and failed runs", narrow(failed={"darling": ["TestA"], "lite": []}), None)
check("a failed class the plan no longer picks still runs", narrow(failed={"darling": ["TestC"], "lite": []})["darling_classes"], ["TestB", "TestC"])
check("a failed class the sources no longer hold: nothing is left out", narrow(failed={"darling": ["Removed"], "lite": []}), None)
check("a file list that cannot be trusted: nothing is left out", narrow(files=["unknown/changed-files-unavailable"]), None)
check("nothing left to run: nothing is left out", narrow(picked={**PICKED, "darling_classes": ["TestA"]}), None)
check("a malformed answer: nothing is left out", narrow(passed=None), None)
check("a reason of two lines stays one line", "\n" in cp.narrow_repeat(rules, "dev", [A], CATALOG, None, {"use": False, "why": "a\nb"}, PICKED)[1], False)
check("a missing answer file is not used", cp.read_repeat(os.path.join(tmp_root.name, "none.json"))["use"], False)

# --- the patch hash ----------------------------------------------------------------------------------------------------
HEAD = b"diff --git a/x.bin b/x.bin\nindex %s..%s 100644\nBinary files a/x.bin and b/x.bin differ\n"
one, two = cr.patch_entries(HEAD % (b"1", b"2")), cr.patch_entries(HEAD % (b"1", b"3"))
check("new bytes in a binary file are a change", cr.same_patch(one["x.bin"], two["x.bin"]), False)
moved = cr.patch_entries(HEAD % (b"4", b"5"))
check("a binary file whose base differs is a change", cr.same_patch(one["x.bin"], moved["x.bin"]), False)

tmp_root.cleanup()
if failures:
    print("\n".join(failures))
    print(f"{len(failures)} of {count} checks failed")
    sys.exit(1)
print(f"all {count} checks passed")
