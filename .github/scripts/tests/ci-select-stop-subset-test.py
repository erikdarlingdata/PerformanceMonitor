#!/usr/bin/env python3
"""Checks for ci-select.py's stop-subset (#11389): the classes the pre-push gate runs when its selection is the whole suite.
Run: python -I .github/scripts/tests/ci-select-stop-subset-test.py

A throwaway git repository holds a product file the branch changes, a class whose text pattern in the test map matches it, two
classes that cover it (a small one and a wide one), a class that only names a symbol the change declares, a Stage=Guard class
that covers it, and a changed test file. The subset must hold them in that order, leave the Guard class out, and honour the cap."""
import importlib.util
import json
import os
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("cs", os.path.join(here, "..", "ci-select.py"))
cs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cs)

failures = []


def check(name, actual, expected):
    if actual != expected:
        failures.append(f"{name}: expected {expected!r}, got {actual!r}")


# --- the ordering and the cap, on lists -------------------------------------------------------------------------------------
rows = cs.stop_subset_rows(
    own=[("darling", "OwnTests")],
    pattern=[("darling", "PatternTests"), ("lite", "LitePatternTests")],
    cover=[("darling", "OwnTests"), ("darling", "CoverTests"), ("darling", "WideTests")],
    named=[("darling", "NamedTests"), ("darling", "PatternTests")],
    cap=4)
check("group order, one reason a class, the cap shared out a group at a time", rows, [
    ("darling", "OwnTests", "own file changed"),
    ("darling", "PatternTests", "text pattern"),
    ("lite", "LitePatternTests", "text pattern"),
    ("darling", "CoverTests", "covers a changed file"),
    ("darling", "NamedTests", "names a changed symbol"),
])
check("a group of hundreds does not take every slot", [c for _s, c, _w in cs.stop_subset_rows(
    [], [("darling", "P")], [("darling", f"C{i}") for i in range(300)], [("darling", "N")], 4)], ["P", "C0", "C1", "N"])
check("cap 1 keeps the first of each suite", [(s, c) for s, c, _w in cs.stop_subset_rows(
    [], [("darling", "A"), ("darling", "B"), ("lite", "C")], [], [], 1)], [("darling", "A"), ("lite", "C")])

# --- the whole answer over a repository, a map and a diff ------------------------------------------------------------------
STORAGE = "Darling/PerformanceMonitor.Darling.Storage"


def write(root, rel, text):
    path = os.path.join(root, *rel.split("/"))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(text)


def test_class(name, body="", attr="", ns="Darling.Tests"):
    return f'namespace {ns};\n{attr}public class {name}\n{{\n    [Fact] public void Runs() {{ {body} }}\n}}\n'


with tempfile.TemporaryDirectory() as root:
    def git(*args):
        return subprocess.run(["git", "-C", root, "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
                              capture_output=True, text=True, check=True).stdout

    git("init", "-q")
    write(root, f"{STORAGE}/Retention.cs", "namespace S; public static class Retention { public static void Purge() { } }\n")
    write(root, f"{STORAGE}/Other.cs", "namespace S; public static class Other { }\n")
    write(root, f"{STORAGE}/Third.cs", "namespace S; public static class Third { }\n")
    write(root, "Darling/Darling.Tests/StorageReadTests.cs", test_class("StorageReadTests"))
    write(root, "Darling/Darling.Tests/SmallCoverTests.cs", test_class("SmallCoverTests"))
    write(root, "Darling/Darling.Tests/WideCoverTests.cs", test_class("WideCoverTests"))
    write(root, "Darling/Darling.Tests/RetentionYieldTests.cs", test_class("RetentionYieldTests"))
    write(root, "Darling/Darling.Tests/NamesOnlyTests.cs", test_class("NamesOnlyTests", "Retention.BrandNewPurgeHelper();"))
    write(root, "Darling/Darling.Tests/GuardCoverTests.cs", test_class("GuardCoverTests", attr='[Trait("Stage", "Guard")]\n'))
    write(root, "Darling/Darling.Tests/EditedTests.cs", test_class("EditedTests"))
    # "tree" classes (#11389): one enumerates the folder that holds the changed files, one a folder that holds none, one a top-level folder, one the repo root
    walk = 'foreach (var f in Directory.EnumerateFiles({dir}, "*.cs", SearchOption.AllDirectories)) { }'
    write(root, "Darling/Darling.Tests/FolderTreeTests.cs", test_class("FolderTreeTests", 'var dir = Path.Combine(RepoRoot(), "Darling", "PerformanceMonitor.Darling.Storage"); ' + walk.replace("{dir}", "dir")))
    write(root, "Darling/Darling.Tests/ElsewhereTreeTests.cs", test_class("ElsewhereTreeTests", walk.replace("{dir}", 'Path.Combine(RepoRoot(), "Lite", "Controls")')))
    write(root, "Darling/Darling.Tests/TopFolderTreeTests.cs", test_class("TopFolderTreeTests", walk.replace("{dir}", 'Path.Combine(RepoRoot(), "Darling")')))
    write(root, "Darling/Darling.Tests/RootTreeTests.cs", test_class("RootTreeTests", walk.replace("{dir}", "RepoRoot()")))
    write(root, "Darling/Darling.Tests/ExactNameTests.cs", test_class("ExactNameTests"))
    git("add", "-A")
    git("commit", "-qm", "base")
    git("update-ref", "refs/remotes/origin/dev", "HEAD")
    write(root, f"{STORAGE}/Retention.cs",
          "namespace S;\npublic static class Retention\n{\n    public static void Purge() { }\n    public static void BrandNewPurgeHelper() { }\n}\n")
    write(root, f"{STORAGE}/Other.cs", "namespace S;\npublic static class Other\n{\n    public const int Limit = 1;\n}\n")
    write(root, "Darling/Darling.Tests/EditedTests.cs", test_class("EditedTests", "var y = 1;"))
    git("add", "-A")
    git("commit", "-qm", "change")

    files = [f"{STORAGE}/Retention.cs", f"{STORAGE}/Other.cs", f"{STORAGE}/Third.cs"]
    test_map = {
        "schema": 1, "sha": git("rev-parse", "origin/dev").strip(), "built_at": "2026-12-11T00:00:00Z", "tool": "test",
        "files": files,
        "classes": {"darling": {
            "StorageReadTests": {"own": [], "files": [], "seconds": 1.0},
            "SmallCoverTests": {"own": [], "files": [0], "seconds": 1.0},
            "WideCoverTests": {"own": [], "files": [0, 1, 2], "seconds": 1.0},
            "RetentionYieldTests": {"own": [], "files": [0, 1, 2], "seconds": 1.0},
            "GuardCoverTests": {"own": [], "files": [0], "seconds": 1.0},
            "EditedTests": {"own": [], "files": [], "seconds": 1.0},
            "NamesOnlyTests": {"own": [], "files": [], "seconds": 1.0},
            "FolderTreeTests": {"own": [], "files": [], "seconds": 1.0},
            "ElsewhereTreeTests": {"own": [], "files": [], "seconds": 1.0},
            "RootTreeTests": {"own": [], "files": [], "seconds": 1.0},
            "TopFolderTreeTests": {"own": [], "files": [], "seconds": 1.0},
            "ExactNameTests": {"own": [], "files": [], "seconds": 1.0},
        }, "lite": {}},
        "text_patterns": {"StorageReadTests": [f"{STORAGE}/**"], "FolderTreeTests": "tree", "ElsewhereTreeTests": "tree",
                          "RootTreeTests": "tree", "TopFolderTreeTests": "tree", "ExactNameTests": [f"{STORAGE}/Retention.cs"]},
    }
    map_path = os.path.join(root, "test-map.json")
    with open(map_path, "w", encoding="utf-8") as fh:
        json.dump(test_map, fh)

    code, got, _notes = cs.stop_subset(root, "origin/dev", map_path, 10)
    check("exit code", code, 0)
    check("the subset in order, the Guard class left out", [(s, c, w) for s, c, w in got], [
        ("darling", "EditedTests", "own file changed"),
        ("darling", "FolderTreeTests", "text pattern"),
        ("darling", "ExactNameTests", "text pattern"),
        ("darling", "StorageReadTests", "text pattern"),
        ("darling", "RetentionYieldTests", "covers a changed file"),
        ("darling", "SmallCoverTests", "covers a changed file"),
        ("darling", "WideCoverTests", "covers a changed file"),
        ("darling", "NamesOnlyTests", "names a changed symbol"),
    ])
    _c, capped, _n = cs.stop_subset(root, "origin/dev", map_path, 2)
    check("cap 2 keeps the first of the first two groups", [c for _s, c, _w in capped], ["EditedTests", "FolderTreeTests"])
    check("a tree class joins only when the folder it enumerates holds a changed file, ranked by the changed files it reads: the folder "
          "holds two, the exact name one, the glob none",
          [c for _s, c, w in got if w == "text pattern"], ["FolderTreeTests", "ExactNameTests", "StorageReadTests"])
    check("the class named for a changed file leads the covering classes though it covers more files",
          [c for _s, c, w in cs.stop_subset(root, "origin/dev", map_path, 3)[1] if w == "covers a changed file"], ["RetentionYieldTests"])
    _c, nomap, _n = cs.stop_subset(root, "origin/dev", None, 10)
    check("without a map only the test file's and the symbol's classes", [c for _s, c, _w in nomap], ["EditedTests", "NamesOnlyTests"])

# --- a class name both test projects hold (#11395) -----------------------------------------------------------------------------
# Darling's copy of SharedOwnTests is the changed test file, and Lite's copy of SharedLiteCoverTests covers a changed product file
# (a Lite-only fact in the map). Each goes to the suite whose project holds the reason, and a class never goes to both suites
# because the names match.
with tempfile.TemporaryDirectory() as root:
    def git2(*args):
        return subprocess.run(["git", "-C", root, "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
                              capture_output=True, text=True, check=True).stdout

    git2("init", "-q")
    write(root, f"{STORAGE}/Retention.cs", "namespace S; public static class Retention { }\n")
    for suite_ns, folder in (("Darling.Tests", "Darling/Darling.Tests"), ("Lite.Tests", "Lite.Tests")):
        for cls in ("SharedOwnTests", "SharedLiteCoverTests"):
            write(root, f"{folder}/{cls}.cs", test_class(cls, ns=suite_ns))
    git2("add", "-A")
    git2("commit", "-qm", "base")
    git2("update-ref", "refs/remotes/origin/dev", "HEAD")
    write(root, f"{STORAGE}/Retention.cs", "namespace S;\npublic static class Retention\n{\n    public const int Limit = 1;\n}\n")
    write(root, "Darling/Darling.Tests/SharedOwnTests.cs", test_class("SharedOwnTests", "var y = 1;"))
    git2("add", "-A")
    git2("commit", "-qm", "change")
    shared_map = {"schema": 1, "sha": git2("rev-parse", "origin/dev").strip(), "built_at": "2026-12-11T00:00:00Z", "tool": "test",
                  "files": [f"{STORAGE}/Retention.cs"],
                  "classes": {"darling": {"SharedOwnTests": {"own": [], "files": [], "seconds": 1.0},
                                          "SharedLiteCoverTests": {"own": [], "files": [], "seconds": 1.0}},
                              "lite": {"SharedOwnTests": {"own": [], "files": [], "seconds": 1.0},
                                       "SharedLiteCoverTests": {"own": [], "files": [0], "seconds": 1.0}}},
                  "text_patterns": {}}
    shared_path = os.path.join(root, "test-map.json")
    with open(shared_path, "w", encoding="utf-8") as fh:
        json.dump(shared_map, fh)
    _c, shared, _n = cs.stop_subset(root, "origin/dev", shared_path, 10)
    check("a class name both test projects hold goes to the suite whose project holds the reason", [(s, c, w) for s, c, w in shared],
          [("darling", "SharedOwnTests", "own file changed"), ("lite", "SharedLiteCoverTests", "covers a changed file")])

# --- name affinity among the covering classes (#11389) -----------------------------------------------------------------------
# DarlingRollupBackfill.cs: "darling" is generic, so a class that carries only it has no affinity (a class that covers one file
# used to lead because the word is rare in a small map). A class that carries both distinctive words leads one that carries one.
cover_map = {"files": [f"{STORAGE}/DarlingRollupBackfill.cs", f"{STORAGE}/A.cs", f"{STORAGE}/B.cs"], "classes": {"darling": {
    "DarlingSmallTests": {"own": [], "files": [0]}, "BackfillOnlyTests": {"own": [], "files": [0, 1]},
    "RollupBackfillWideTests": {"own": [], "files": [0, 1, 2]}, "UnrelatedTests": {"own": [], "files": [0]}}}}
check("covering classes: more of the file's words first, a generic word is none, then the fewest covered files",
      [c for _n, c in cs._cover_rows(cover_map, [f"{STORAGE}/DarlingRollupBackfill.cs"], ())["darling"]],
      ["RollupBackfillWideTests", "BackfillOnlyTests", "DarlingSmallTests", "UnrelatedTests"])

if failures:
    print("\n".join("FAIL " + f for f in failures))
    sys.exit(1)
print("ci-select-stop-subset-test: ok")
