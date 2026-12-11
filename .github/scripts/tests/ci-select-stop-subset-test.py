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


def test_class(name, body="", attr=""):
    return f'namespace Darling.Tests;\n{attr}public class {name}\n{{\n    [Fact] public void Runs() {{ {body} }}\n}}\n'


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
    git("add", "-A")
    git("commit", "-qm", "base")
    git("update-ref", "refs/remotes/origin/dev", "HEAD")
    write(root, f"{STORAGE}/Retention.cs",
          "namespace S;\npublic static class Retention\n{\n    public static void Purge() { }\n    public static void BrandNewPurgeHelper() { }\n}\n")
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
        }, "lite": {}},
        "text_patterns": {"StorageReadTests": [f"{STORAGE}/**"]},
    }
    map_path = os.path.join(root, "test-map.json")
    with open(map_path, "w", encoding="utf-8") as fh:
        json.dump(test_map, fh)

    code, got, _notes = cs.stop_subset(root, "origin/dev", map_path, 10)
    check("exit code", code, 0)
    check("the subset in order, the Guard class left out", [(s, c, w) for s, c, w in got], [
        ("darling", "EditedTests", "own file changed"),
        ("darling", "StorageReadTests", "text pattern"),
        ("darling", "RetentionYieldTests", "covers a changed file"),
        ("darling", "SmallCoverTests", "covers a changed file"),
        ("darling", "WideCoverTests", "covers a changed file"),
        ("darling", "NamesOnlyTests", "names a changed symbol"),
    ])
    _c, capped, _n = cs.stop_subset(root, "origin/dev", map_path, 2)
    check("cap 2 keeps the first of the first two groups", [c for _s, c, _w in capped], ["EditedTests", "StorageReadTests"])
    check("the class named for a changed file leads the covering classes though it covers more files",
          [c for _s, c, w in cs.stop_subset(root, "origin/dev", map_path, 3)[1] if w == "covers a changed file"], ["RetentionYieldTests"])
    _c, nomap, _n = cs.stop_subset(root, "origin/dev", None, 10)
    check("without a map only the test file's and the symbol's classes", [c for _s, c, _w in nomap], ["EditedTests", "NamesOnlyTests"])

if failures:
    print("\n".join("FAIL " + f for f in failures))
    sys.exit(1)
print("ci-select-stop-subset-test: ok")
