#!/usr/bin/env python3
"""Checks for ci-select.py's reads detectors (#5961). Run: python -I .github/scripts/tests/ci-select-reads-test.py"""
import importlib.util
import os
import sys

here = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("cs", os.path.join(here, "..", "ci-select.py"))
cs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cs)

failures = []


def check(name, actual, expected):
    if actual != expected:
        failures.append(f"{name}: expected {expected!r}, got {actual!r}")


# --- reads_lite_path: what GuardStageScanner.ReadsALitePath answered -----------------------------------------------
for src in (
    'var p = "Lite/Services/X.cs";',
    'var p = @"..\\Lite\\Services\\X.cs";',
    'var p = Path.Combine(root, "Lite", "Mcp", "X.cs");',
    'var s = RepoFile.ReadRepoFile("Lite", "Analysis", "X.cs");',
    'var p = "Lite.Tests/DataStartBannerQueriesTabTests.cs";',
    'var p = "Lite/PerformanceMonitorLite.csproj";',
    'var p = "PerformanceMonitorLite.Tests";',
):
    check("reads lite: " + src, cs.reads_lite_path(src), True)
for src in (
    '// "Lite/Services/X.cs" in prose\nvar a = 1;',
    '/* "Lite/Services/X.cs" */ var a = 1;',
    'Assert.Contains("Lite: an unseeded store", head);',
    'var p = "Darling/Darling.Tests/X.cs";',
    'var p = "Delite/X.cs";',
):
    check("not lite: " + src, cs.reads_lite_path(src), False)

# --- a recursive enumeration from the repo root reads every Lite file without naming one ---------------------------
check("walk root var", cs.reads_lite_path(
    'var root = RepoRoot();\nvar f = Directory.EnumerateFiles(root, "*.cs", SearchOption.AllDirectories);'), True)
check("walk root call", cs.reads_lite_path(
    'var f = Directory.GetFiles(ParitySource.RepoRoot(), "*.csproj", SearchOption.AllDirectories);'), True)
check("walk options", cs.reads_lite_path(
    'string root = ParitySource.RepoRoot();\nvar o = new EnumerationOptions { RecurseSubdirectories = true };\n'
    'var f = Directory.EnumerateFiles(root, "*.props", o);'), True)
check("walk narrower than the root", cs.reads_lite_path(
    'var root = RepoRoot();\nvar f = Directory.EnumerateFiles(Path.Combine(root, "Darling"), "*.cs", SearchOption.AllDirectories);'), False)
check("walk top directory only", cs.reads_lite_path(
    'var root = RepoRoot();\nvar f = Directory.EnumerateFiles(root, "*.cs", SearchOption.TopDirectoryOnly);'), False)
check("walk in a comment", cs.reads_lite_path(
    'var root = RepoRoot();\n// Directory.EnumerateFiles(root, "*.cs", SearchOption.AllDirectories)\nvar a = 1;'), False)

# --- the walker: char literals, verbatim, raw and interpolated strings must not desynchronise it -------------------
check("char quote then path", cs.reads_lite_path('var q = \'"\'; var p = "Lite/X.cs";'), True)
check("char quote hides nothing", cs.reads_lite_path('var q = \'"\'; var a = 1; // "Lite/X.cs"'), False)
check("raw string", cs.reads_lite_path('var p = """Lite/Services/X.cs""";'), True)
check("interpolated hole is code, its literal is read", cs.reads_lite_path('var p = $"{Path.Combine(a, "Lite", "X")}";'), True)
check("verbatim with doubled quote", cs.reads_lite_path('var r = @"a""b"; var p = "Lite/X.cs";'), True)

# --- reads_darling_path: the Lite.Tests twin -----------------------------------------------------------------------
for src in (
    'var p = "Darling/PerformanceMonitor.Darling.Service/X.cs";',
    'var p = @"..\\Darling\\Darling.Tests\\X.cs";',
    'var p = "PerformanceMonitor.Darling.Viewer";',
    'var p = Path.Combine(root, "Darling", "Darling.Tests", "X.cs");',
    'var s = new[] { "Darling", "PerformanceMonitor.Darling.Viewer" };',
):
    check("reads darling: " + src, cs.reads_darling_path(src), True)
for src in (
    '// "Darling/PerformanceMonitor.Darling.Service/X.cs" in prose\nvar a = 1;',
    '/* "Darling/Darling.Tests/X.cs" */ var a = 1;',
    'Assert.Contains("Darling: an unseeded store", head);',
    'var p = "Lite/Services/X.cs";',
    'var p = "Lite.Tests/Darling.txt";',
):
    check("not darling: " + src, cs.reads_darling_path(src), False)
check("darling walk", cs.reads_darling_path(
    'var root = RepoRoot();\nvar f = Directory.EnumerateFiles(root, "*.cs", SearchOption.AllDirectories);'), True)

# --- test_classes_of_text: full names, own-body tests only, nesting, block namespaces -------------------------------
file_scoped = ("namespace Darling.Tests;\n\npublic sealed class AlphaTests\n{\n    [Fact]\n    public void A() { }\n}\n\n"
               "internal static class Helper\n{\n    public static string P() => \"Lite/X.cs\";\n}\n")
check("file-scoped namespace, helper skipped", cs.test_classes_of_text(file_scoped), ["Darling.Tests.AlphaTests"])
block = ("namespace Lite.Tests\n{\n    public sealed class Outer\n    {\n        [Fact]\n        public void A() { }\n\n"
         "        public sealed class InnerTests\n        {\n            [Theory]\n            public void B() { }\n        }\n    }\n}\n")
check("nested class does not take its enclosing tests", sorted(cs.test_classes_of_text(block)),
      ["Lite.Tests.Outer", "Lite.Tests.Outer+InnerTests"])
helper_only = "namespace N;\npublic class Outer\n{\n    public class Inner\n    {\n        [Fact]\n        public void B() { }\n    }\n}\n"
check("outer without its own test", cs.test_classes_of_text(helper_only), ["N.Outer+Inner"])
check("a test attribute in a comment is no test", cs.test_classes_of_text("namespace N;\npublic class C\n{\n    // [Fact]\n}\n"), [])

# --- reads_classes: file-level, both suites, on a throwaway tree ---------------------------------------------------
import tempfile

with tempfile.TemporaryDirectory() as root:
    def put(rel, text):
        path = os.path.join(root, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8", newline="") as fh:
            fh.write(text)

    put("Darling/Darling.Tests/ReaderTests.cs",
        'namespace Darling.Tests;\npublic sealed class ReaderTests\n{\n    [Fact]\n    public void A() { var p = "Lite/X.cs"; }\n}\n')
    put("Darling/Darling.Tests/PlainTests.cs",
        'namespace Darling.Tests;\npublic sealed class PlainTests\n{\n    [Fact]\n    public void A() { }\n}\n')
    # The attribute that used to mark a class is itself a "Lite" literal in a file: it must not be needed, and a class
    # that carries it but reads nothing is not in the set (this is what the hand-written roster got wrong).
    put("Darling/Darling.Tests/TaggedOnlyTests.cs",
        'namespace Darling.Tests;\n[Trait("Stage", "Other")]\npublic sealed class TaggedOnlyTests\n{\n    [Fact]\n    public void A() { }\n}\n')
    put("Lite.Tests/DarlingReaderTests.cs",
        'namespace Lite.Tests;\npublic sealed class DarlingReaderTests\n{\n    [Fact]\n    public void A() { var p = "Darling/X.cs"; }\n}\n')
    put("Lite.Tests/LiteOnlyTests.cs",
        'namespace Lite.Tests;\npublic sealed class LiteOnlyTests\n{\n    [Fact]\n    public void A() { var p = "Lite/X.cs"; }\n}\n')
    got = cs.reads_classes(root)
    check("darling suite reads lite", sorted(got["darling"]), ["Darling.Tests.ReaderTests"])
    check("lite suite reads darling", sorted(got["lite"]), ["Lite.Tests.DarlingReaderTests"])
    check("one suite only", cs.reads_classes(root, ("lite",))["darling"], set())

    # The class scan gives a reader the Reads trait with no attribute in the source.
    scanned = cs.scan_classes(root)
    check("scan_classes trait lite", "Reads=Lite" in scanned["darling"]["ReaderTests"], True)
    check("scan_classes no trait", "Reads=Lite" in scanned["darling"]["PlainTests"], False)
    check("scan_classes trait darling", "Reads=Darling" in scanned["lite"]["DarlingReaderTests"], True)

# --- runner log result lines: read by a string check, and the same tests are found as before (#12250) -----------------------------
# These are boundary checks of the old rule too: a well-formed log selects what it selected before.
RUNNER_LOG = ("xUnit.net v3 In-Process Runner v3.0\r\n"
              "    Lite.Tests.A.Fails [FAIL]\r\n"
              "      Lite.Tests.A.Printed [FAIL]\r\n"
              "    Lite.Tests.B.Case(x: 1) [FAIL]\r\n"
              "    Lite.Tests.B.Ok [PASS]\r\n"
              "    Lite.Tests.C.NoGap[FAIL]\r\n"
              "    Lite.Tests.D.Tab\t[FAIL]   \r\n"
              "    [FAIL]\r\n"
              "=== TEST EXECUTION SUMMARY ===\r\n"
              "   Lite.Tests  Total: 5, Errors: 0, Failed: 3, Skipped: 0, Not Run: 0, Time: 1.0s\r\n")
check("runner log: the failed tests of a well-formed log", sorted(cs.failed_tests_of_log(RUNNER_LOG)),
      ["Lite.Tests.A.Fails", "Lite.Tests.B.Case", "Lite.Tests.D.Tab"])
judged = [cs.judge_segment(seg) for seg in cs.runner_segments(RUNNER_LOG)]
check("runner log: a segment's failed names, passed names and counts",
      [(j["names"], sorted(j["passed"]), j["failed"], j["errors"]) for j in judged if j],
      [(["Lite.Tests.A.Fails", "Lite.Tests.B.Case", "Lite.Tests.D.Tab"], ["Lite.Tests.B.Ok"], 3, 0)])

# --- _log_lines: where a line ends and which colour codes go (#12290) ------------------------------------------------------------
LINE_ENDS = ["\n", "\r\n", "\r", "\x0b", "\x0c", "\x1c", "\x1d", "\x1e", "\x85", chr(0x2028), chr(0x2029)]
check("log lines: every line-ending character splits a line, and a tab or a unit separator does not",
      ([cs._log_lines("a" + end + "b") for end in LINE_ENDS if cs._log_lines("a" + end + "b") != ["a", "b"]],
       cs._log_lines("a\tb\x1fc")), ([], ["a\tb\x1fc"]))
check("log lines: the end of the text and blank lines",
      (cs._log_lines(""), cs._log_lines("a\nb\n"), cs._log_lines("\n"), cs._log_lines("a\n\nb"), cs._log_lines("a\r\r\nb")),
      ([], ["a", "b"], [""], ["a", "", "b"], ["a", "", "b"]))
BOM = chr(0xFEFF)
check("log lines: colour codes are removed, and a byte-order mark only at the start of a line",
      cs._log_lines("\x1b[31mred\x1b[0m plain \x1b[1;32mgreen\x1b[K\n" + BOM + "\x1b[33mx\x1b[0m\na" + BOM + "b"),
      ["red plain green", "x", "a" + BOM + "b"])
COLOURED = "\x1b[31m    Ns.Cls.One [FAIL]\x1b[0m\x0c\x1b[32m    Ns.Cls.Two [FAIL]\x1b[0m\r\n"
check("log lines: a line with colour codes that ends at a form feed gives its two lines without the codes, and both are result lines",
      (cs._log_lines(COLOURED), sorted(cs.failed_tests_of_log(COLOURED))), (["    Ns.Cls.One [FAIL]", "    Ns.Cls.Two [FAIL]"], ["Ns.Cls.One", "Ns.Cls.Two"]))

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("ci-select reads checks passed")
