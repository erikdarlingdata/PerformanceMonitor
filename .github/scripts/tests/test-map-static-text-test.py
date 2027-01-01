#!/usr/bin/env python3
"""Checks for test-map.py's static string edges (#14544).
Run: python -I .github/scripts/tests/test-map-static-text-test.py

Coverage credits a static field's initializer to the first class of the process that touches the type. build_map() runs here
over a small checkout where OneTests was seen in Shared.cs and Reader.cs and TwoTests only in Reader.cs, whose static string
is built from Shared. ci-select.py's map_select() then says what a change to Shared.cs runs."""
import importlib.util
import os
import sys
import tempfile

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


SHARED = "Darling/Proj/Shared.cs"
READER = "Darling/Proj/Reader.cs"
PART = "Darling/Proj/Reader.Part.cs"


def build(reader, extra=None, one=(SHARED, READER)):
    """The map of a checkout where Reader's body is `reader` and `extra` holds more files."""
    with tempfile.TemporaryDirectory(prefix="test-map-static-text-") as root:
        sources = {
            SHARED: 'namespace Proj { public static class Shared { public const string Text = "a"; public static string Get() => Text; } }\n',
            READER: "namespace Proj { public static partial class Reader { %s } }\n" % reader,
            "Lite/LiteA.cs": "namespace Lite { public static class LiteA { } }\n",
            "Lite.Tests/LiteATests.cs": "namespace Lite.Tests;\npublic class LiteATests { }\n",
        }
        for cls in ("OneTests", "TwoTests"):
            sources[f"Darling/Darling.Tests/{cls}.cs"] = "namespace Darling.Tests;\npublic class %s { }\n" % cls
        sources.update(extra or {})
        for rel, text in sources.items():
            os.makedirs(os.path.dirname(os.path.join(root, rel)), exist_ok=True)
            with open(os.path.join(root, rel), "w", encoding="utf-8") as handle:
                handle.write(text)

        def shard(suite, prefix, seen):
            rows = {prefix + cls: {"files": list(files), "seconds": 1.0, "tests": 1, "skipped": 0, "seen": True}
                    for cls, files in seen.items()}
            return [{"suite": suite, "classes": rows, "listed": sorted(rows), "tests_exit": 0}]

        shards = {"darling": shard("darling", "Darling.Tests.", {"OneTests": one, "TwoTests": [READER]}),
                  "lite": shard("lite", "Lite.Tests.", {"LiteATests": ["Lite/LiteA.cs"]})}
        return TM.build_map(root, sorted(sources), shards, "0" * 40, "2026-12-31T00:00:00Z", "test", 25)[0]


def runs(test_map, changed=SHARED):
    """The Darling classes a change to `changed` runs, or "FULL"."""
    found = {suite: {c: set() for c in classes} for suite, classes in test_map["classes"].items()}
    sel = CS.map_select(test_map, [changed], [], found, event="pull_request", base_ref="dev", max_age_days=None)
    return "FULL" if sel["full"] else sorted(sel["selected"].get("darling", []))


ONE, BOTH = ["OneTests"], ["OneTests", "TwoTests"]
FIELD = "public static readonly string Sql = %s;"

check("a builder method that calls Shared", runs(build(FIELD % "Build()" + " static string Build() { return Shared.Get(); }")), BOTH)
check("a builder that a builder calls", runs(build(FIELD % "A()" + " static string A() => B(); static string B() => Shared.Get();")), BOTH)
check("builders that call each other end", runs(build(FIELD % "A()" + " static string A() => B(); static string B() => A();")), ONE)
check("a const string", runs(build(FIELD % '"x" + Shared.Text')), BOTH)
check("a property initializer", runs(build("public static string Sql { get; } = Shared.Text;")), BOTH)
check("a builder property with an arrow", runs(build(FIELD % '"a" + Part' + " private static string Part => Shared.Get();")), BOTH)
check("a builder property with a getter", runs(build(FIELD % "Part" + " static string Part { get { return Shared.Get(); } }")), BOTH)
check("code after a builder property", runs(build(FIELD % "Part" + " static string Part { get { return null; } } static string Other() => Shared.Get();")), ONE)
check("an interpolation hole", runs(build(FIELD % '$"select {Shared.Text}"')), BOTH)
check("a hole after an escaped brace and a nested string", runs(build(FIELD % '$@"{{x}} "" {(1 > 0 ? "}" : Shared.Text)}"')), BOTH)
check("a hole of a raw string", runs(build(FIELD % '$$"""\n { "a": {{Shared.Text}} }\n """')), BOTH)
check("a name after a string that holds a semicolon", runs(build(FIELD % '"a;" + Shared.Text')), BOTH)

check("plain string text", runs(build(FIELD % '"Shared.Text"')), ONE)
check("verbatim and raw string text", runs(build(FIELD % '@"\\" + """\n "Shared.Text" {Shared.Text}\n """')), ONE)
check("text beside a hole, and escaped braces", runs(build(FIELD % '$"Shared.Text {{Shared.Text}} {1}"')), ONE)
check("single braces of a raw string with two dollars", runs(build(FIELD % '$$"""{Shared.Text}"""')), ONE)
check("comments", runs(build(FIELD % '/* Shared.Text */ "a" // Shared.Text\n')), ONE)
check("code outside the initializer", runs(build(FIELD % '"a"' + " static string Other() => Shared.Get();")), ONE)
check("the method of another type in the file", runs(build(FIELD % "Build()" + " static string Build() => null; "
                                                          "class Inner { static string Build() => Shared.Get(); }")), ONE)

part = {PART: "namespace Proj { public static partial class Reader { static string Build() => Shared.Get(); } }\n"}
check("a builder in a partial file", runs(build(FIELD % "Build()", part)), BOTH)
field = {PART: "namespace Proj { public static partial class Reader { const string Part = Shared.Text; } }\n"}
check("a field in a partial file", runs(build(FIELD % "Part", field)), BOTH)
check("the partial file that holds the builder", runs(build(FIELD % "Build()", part, (SHARED, READER, PART)), PART), BOTH)
twin = {"Lite/Lite.csproj": "<Project />\n", "Darling/Proj/Proj.csproj": "<Project />\n",
        "Lite/Reader.cs": "namespace Lite { static class Reader { static string Build() => Shared.Get(); } }\n"}
check("a type of the same name in another project", runs(build(FIELD % "Build()", twin)), ONE)

step = {"Darling/Proj/Middle.cs": "namespace Proj { static class Middle { public static readonly string Text = Shared.Text; } }\n"}
check("one step only", runs(build(FIELD % "Middle.Text", step)), ONE)
many = {f"Darling/Proj/Shared.{i}.cs": "namespace Proj { public static partial class Shared { } }\n" for i in range(TM.MAX_MEMBER_FILES)}
check("a type declared in too many files", runs(build(FIELD % "Shared.Text", many)), ONE)
check("a file no class reaches still runs everything", runs(build(FIELD % "Shared.Text", None, (READER,))), "FULL")

TM.MAX_STATIC_TEXT_CLASSES = 2
check("a file as many classes as the limit were seen in", runs(build(FIELD % "Shared.Text")), BOTH)
TM.MAX_STATIC_TEXT_CLASSES = 1
check("a file over the limit", runs(build(FIELD % "Shared.Text")), ONE)

if failures:
    print("\n".join("FAIL " + f for f in failures))
    sys.exit(1)
print("test-map-static-text-test: all checks passed")
