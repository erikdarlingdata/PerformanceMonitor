#!/usr/bin/env python3
"""Checks for standards-check.py: a pull request that lowers a standard fails unless its body says so. Each check builds a
throwaway git repository with a base and a head commit, runs the script and compares its exit code and the rule it names.
Run: python -I .github/scripts/tests/standards-check-test.py [path of a script to test instead of ../standards-check.py]"""
import os
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
script = os.path.abspath(sys.argv[1]) if len(sys.argv) > 1 else os.path.join(here, "..", "standards-check.py")
failures = []
checks = 0

env = dict(os.environ)
env.update({
    "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com",
    "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com",
    "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_SYSTEM": os.devnull, "GIT_CONFIG_NOSYSTEM": "1",
    "PYTHONIOENCODING": "utf-8",
})
LOWERED = "Lowered on purpose: the reason."
A = "App.Tests/ATests.cs"
B = "App.Tests/BTests.cs"
PROJECT = "App/App.csproj"
QUARANTINE = ".github/ci-quarantine.txt"


def git(root, *args):
    p = subprocess.run(["git", "-c", "core.autocrlf=false", *args], cwd=root, env=env, capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError("git %s failed: %s %s" % (" ".join(args), p.stdout, p.stderr))
    return p.stdout.strip()


def commit(root, old, new):
    """Replaces the files of `old` (name to text) with those of `new` and commits. Returns the commit."""
    for name in old:
        if name not in new:
            os.remove(os.path.join(root, name))
    for name, text in new.items():
        path = os.path.join(root, name)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", newline="", encoding="utf-8") as f:
            f.write(text)
    git(root, "add", "-A")
    git(root, "commit", "-q", "--allow-empty", "-m", "c")
    return git(root, "rev-parse", "HEAD")


def check(name, before, after, rule=None, passes_with=None, fails_with=()):
    """`rule` None: the diff passes with an empty body. Else it fails with an empty body and with each body of
    `fails_with`, names that rule, and passes with the body `passes_with`."""
    global checks
    with tempfile.TemporaryDirectory(prefix="standards-check-") as root:
        git(root, "init", "-q", "-b", "dev")
        base = commit(root, {}, before)
        head = commit(root, before, after)
        bodies = [(b, rule) for b in ("", *fails_with)] + ([(passes_with, None)] if passes_with else [])
        for body, expected in bodies:
            checks += 1
            p = subprocess.run([sys.executable, "-I", script, base, head], cwd=root, env={**env, "PR_BODY": body},
                               capture_output=True, text=True, encoding="utf-8")
            errors = [line for line in p.stdout.splitlines() if line.startswith("::error")]
            ok = p.returncode == 0 and not errors if expected is None else (
                p.returncode == 1 and errors and all("[%s]" % expected in e for e in errors))
            if not ok:
                failures.append("%s, body %r: expected %s, got exit %d (%s)" % (
                    name, body, expected or "a pass", p.returncode, (p.stdout + p.stderr)[-300:]))


def test_class(name, *members):
    return "namespace N;\n\npublic class %s\n{\n%s}\n" % (name, "\n".join(members))


def fact(name, body="Assert.True(true);", attribute="[Fact]"):
    return "    %s\n    public void %s()\n    {\n        %s\n    }\n" % (attribute, name, body)


one, two, three = fact("One"), fact("Two"), fact("Three")
base_a = test_class("ATests", one, two, three)

# removed-test
check("a removed method", {A: base_a}, {A: test_class("ATests", one, two)}, "removed-test",
      "Three went.", ["Threes went.", "<!-- Three -->", LOWERED])
nested = base_a.replace("{\n", "{\n    private sealed class Fake\n    {\n    }\n\n", 1)
check("a removed method below a nested type", {A: nested}, {A: test_class("ATests", one, two)}, "removed-test",
      "Tests removed: ATests: the page is gone.", ["Tests removed: Fake: the page is gone."])
check("a removed class", {A: base_a, B: test_class("BTests", fact("Four"))}, {B: test_class("BTests", fact("Four"))},
      "removed-test", "ATests tested a deleted page.")
check("a method that only loses its attribute", {A: base_a},
      {A: test_class("ATests", one, two, three.replace("    [Fact]\n", ""))}, "removed-test", "Three is a helper.")
check("a renamed method", {A: base_a}, {A: test_class("ATests", one, two, fact("Third"))})
check("a method moved to another file", {A: base_a, B: test_class("BTests", fact("Four"))},
      {A: test_class("ATests", one, two), B: test_class("BTests", fact("Four"), three)})
check("a moved-in method does not cover a removed one", {A: base_a, B: test_class("BTests", fact("Four"), fact("Five"))},
      {A: test_class("ATests", one, two, fact("Four")), B: test_class("BTests", fact("Five"))}, "removed-test", "Three went.")
skipped = fact("Old", attribute='[Fact(Skip = "why")]')
loaded = "#pragma warning disable CA1001\n" + test_class("ATests", one, two, three, skipped)
check("a moved file", {A: loaded}, {"Other.Tests/ATests.cs": loaded})
check("a moved and edited file", {A: loaded}, {"Other.Tests/ATests.cs": loaded.replace("namespace N;", "namespace M;")})

# skip
check("Skip on an attribute", {A: base_a},
      {A: test_class("ATests", one, two, fact("Three", attribute='[Fact(Skip = "why")]'))}, "skip", LOWERED,
      ["Three", "Lowered on purpose:\nmore", "<!-- %s -->" % LOWERED])
check("Skip on the second line of an attribute", {A: base_a},
      {A: test_class("ATests", one, two, fact("Three", attribute='[Fact(\n        Skip = "why")]'))}, "skip", LOWERED)
check("Assert.Skip", {A: base_a}, {A: test_class("ATests", one, two, fact("Three", 'Assert.Skip("why");'))}, "skip", LOWERED)
check("SkipWhen and SkipUnless", {A: base_a}, {A: test_class(
    "ATests", one, two, fact("Three", 'Assert.SkipWhen(x, "no database");\n        Assert.SkipUnless(y, "none");'))})
check("Assert.Skip under a condition", {A: base_a}, {A: test_class(
    "ATests", one, two, fact("Three", 'if (Find("node") is null)\n        {\n            Assert.Skip("no node");\n        }'),
    fact("Four", 'if (x) Assert.Skip("no database");'),
    fact("Seven", 'if (x) // why\n        {\n            Assert.Skip("no database");\n        }'),
    fact("Six", 'if (Find("node") is null)\n        {\n            Assert.False(onCi, $"no {tool}");\n            Assert.Skip("no node");\n        }'),
    fact("Five", 'try { Run(); }\n        catch (E ex) when (ex.Code is 1)\n        {\n            /* why */\n            Assert.Skip("no");\n        }'))})
check("Assert.Skip after a condition", {A: base_a}, {A: test_class(
    "ATests", one, two, fact("Three", 'if (x)\n        {\n            Run();\n        }\n\n        Assert.Skip("why");'))}, "skip", LOWERED)
check("a constant named Skip", {A: base_a}, {A: base_a.replace("{\n", '{\n    private const string Skip = "none";\n', 1)})
check("a reworded skip", {A: loaded}, {A: loaded.replace('"why"', '"a better reason"')})

# warning
project = "<Project>\n  <PropertyGroup>\n    <NoWarn>$(NoWarn);CA1001</NoWarn>\n  </PropertyGroup>\n</Project>\n"
source = "namespace N;\n\npublic class C\n{\n    public int X;\n}\n"
check("a NoWarn entry", {PROJECT: project}, {PROJECT: project.replace("CA1001", "CA1001;CA1002")}, "warning", LOWERED)
check("a removed NoWarn entry", {PROJECT: project}, {PROJECT: project.replace(";CA1001", "")})
check("a pragma", {"App/C.cs": source}, {"App/C.cs": "#pragma warning disable CS0649 // why\n" + source}, "warning", LOWERED)
check("SuppressMessage", {"App/C.cs": source},
      {"App/C.cs": source.replace("    public", '    [SuppressMessage("Design", "CA1051:Fields")]\n    public')},
      "warning", LOWERED)
check("a pragma restore", {"App/C.cs": source}, {"App/C.cs": "#pragma warning restore CS0649\n" + source})

# time-limit
wait = test_class("ATests", fact("One", "var timeout = TimeSpan.FromSeconds(30);"), two, three)
check("a raised timeout", {A: wait}, {A: wait.replace("(30)", "(60)")}, "time-limit", LOWERED)
for call in ("await task.WaitAsync(TimeSpan.FromSeconds(30));", "source.CancelAfter(TimeSpan.FromSeconds(30));"):
    waits = test_class("ATests", fact("One", call), two, three)
    check("a longer wait: " + call, {A: waits}, {A: waits.replace("(30)", "(60)")}, "time-limit", LOWERED)
check("a lowered timeout", {A: wait}, {A: wait.replace("(30)", "(20)")})
check("a raised number that is no limit", {A: base_a.replace("true", "x == 30")}, {A: base_a.replace("true", "x == 60")})
sql = test_class("ATests", fact("One", 'Assert.Contains("LIMIT 50", sql);'), two, three)
check("a raised SQL row limit", {A: sql}, {A: sql.replace("50", "5000")})
rows = test_class("ATests", fact("One", "await ReadAsync(limit: 2);"), two, three)
check("a raised row argument", {A: rows}, {A: rows.replace("2)", "3)")})
limit = test_class("ATests", fact("One", "var slowLimit = TimeSpan.FromSeconds(30);"), two, three)
check("a raised limit with a time", {A: limit}, {A: limit.replace("(30)", "(60)")}, "time-limit", LOWERED)
unit = test_class("ATests", "    private const long StepLimitMs = 1000;\n", one, two, three)
check("a raised limit with its unit in the name", {A: unit}, {A: unit.replace("1000", "10000")}, "time-limit", LOWERED)
check("a raised timeout outside the tests", {"App/C.cs": wait}, {"App/C.cs": wait.replace("(30)", "(60)")})

# quarantine
header = "# One test per line\n"
entry = "N.ATests.One | 123 | 2026-01-01T00:00:00Z"
check("a quarantine line with no issue", {QUARANTINE: header}, {QUARANTINE: header + entry + "\n"}, "quarantine",
      fails_with=[LOWERED])
check("a quarantine line with an issue", {QUARANTINE: header}, {QUARANTINE: header + entry + " | #12\n# a comment\n"})

for failure in failures:
    print("FAIL " + failure)
print("standards-check-test: %d checks, %d failed" % (checks, len(failures)))
sys.exit(1 if failures else 0)
