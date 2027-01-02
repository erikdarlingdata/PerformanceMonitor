#!/usr/bin/env python3
"""Checks for ci-select.py's rung-only rule (#11437). Run: python -I .github/scripts/tests/ci-rung-rule-test.py

The fixtures are small copies of the two files with the shapes of #11306 (V355), #11517 (V360) and #11270 (V354): a migration entry
at the end of the ladder and the version constant. Each fall-back case
edits one thing the rule must not skip."""
import difflib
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


MIG, VER = cs.RUNG_MIGRATIONS, cs.RUNG_VERSION

VERSIONS = {"GrantHourlyRollup.Version": 354, "QueryStatsCollectionCoveringIndex.Version": 355,
            "PickHourlyRollup.Version": 357, "CollectionLogDaily.Version": 359, "PlanRegressionDailyPartitions.Version": 360,
            "Old.Version": 100}


def resolve(side, expr):
    expr = expr.strip()
    return int(expr) if expr.isdigit() else VERSIONS.get(expr)


def migrations(top, entries=(), decls=(), helper='return "a";', old_comment="/* V354 */"):
    """PgMigrations.cs with `top` as its newest class, then `entries` new rungs and `decls` new V<n>Sql declarations."""
    lines = ["namespace X;", "public static class PgMigrations", "{"]
    for n, body in decls:
        lines += [f"    /// <summary>V{n}.</summary>", f'    private static readonly string V{n}Sql = @"{body}', 'SELECT ""x"";";', ""]
    lines += ['    private static readonly string V302Sql = @"CREATE INDEX a ON t(b);', 'SELECT ""y"";";', "",
              "    public static IReadOnlyList<Migration> Scripts { get; } = new[]", "    {",
              '        new Migration(1, "one", V1Sql),', f"        {old_comment}",
              f'        new Migration({top}.Version, "grant", {top}.MigrationSql),']
    for e in entries:
        lines += [f"        /* {e} comment */", f'        new Migration({e}.Version, "n", {e}.MigrationSql),']
    lines += ["    };", "", f"    private static string Helper() {{ {helper} }}", "}", ""]
    return "\n".join(lines)


def storage(expr):
    return "namespace X;\n/// <summary>Latest.</summary>\npublic static class StorageVersion\n{\n    public const int SchemaVersion = " + expr + ";\n}\n"


def udiff(a, b):
    return "\n".join(difflib.unified_diff(a.split("\n"), b.split("\n"), "a", "b", n=0, lineterm=""))


def run(base, head, changed=None):
    """rung_rule over base and head dicts keyed by the two files."""
    diffs = {f: udiff(base[f], head[f]) for f in base if base[f] != head[f]}
    res = cs.rung_rule(changed if changed is not None else sorted(diffs), diffs, base, head, resolve)
    return res


def pair(top, new, decls=()):
    """A whole rung PR: the files at `top`, and at `new` with its entry and constant."""
    base = {MIG: migrations(top), VER: storage(f"{top}.Version")}
    head = {MIG: migrations(top, [new], decls), VER: storage(f"{new}.Version")}
    return base, head


# The three shapes: V355 (#11306), V360 (#11517) and V354 (#11270).
for label, top, new in (
        ("#11306", "GrantHourlyRollup", "QueryStatsCollectionCoveringIndex"),
        ("#11517", "CollectionLogDaily", "PlanRegressionDailyPartitions"),
        ("#11270", "Old", "GrantHourlyRollup")):
    b, h = pair(top, new)
    r = run(b, h)
    check(f"{label} passes", (r["ok"], r["reason"]), (True, ""))
    check(f"{label} names the rung", r["versions"], [VERSIONS[f"{new}.Version"]])
    check(f"{label} files", sorted(r["files"]), sorted([MIG, VER]))

# A rung with its own V<n>Sql declaration and a literal version.
b, h = pair("GrantHourlyRollup", "QueryStatsCollectionCoveringIndex",
            decls=[(356, "ALTER TABLE t ADD COLUMN c int;")])
r = run(b, h)
check("a V<n>Sql declaration above the base's highest passes", r["ok"], True)

# A PR with one of the two files only: a comment added at the end of the ladder.
b, h = pair("GrantHourlyRollup", "QueryStatsCollectionCoveringIndex")
r = run(b, {**b, MIG: b[MIG].replace("    };", "        /* a note */\n    };")})
check("a comment added at the end of the ladder passes", (r["ok"], r["versions"]), (True, []))

# Fall back: an edited old rung (the entry's name changes).
fb = {MIG: h[MIG].replace('new Migration(1, "one", V1Sql)', 'new Migration(1, "uno", V1Sql)')}
r = run(b, {**h, **fb})
check("an edited old rung falls back", (r["ok"], "removes a line" in r["reason"]), (False, True))

# Fall back: an edited helper.
r = run(b, {**h, MIG: h[MIG].replace('return "a";', 'return "b";')})
check("an edited helper falls back", r["ok"], False)

# Fall back: the version constant names the wrong rung.
r = run(b, {**h, VER: storage("GrantHourlyRollup.Version")})
check("a version constant on the wrong rung falls back", (r["ok"], r["reason"]), (False, "SchemaVersion does not name the newest added rung"))
r = run(b, {**h, VER: storage("PickHourlyRollup.Version")})
check("a version constant above the added rung falls back", r["ok"], False)
r = run(b, {**h, VER: storage("QueryStatsCollectionCoveringIndex.Version").replace("Latest", "Newest")})
check("a StorageVersion edit beside the constant falls back", r["ok"], False)
r = run(b, {**h, VER: b[VER]})
check("a rung with no version change falls back", r["ok"], False)

# Fall back: an added entry that is not above the base's highest, and an entry not at the end.
r = run(b, {**h, MIG: migrations("GrantHourlyRollup", ["Old"]), VER: storage("Old.Version")})
check("an entry below the base's highest falls back", r["ok"], False)
moved = h[MIG].replace('        new Migration(1, "one", V1Sql),\n', '        new Migration(1, "one", V1Sql),\n        new Migration(QueryStatsCollectionCoveringIndex.Version, "n", QueryStatsCollectionCoveringIndex.MigrationSql),\n', 1)
moved = moved.replace('        /* QueryStatsCollectionCoveringIndex comment */\n        new Migration(QueryStatsCollectionCoveringIndex.Version, "n", QueryStatsCollectionCoveringIndex.MigrationSql),\n', "")
r = run(b, {**h, MIG: moved})
check("an entry in the middle of the ladder falls back", r["ok"], False)

# Fall back: code added beside the ladder, and an addition inside a string.
r = run(b, {**h, MIG: h[MIG].replace("    private static string Helper()", "    public const int Extra = 1;\n    private static string Helper()")})
check("added code that is not a declaration of the rung falls back", r["ok"], False)
inside = h[MIG].replace("CREATE INDEX a ON t(b);", "CREATE INDEX a ON t(b);\n/* added */")
r = run(b, {**h, MIG: inside})
check("a line added inside an existing string falls back", r["ok"], False)

# Unsure answers no: a file's text is missing, no rung file changed.
r = cs.rung_rule([MIG], {}, b, h, resolve)
check("no diff text falls back", r["ok"], False)
r = cs.rung_rule(["Lite/Foo.cs"], {}, b, h, resolve)
check("no rung file changed is not a rung change", r["ok"], False)

# map_select: with a rung, the two files select no class by the map's edges, and the fixed classes run.
test_map = {"schema": 1, "sha": "x", "built_at": "2026-12-01T00:00:00Z", "tool": "t",
            "files": [MIG, VER, "Darling/Other.cs"],
            "classes": {"darling": {"WalkedTests": {"own": 9, "files": [0, 1]}, "OtherTests": {"own": 9, "files": [2]},
                                    "RungTests": {"own": 9, "files": []}},
                        "lite": {}},
            "text_patterns": {}}
test_map["files"] += ["Darling/Darling.Tests/X.cs"]
test_map["classes"]["darling"]["WalkedTests"]["own"] = 3
test_map["classes"]["darling"]["OtherTests"]["own"] = 3
test_map["classes"]["darling"]["RungTests"]["own"] = 3
disc = {"darling": {"WalkedTests": set(), "OtherTests": set(), "RungTests": set()}, "lite": {}}
now = cs._parse_time("2026-12-02T00:00:00Z")
kw = dict(event="pull_request", base_ref="dev", now=now, listed=None)
plain = cs.map_select(test_map, [MIG, VER], [], disc, **kw)
check("without the rung rule the files walk the map", plain["selected"]["darling"], ["WalkedTests"])
ruled = cs.map_select(test_map, [MIG, VER], [], disc, rung={"files": [MIG, VER], "classes": {"darling": ["RungTests"]}}, **kw)
check("with the rung rule the fixed classes run and the walk does not", ruled["selected"]["darling"], ["RungTests"])
mixed = cs.map_select(test_map, [MIG, VER, "Darling/Other.cs"], [], disc,
                      rung={"files": [MIG, VER], "classes": {"darling": ["RungTests"]}}, **kw)
check("another file of the change still walks the map", mixed["selected"]["darling"], ["OtherTests", "RungTests"])

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("ci-select rung rule: all checks passed")
