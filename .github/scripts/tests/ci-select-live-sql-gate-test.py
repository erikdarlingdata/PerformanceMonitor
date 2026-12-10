#!/usr/bin/env python3
"""Checks that ci-select.py's gate rule knows the live SQL Server variables (#10276): a class whose file names a quoted
DARLING_TEST_SQL* literal carries Gate=Env, and map_select selects it, because the map shards never set the variable and so hold no
coverage edges for it. A class that names no such variable is not marked. Run: python -I .github/scripts/tests/ci-select-live-sql-gate-test.py"""
import datetime
import importlib.util
import os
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


SOURCE = "public sealed class {0}\n{{\n    [Fact]\n    public void Reads()\n    {{\n        {1}\n    }}\n}}\n"
FILES = {
    "Darling/Darling.Tests/LiveSqlSampleTests.cs": ("LiveSqlSampleTests", 'var h = Environment.GetEnvironmentVariable("DARLING_TEST_SQL");'),
    "Darling/Darling.Tests/LiveSqlAdminSampleTests.cs": ("LiveSqlAdminSampleTests", 'var p = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_PASSWORD");'),
    "Darling/Darling.Tests/PgRigSampleTests.cs": ("PgRigSampleTests", 'var c = Environment.GetEnvironmentVariable("DARLING_TEST_PG");'),
    "Darling/Darling.Tests/PlainSampleTests.cs": ("PlainSampleTests", "var x = 1;"),
}

with tempfile.TemporaryDirectory() as root:
    for rel, (cls, body) in FILES.items():
        path = os.path.join(root, *rel.split("/"))
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(SOURCE.format(cls, body))
    discovered = cs.scan_classes(root)

darling = discovered["darling"]
check("DARLING_TEST_SQL is a gate", cs.GATE_TRAIT in darling["LiveSqlSampleTests"], True)
check("DARLING_TEST_SQL_ADMIN_PASSWORD is a gate", cs.GATE_TRAIT in darling["LiveSqlAdminSampleTests"], True)
check("DARLING_TEST_PG alone is the map shards' own variable, not a gate", cs.GATE_TRAIT in darling["PgRigSampleTests"], False)
check("a class that names no gate variable is not marked", cs.GATE_TRAIT in darling["PlainSampleTests"], False)

TEST_MAP = {
    "schema": 1, "sha": "0" * 7, "built_at": datetime.datetime.now(datetime.timezone.utc).isoformat(), "tool": "synthetic",
    "files": ["Darling/Darling.Tests/LiveSqlSampleTests.cs", "Darling/Darling.Tests/LiveSqlAdminSampleTests.cs",
              "Darling/Darling.Tests/PgRigSampleTests.cs", "Darling/Darling.Tests/PlainSampleTests.cs",
              "Darling/PerformanceMonitor.Darling.Service/Svc.cs"],
    "classes": {"darling": {cls: {"own": i, "files": [], "seconds": 1.0} for i, (cls, _body) in enumerate(FILES.values())}},
    "text_patterns": {},
}


def pick(*changed):
    r = cs.map_select(TEST_MAP, list(changed), [], discovered, event="pull_request", base_ref="dev", max_age_days=None,
                      shared_dirs=())
    return r["full"], sorted(r["selected"]["darling"])


check("a change to a live SQL class's own file selects it",
      "LiveSqlSampleTests" in pick("Darling/Darling.Tests/LiveSqlSampleTests.cs")[1], True)
check("a change to a product file selects both live SQL classes (the map has no edge for them)",
      [c for c in pick("Darling/PerformanceMonitor.Darling.Service/Svc.cs")[1] if c.startswith("LiveSql")],
      ["LiveSqlAdminSampleTests", "LiveSqlSampleTests"])
check("a change to a product file leaves the plain class out",
      "PlainSampleTests" in pick("Darling/PerformanceMonitor.Darling.Service/Svc.cs")[1], False)

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("ci-select live SQL gate: all checks passed")
