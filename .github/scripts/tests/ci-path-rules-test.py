#!/usr/bin/env python3
"""Checks for ci-path-rules.py: a pull request that changes a file under deprecated/ fails, and so does a pull request into
dev that changes CHANGELOG.md from a branch that is not a release branch. Run: python -I .github/scripts/tests/ci-path-rules-test.py"""
import contextlib
import importlib.util
import io
import os
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("rules", os.path.join(here, "..", "ci-path-rules.py"))
rules = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rules)

failures = []


def check(name, actual, expected):
    if actual != expected:
        failures.append(f"{name}: expected {expected!r}, got {actual!r}")


def titles(event, base, head_ref, *files):
    return [title for title, _message, _paths in rules.broken_rules(event, base, head_ref, list(files))]


FROZEN = "A frozen folder changed"
CHANGELOG = "CHANGELOG.md changed outside a release"

check("a product file breaks no rule", titles("pull_request", "dev", "fix/1-x", "Lite/Services/A.cs"), [])
check("a file under deprecated/ fails", titles("pull_request", "dev", "fix/1-x", "deprecated/README.md"), [FROZEN])
check("deprecated/ fails beside other files", titles("pull_request", "dev", "fix/1-x", "Lite/A.cs", "deprecated/a.zip"), [FROZEN])
check("deprecated/ fails into main too", titles("pull_request", "main", "dev", "deprecated/README.md"), [FROZEN])
check("deprecated/ fails on a release branch too", titles("pull_request", "dev", "release/v9.9.9", "deprecated/README.md"), [FROZEN])
check("a folder that only ends in deprecated/ passes", titles("pull_request", "dev", "fix/1-x", "Lite/deprecated/A.cs"), [])
check("a file that only starts with the word passes", titles("pull_request", "dev", "fix/1-x", "deprecated-notes.md"), [])
check("CHANGELOG.md from a fix branch fails", titles("pull_request", "dev", "fix/1-x", "CHANGELOG.md", "Lite/A.cs"), [CHANGELOG])
check("CHANGELOG.md alone from a fix branch fails", titles("pull_request", "dev", "fix/1-x", "CHANGELOG.md"), [CHANGELOG])
check("CHANGELOG.md from a release branch passes", titles("pull_request", "dev", "release/v9.9.9", "CHANGELOG.md"), [])
check("CHANGELOG.md from a release notes branch passes", titles("pull_request", "dev", "docs/release-999-notes", "CHANGELOG.md"), [])
check("the release pull request into main passes", titles("pull_request", "main", "dev", "CHANGELOG.md", "Lite/A.cs"), [])
check("an archive page is not CHANGELOG.md", titles("pull_request", "dev", "fix/1-x", "docs/changelog/3.14.md"), [])
check("a nested CHANGELOG.md is not the root one", titles("pull_request", "dev", "fix/1-x", "tools/x/CHANGELOG.md"), [])
check("both rules report together", titles("pull_request", "dev", "fix/1-x", "CHANGELOG.md", "deprecated/a.zip"), [FROZEN, CHANGELOG])
check("a push is not checked", titles("push", "dev", "", "CHANGELOG.md", "deprecated/a.zip"), [])
check("a dispatch is not checked", titles("workflow_dispatch", "dev", "", "deprecated/a.zip"), [])
check("an unreadable file list passes", titles("pull_request", "dev", "fix/1-x", "unknown/changed-files-unavailable"), [])

check("a file name keeps no workflow command", rules.print_safe("deprecated/a\n::add-mask::x%0A"), "deprecated/a???add-mask??x?0A")


def run(head_ref, *files):
    with tempfile.TemporaryDirectory() as folder:
        path = os.path.join(folder, "changed.txt")
        with open(path, "w", encoding="utf-8", newline="\n") as fh:
            fh.write("\n".join(files) + "\n")
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = rules.main(["--event", "pull_request", "--base", "dev", "--head-ref", head_ref, "--files-file", path])
        return code, out.getvalue()


code, text = run("fix/1-x", "Lite/A.cs", "", "Darling/B.cs")
check("a clean list exits 0", code, 0)
check("a clean list says how many files it read", text.strip(), "path rules: 2 changed file(s), no rule broken")
code, text = run("fix/1-x", "deprecated/one\n::warning::two")
check("a frozen path exits 1", code, 1)
check("a frozen path prints one error line", [line[:8] for line in text.splitlines()], ["::error "])
many = ["deprecated/f%d.txt" % n for n in range(8)]
code, text = run("fix/1-x", *many)
check("a long list is cut", text.strip().endswith("and 3 more"), True)

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("ci-path-rules: all checks passed")
