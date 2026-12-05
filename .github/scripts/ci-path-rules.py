#!/usr/bin/env python3
"""Path rules for a pull request. The CI plan step (ci-plan-run.sh) runs this on the changed-file list before it plans, and
a broken rule fails the plan job, so `CI result` is red and the message says what to do.

The rules:

  1. deprecated/ is frozen. The Full Dashboard and the CLI Installer live there as one zip that nothing builds or tests, so a
     change under it reaches no user and no check. A pull request that changes a file under deprecated/ fails.
  2. CHANGELOG.md is written at release. The release builds its entries from the merge history, so a fix that edits the file
     conflicts with every other open pull request and is rewritten at the cut anyway. A pull request into dev that changes
     CHANGELOG.md fails unless its branch name starts with one of RELEASE_BRANCH_PREFIXES. A pull request into main is the
     release itself (check-pr-branch.yml holds its head to dev), so it is not checked.

Only a pull request is checked: a push to dev is already merged. A file list that could not be read holds one `unknown/`
path (ci-plan-run.sh), which no rule matches, so that run passes these rules and the plan runs every area.

A file name or a branch name comes from the pull request, so nothing from either is printed as it is: print_safe keeps a
fixed set of characters, which leaves no workflow command in the output.

Standard library only. Run: python -I .github/scripts/ci-path-rules.py --event pull_request --base dev --head-ref BRANCH --files-file FILE
"""
from __future__ import annotations

import argparse
import re
import sys

FROZEN_DIRS = ("deprecated/",)
RELEASE_ONLY_FILES = ("CHANGELOG.md",)
RELEASE_BRANCH_PREFIXES = ("release/", "docs/release-")
SHOWN_PATHS = 5


def print_safe(text: str) -> str:
    return re.sub(r"[^A-Za-z0-9._/@ -]", "?", text)[:200]


def broken_rules(event: str, base: str, head_ref: str, files: "list[str]") -> "list[tuple[str, str, list[str]]]":
    """Each broken rule as (title, message, the paths that broke it). An empty list means the change may go on."""
    if event != "pull_request":
        return []
    found = []
    frozen = sorted(f for f in files if f.startswith(FROZEN_DIRS))
    if frozen:
        found.append(("A frozen folder changed",
                      "deprecated/ is frozen: nothing builds, tests or ships it, so nothing under it is edited. Take the "
                      "change out of this pull request. deprecated/README.md says how to build that source from its zip.",
                      frozen))
    if base == "dev" and not head_ref.startswith(RELEASE_BRANCH_PREFIXES):
        release_only = sorted(f for f in files if f in RELEASE_ONLY_FILES)
        if release_only:
            found.append(("CHANGELOG.md changed outside a release",
                          "CHANGELOG.md is written at release, from the merge history. Take the change out of this pull "
                          "request and say what changed for a user on the pull request's 'Release note:' line. A release "
                          "notes branch is named release/... or docs/release-...",
                          release_only))
    return found


def main(argv: "list[str] | None" = None) -> int:
    parser = argparse.ArgumentParser(description="Fail a pull request that changes a frozen folder or a release-only file.")
    parser.add_argument("--event", required=True)
    parser.add_argument("--base", default="")
    parser.add_argument("--head-ref", default="")
    parser.add_argument("--files-file", required=True)
    args = parser.parse_args(argv)
    with open(args.files_file, "r", encoding="utf-8", errors="replace") as fh:
        files = [line.strip() for line in fh if line.strip()]
    found = broken_rules(args.event, args.base, args.head_ref, files)
    for title, message, paths in found:
        shown = ", ".join(print_safe(p) for p in paths[:SHOWN_PATHS])
        more = "" if len(paths) <= SHOWN_PATHS else " and %d more" % (len(paths) - SHOWN_PATHS)
        print("::error title=%s::%s Changed: %s%s" % (title, message, shown, more))
    if found:
        return 1
    print("path rules: %d changed file(s), no rule broken" % len(files))
    return 0


if __name__ == "__main__":
    sys.exit(main())
