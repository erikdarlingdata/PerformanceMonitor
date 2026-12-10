#!/usr/bin/env python3
"""Path rules for a pull request. The CI plan step (ci-plan-run.sh) runs this on the changed-file list before it plans, and
a broken rule fails the plan job, so `CI result` is red and the message says what to do.

The rule: deprecated/ is frozen. The Full Dashboard and the CLI Installer live there as one zip that nothing builds or tests,
so a change under it reaches no user and no check. A pull request that changes a file under deprecated/ fails, whatever its
base or branch. The match ignores case, because a Windows or macOS checkout puts Deprecated/ and deprecated/ in one folder.

Only a pull request is checked: a push to dev is already merged. A file list that could not be read (the API call failed)
holds one `unknown/` path (ci-plan-run.sh), which no rule matches, so that run passes these rules and the plan runs every
area. A list of 3000 or more lines is not read that way: the plan gets the `unknown/` path, but these rules get the full list
(#10838). The list carries a renamed file's old path (`previous_filename`) as well as its new one, so a rename out of
deprecated/ is caught. A list cut at the API's cap of 3000 files can still miss a file past the cap.

A file name comes from the pull request, so nothing from it is printed as it is: print_safe keeps a fixed set of
characters, which leaves no workflow command in the output.

Standard library only. Run: python -I .github/scripts/ci-path-rules.py --event pull_request --base dev --head-ref BRANCH --files-file FILE
"""
from __future__ import annotations

import argparse
import re
import sys

FROZEN_DIRS = ("deprecated/",)
SHOWN_PATHS = 5


def print_safe(text: str) -> str:
    return re.sub(r"[^A-Za-z0-9._/@ -]", "?", text)[:200]


def broken_rules(event: str, base: str, head_ref: str, files: "list[str]") -> "list[tuple[str, str, list[str]]]":
    """Each broken rule as (title, message, the paths that broke it). An empty list means the change may go on."""
    if event != "pull_request":
        return []
    found = []
    frozen = sorted(f for f in files if f.casefold().startswith(FROZEN_DIRS))
    if frozen:
        found.append(("A frozen folder changed",
                      "deprecated/ is frozen: nothing builds, tests or ships it, so nothing under it is edited. Take the "
                      "change out of this pull request. deprecated/README.md says how to build that source from its zip.",
                      frozen))
    return found


def main(argv: "list[str] | None" = None) -> int:
    parser = argparse.ArgumentParser(description="Fail a pull request that changes a file in a frozen folder.")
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
