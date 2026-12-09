#!/usr/bin/env python3
"""Fail a PR that adds more than 5 test methods net without a stated reason (#11107).

Net means [Fact] and [Theory] attribute lines added minus those removed, over
`git diff <base>...<head>`, in .cs files whose path names a test project or test file
(any path containing "Tests"). A PR over the limit passes when its body has a line that
starts `Tests added:` followed by a reason.

The PR body arrives only through the PR_BODY environment variable. Nothing here executes
or interpolates it.

Usage: test-count-check.py <base-sha> <head-sha>
Exit 0: within the limit, or over it with a stated reason. Exit 1: over it, no reason.
"""
import os
import re
import subprocess
import sys

LIMIT = 5
ADDED = re.compile(r"^\+\s*\[(Fact|Theory)\b")
REMOVED = re.compile(r"^-\s*\[(Fact|Theory)\b")
# [ \t]* and not \s*: \s would cross the line break and accept an empty `Tests added:` line
# followed by any text on the next one.
REASON = re.compile(r"^Tests added:[ \t]*\S", re.MULTILINE)


def git(*args):
    return subprocess.run(
        ["git", "-c", "core.quotepath=off", *args],
        check=True, capture_output=True, encoding="utf-8", errors="replace",
    ).stdout


def test_files(base, head):
    # --no-renames lists a moved file as a delete plus an add, so its attributes cancel out.
    out = git("diff", "--no-renames", "--name-only", "-z", f"{base}...{head}", "--", "*.cs")
    return [p for p in out.split("\0") if p and "Tests" in p]


def net_added(base, head):
    added = removed = 0
    for path in test_files(base, head):
        for line in git("diff", "--no-renames", "-U0", f"{base}...{head}", "--", path).splitlines():
            if ADDED.match(line):
                added += 1
            elif REMOVED.match(line):
                removed += 1
    return added, removed


def main():
    if len(sys.argv) != 3:
        print(__doc__)
        return 2
    base, head = sys.argv[1], sys.argv[2]
    body = os.environ.get("PR_BODY") or ""
    added, removed = net_added(base, head)
    net = added - removed
    print(f"Test methods: +{added} -{removed}, net {net} (limit {LIMIT}).")
    if net <= LIMIT:
        return 0
    if REASON.search(body):
        print("Over the limit, and the PR body has a `Tests added:` line.")
        return 0
    print(
        f"::error::This PR adds {net} test methods net, over the limit of {LIMIT}. "
        "Add a line to the PR body that starts `Tests added: <why>`, or cut tests."
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
