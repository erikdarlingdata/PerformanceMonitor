#!/usr/bin/env python3
"""Fail a PR that lowers a standard without saying so in its body.

It reads `git diff <base>...<head>` and the PR body, never the source tree. The rules:
  removed-test  A [Fact] or [Theory] method goes and no file adds it again. Passes when the body names the method or its
                class. A file that adds at least as many test methods as it removes is a rewrite: printed, not failed.
  skip          A test gets `Skip = ...` on an attribute, or an `Assert.Skip(` that no `if`, `else` or `catch`
                guards. A guarded one is the same as `Assert.SkipWhen`, the normal form for a missing database or tool.
  warning       A NoWarn entry, a `#pragma warning disable` or a SuppressMessage is added.
  time-limit    A line in a test file changes only in one number, names a time limit, and the number goes up.
  quarantine    A line in .github/ci-quarantine.txt has no `#<issue>`. Only the issue number passes it.
A body line `Lowered on purpose: <what and why>` passes skip, warning and time-limit. HTML comments in the body do not
count, because GitHub hides them. The body arrives only through the PR_BODY environment variable.

Usage: standards-check.py <base-sha> <head-sha>
Exit 0: nothing lowered, or the body says so. Exit 1: one `::error` line for each finding.
"""
import os
import re
import subprocess
import sys
from collections import Counter, defaultdict

QUARANTINE = ".github/ci-quarantine.txt"
PATHS = ["*.cs", "*.csproj", "*.props", "*.targets", QUARANTINE]
# [ \t]* and not \s*: \s would cross the line break and accept an empty line followed by any text.
LOWERED = re.compile(r"^Lowered on purpose:[ \t]*\S", re.MULTILINE)
# GitHub hides an unterminated `<!--` through the end of the body, so it ends at \Z too.
HTML_COMMENT = re.compile(r"<!--.*?(?:-->|\Z)", re.DOTALL)
XML_COMMENT = re.compile(r"<!--.*?-->", re.DOTALL)
COMMENT_LINE = re.compile(r"^[ \t]*//.*$", re.MULTILINE)
HUNK = re.compile(r"^@@ -\d+(?:,(\d+))? \+\d+(?:,(\d+))? @@")

TEST = re.compile(r"^[ \t]*\[(?:Fact|Theory)\b", re.MULTILINE)
METHOD = re.compile(
    r"^[ \t]*(?:\[.*\][ \t]*)?(?:public|internal|private|protected|static|async)\b[^\n=;{]*?\b(\w+)\s*(?:<[^<>()\n]*>)?\s*\(",
    re.MULTILINE)
CLASS = re.compile(r"^([ \t]*)(?:\w+[ \t]+)*(?:class|record|struct)[ \t]+(\w+)", re.MULTILINE)
SKIP_ATTRIBUTE = re.compile(r'^[ \t]*\[(?:\[\]|"(?:\\.|[^"\\\n])*"|[^\]"])*?\bSkip\s*=(?!=)', re.MULTILINE)
SKIP_CALL = re.compile(r"\bAssert\.Skip\s*\(")
PRAGMA = re.compile(r"^[ \t]*#pragma warning disable\b([^\n/]*)", re.MULTILINE)
SUPPRESS = re.compile(r'\bSuppressMessage(?:Attribute)?\s*\(\s*"[^"\n]*"\s*,\s*"([^":\n]*)')
NOWARN = re.compile(r'<NoWarn\b[^>]*>([^<]*)</NoWarn>|\bNoWarn\s*=\s*"([^"]*)"')
NUMBER = re.compile(r"(?<![\w.#])\d[\d_]*(?:\.\d[\d_]*)?")
# A limit alone can be a number of rows.
TIME_LIMIT = re.compile(r"(?i:timeout|budget|deadline|patience|time_?limit|limit_?(?:ms|millis|sec|min))|(?i:limit).*\bTimeSpan\b|\bWaitAsync\(|\bCancelAfter\(")


class FileDiff:
    """One changed file: its old and new text, and the removed and added lines, all from the diff."""

    def __init__(self):
        self.old_path = self.path = None
        self.old, self.new, self.removed, self.added = [], [], [], []

    def is_test(self):
        return self.path.endswith(".cs") and "Tests" in self.path


def read_diff(base, head):
    # The large -U puts the whole of both versions in the diff. -M pairs a moved file with its old self.
    raw = subprocess.run(
        ["git", "-c", "core.quotepath=off", "diff", "-M", "-U1000000", "--no-color", "--no-ext-diff", "--no-textconv",
         "--src-prefix=a/", "--dst-prefix=b/", f"{base}...{head}", "--", *PATHS],
        check=True, capture_output=True,
    ).stdout.decode("utf-8", errors="replace")
    files, current, old_left, new_left = [], None, 0, 0
    for line in raw.split("\n"):
        line = line.rstrip("\r")
        if old_left > 0 or new_left > 0:
            mark, text = line[:1], line[1:].lstrip("\ufeff")
            if mark == "\\":
                continue
            if mark != "+":
                old_left -= 1
                current.old.append(text)
            if mark != "-":
                new_left -= 1
                current.new.append(text)
            if mark == "-":
                current.removed.append(text.strip())
            elif mark == "+":
                current.added.append(text.strip())
        elif line.startswith("diff --git "):
            current = FileDiff()
            files.append(current)
        elif line.startswith("--- "):
            current.old_path = path_of(line)
        elif line.startswith("+++ "):
            current.path = path_of(line) or current.old_path
        elif HUNK.match(line):
            old_count, new_count = HUNK.match(line).groups()
            old_left, new_left = int(old_count or 1), int(new_count or 1)
    # A binary file and a move without an edit have no hunk, so no path.
    return [f for f in files if f.path]


def path_of(line):
    name = line[4:].rstrip("\t").strip('"')
    return None if name == "/dev/null" else name[2:]


def last_before(pattern, text, position):
    name = "?"
    for match in pattern.finditer(text, 0, position):
        name = match.group(1)
    return name


def class_around(text, position):
    """The nearest type above `position` with a smaller indent: a nested helper above a test has the indent of the test."""
    indent = re.match(r"\s*", text[text.rfind("\n", 0, position) + 1:]).end()
    outer = [m.group(2) for m in CLASS.finditer(text, 0, position) if len(m.group(1)) < indent]
    return outer[-1] if outer else "?"


def test_methods(text):
    """{method name: class name} plus the count of each name."""
    counts, classes = Counter(), {}
    for match in TEST.finditer(text):
        method = METHOD.search(text, match.start())
        if method:
            counts[method.group(1)] += 1
            classes[method.group(1)] = class_around(text, match.start())
    return counts, classes


def is_guarded(text, position):
    """Whether the statement at `position` is under an `if`, `else` or `catch`: right after it, or anywhere in its block."""
    before = re.sub(r"/\*[^*]*\*/\s*$", "", text[:position]).rstrip()
    return follows_condition(before) or follows_condition(before_block(before))


def before_block(text):
    """The text before the innermost block that is still open at the end of `text`."""
    depth = 0
    for i in range(len(text) - 1, -1, -1):
        depth += {"}": 1, "{": -1}.get(text[i], 0)
        if depth < 0:
            return text[:i].rstrip()
    return ""


def follows_condition(before):
    before = re.sub(r"\s+//[^\n]*$", "", before)
    if before.endswith(")"):
        depth = 0
        for i in range(len(before) - 1, -1, -1):
            depth += {")": 1, "(": -1}.get(before[i], 0)
            if depth == 0:
                before = before[:i].rstrip()
                break
        return re.search(r"\b(?:if|catch|when)$", before) is not None
    return re.search(r"\b(?:else|catch)$", before) is not None


def skips(text):
    found = Counter()
    for match in SKIP_ATTRIBUTE.finditer(text):
        method = METHOD.search(text, match.end())
        found["Skip on " + (method.group(1) if method else "?")] += 1
    for match in SKIP_CALL.finditer(text):
        if not is_guarded(text, match.start()):
            found["Assert.Skip in " + last_before(METHOD, text, match.start())] += 1
    return found


def warnings_in_code(text):
    found = Counter()
    for match in PRAGMA.finditer(text):
        for code in re.split(r"[,\s]+", match.group(1).strip()):
            found["#pragma warning disable " + (code or "(all)")] += 1
    for match in SUPPRESS.finditer(text):
        found["SuppressMessage " + match.group(1)] += 1
    return found


def warnings_in_project(text):
    found = Counter()
    for match in NOWARN.finditer(text):
        for code in re.split(r"[;,\s]+", match.group(1) or match.group(2) or ""):
            if code and not code.startswith("$("):
                found["NoWarn " + code] += 1
    return found


def gained(files, read):
    """[(file, items)] that each file gained. An item another file lost is a move and does not count."""
    changes = [(f, read(f, f.new), read(f, f.old)) for f in files]
    lost = Counter()
    for _, new, old in changes:
        lost += old - new
    result = []
    for f, new, old in changes:
        more = new - old
        moved = more & lost
        lost -= moved
        if more - moved:
            result.append((f, sorted((more - moved).elements())))
    return result


def code_text(lines):
    return COMMENT_LINE.sub("", "\n".join(lines))


def read_skips(f, lines):
    return skips(code_text(lines)) if f.is_test() else Counter()


def read_warnings(f, lines):
    if f.path.endswith(".cs"):
        return warnings_in_code(code_text(lines))
    return warnings_in_project(XML_COMMENT.sub("", "\n".join(lines)))


def removed_tests(files, body):
    changes = []
    all_lost, all_gained = Counter(), Counter()
    for f in files:
        if not f.is_test():
            continue
        old, classes = test_methods(code_text(f.old))
        new, _ = test_methods(code_text(f.new))
        changes.append((f, old - new, new - old, classes))
        all_lost += old - new
        all_gained += new - old
    gone, fresh = all_lost - all_gained, all_gained - all_lost
    for f, lost, more, classes in changes:
        names = sorted(n for n in lost if gone[n] > 0)
        if not names:
            continue
        if sum(more[n] for n in more if fresh[n] > 0) >= sum(lost[n] for n in names):
            print(f"{f.path}: {len(names)} test methods renamed or rewritten: {short(names)}.")
            continue
        silent = [n for n in names if not (says(body, n) or says(body, classes[n]))]
        if silent:
            wanted = ", ".join(sorted({classes[n] for n in silent}))
            yield (f.path, "removed-test", f"removes {len(silent)} test methods that no file adds again: {short(silent)}",
                   f"`Tests removed: {wanted}: <why>`")


def says(body, name):
    return re.search(rf"\b{re.escape(name)}\b", body) is not None


def short(names):
    return ", ".join(names[:5]) + (f" and {len(names) - 5} more" if len(names) > 5 else "")


def raised_limits(files):
    for f in files:
        if not f.is_test():
            continue
        same = Counter(f.removed) & Counter(f.added)
        before = by_template(f.removed, same)
        after = by_template(f.added, same)
        for template, old_lines in before.items():
            for old, new in zip(old_lines, after.get(template, [])):
                changed = [(a, b) for a, b in zip(NUMBER.findall(old), NUMBER.findall(new)) if a != b]
                if len(changed) == 1 and number(changed[0][1]) > number(changed[0][0]):
                    yield (f.path, "time-limit", f"raises a time limit from {changed[0][0]} to {changed[0][1]}: {new[:120]}",
                           "`Lowered on purpose: <what and why>`")


def by_template(lines, same):
    left, result = Counter(same), defaultdict(list)
    for line in lines:
        if left[line] > 0:
            left[line] -= 1
        elif TIME_LIMIT.search(line) and not line.startswith("//"):
            result[NUMBER.sub("0", line)].append(line)
    return result


def number(text):
    return float(text.replace("_", ""))


def findings(files, body):
    yield from removed_tests(files, body)
    if not LOWERED.search(body):
        write = "`Lowered on purpose: <what and why>`"
        for f, items in gained(files, read_skips):
            yield f.path, "skip", f"adds a skipped test: {short(items)}", write
        for f, items in gained(files, read_warnings):
            yield f.path, "warning", f"turns a warning off: {short(items)}", write
        yield from raised_limits(files)
    for f in files:
        if f.path == QUARANTINE:
            for line in f.added:
                if line and not line.startswith("#") and not re.search(r"#\d+", line):
                    yield f.path, "quarantine", f"adds a line with no issue number: {line[:120]}", None


def escape(text, is_property=False):
    text = text.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
    return text.replace(":", "%3A").replace(",", "%2C") if is_property else text


def main():
    if len(sys.argv) != 3:
        print(__doc__)
        return 2
    body = HTML_COMMENT.sub("", os.environ.get("PR_BODY") or "")
    count = 0
    for path, rule, what, write in findings(read_diff(sys.argv[1], sys.argv[2]), body):
        count += 1
        fix = (f"If that is intended, add this line to the PR body: {write}." if write
               else "End the line in the file with ` | #<issue>`, the open issue for the test.")
        print(f"::error file={escape(path, True)}::[{rule}] " + escape(f"{path} {what}. {fix}"))
    print(f"Lowered standards not named in the PR body: {count}.")
    return 1 if count else 0


if __name__ == "__main__":
    sys.exit(main())
