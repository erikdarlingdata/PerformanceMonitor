#!/usr/bin/env python3
"""Checks for firstcall-known-misses.py (#11715). Run: python -I .github/scripts/tests/firstcall-known-misses-test.py

No check talks to GitHub: a fake `gh` first on PATH answers `gh api repos/<repo>/issues/<n> --jq .state` from the FAKE_GH_STATES table
and logs every call to FAKE_GH_LOG. The rows are shaped like the three nightly reports (a Darling row has Label, Tool, ms and miss, a Viewer
row has a Label and a Page, and a Lite row has only Tool and Ms)."""
import json
import os
import stat
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
script = os.path.join(here, "..", "firstcall-known-misses.py")
failures = []

if not os.path.exists(script):
    print("firstcall-known-misses.py: the script does not exist, so none of the checks below can pass")
    sys.exit(1)

work = tempfile.mkdtemp(prefix="fcmiss-")
bin_dir = os.path.join(work, "bin")
os.makedirs(bin_dir)
fake = os.path.join(bin_dir, "fake_gh.py")
with open(fake, "w", encoding="utf-8", newline="\n") as fh:
    fh.write("import json, os, sys\n"
             "open(os.environ['FAKE_GH_LOG'], 'a').write(' '.join(sys.argv[1:]) + '\\n')\n"
             "n = sys.argv[2].rsplit('/', 1)[1]\n"
             "state = json.loads(os.environ['FAKE_GH_STATES']).get(n, 'error')\n"
             "if state == 'error':\n"
             "    sys.stderr.write('gh: Server Error (HTTP 500)\\n'); sys.exit(1)\n"
             "print(state)\n")
if os.name == "nt":
    with open(os.path.join(bin_dir, "gh.cmd"), "w", newline="\r\n") as fh:
        fh.write(f'@"{sys.executable}" "{fake}" %*\n')
else:
    path = os.path.join(bin_dir, "gh")
    with open(path, "w", newline="\n") as fh:
        fh.write(f'#!/bin/sh\nexec "{sys.executable}" "{fake}" "$@"\n')
    os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR)

JOB = "darling-first-call-budget"


def check(name, actual, expected):
    if actual != expected:
        failures.append(f"{name}: expected {expected!r}, got {actual!r}")


def run(rows, entries, states, job=JOB, **report_extra):
    """Run the script on a report of `rows` and a list of `entries`; return (exit code, output lines, gh calls)."""
    report = dict({"budget_ms": 2000, "scale": 1, "rows": rows}, **report_extra)
    rpath, lpath, log = (os.path.join(work, n) for n in ("report.json", "list.json", "gh.log"))
    json.dump(report, open(rpath, "w"))
    json.dump({"entries": entries}, open(lpath, "w"))
    open(log, "w").close()
    env = dict(os.environ, PATH=bin_dir + os.pathsep + os.environ["PATH"], FAKE_GH_STATES=json.dumps(states), FAKE_GH_LOG=log,
               GITHUB_REPOSITORY="o/r")
    done = subprocess.run([sys.executable, "-I", script, "--job", job, "--report", rpath, "--list", lpath],
                          capture_output=True, text=True, env=env, timeout=120)
    return done.returncode, done.stdout.splitlines(), open(log).read().splitlines()


def row(label, ms, tool=None, miss=None, status="data", page=None):
    return {"Label": label, "Tool": tool or label, "Page": page, "ms": ms, "Status": status, "miss": ms > 2000 if miss is None else miss}


def entry(tool, issue, job=JOB, **extra):
    return dict({"job": job, "tool": tool, "issue": issue, "note": "n"}, **extra)


def lines(out, kind):
    return [x for x in out if x.startswith(f"::{kind} ")]


# A miss no entry covers fails the job, with one error line naming the row.
code, out, _ = run([row("get_a", 7000), row("get_b", 500)], [], {})
check("an unlisted miss fails", code, 1)
check("an unlisted miss: one error naming the row", [("get_a took 7000 ms" in x) for x in lines(out, "error")], [True])

# A miss under an entry whose issue is open passes, and an in-bar row needs no entry.
code, out, _ = run([row("get_a", 7000), row("get_b", 500)], [entry("get_a", 5)], {"5": "open"})
check("a listed miss with an open issue passes", (code, lines(out, "error")), (0, []))

# An entry for the tool covers every label of it: the 7 d form and a web page row that calls the tool.
code, out, _ = run([row("get_a (7d)", 7000, tool="get_a"), row("Overview: get_a", 7000, tool="get_a", page="Overview")],
                   [entry("get_a", 5)], {"5": "open"})
check("a tool entry covers its 7 d and page rows", (code, lines(out, "error")), (0, []))

# An entry by label covers that label only.
code, out, _ = run([row("get_a (7d)", 7000, tool="get_a"), row("get_a", 7000)], [entry(None, 5, label="get_a (7d)")], {"5": "open"})
check("a label entry covers only its label", (code, len(lines(out, "error"))), (1, 1))

# A listed miss whose issue is closed fails, and the entry is named in a notice.
code, out, _ = run([row("get_a", 7000)], [entry("get_a", 5)], {"5": "closed"})
check("a closed issue no longer covers its miss", code, 1)
check("a closed issue: the error says closed", any("closed" in x for x in lines(out, "error")), True)
check("a closed issue: a notice asks for the entry's removal", any("get_a" in x and "Remove" in x for x in lines(out, "notice")), True)

# An accepted entry (#11985: a reason, no issue) covers its misses for good: no GitHub lookup, no "closed" notice, and the job passes.
accepted = {"job": JOB, "tool": "get_a", "accepted": "owner accepted it", "note": "n"}
code, out, calls = run([row("get_a", 7000)], [accepted], {})
check("an accepted entry covers a miss with no issue lookup", (code, lines(out, "error"), lines(out, "warning"), calls), (0, [], [], []))
check("an accepted entry prints no closed-issue notice", [x for x in lines(out, "notice") if "closed" in x], [])
# It still says to remove the entry once the row stops missing.
code, out, _ = run([row("get_a", 500)], [accepted], {})
check("an accepted entry on a fixed row: a notice says to remove it", (code, any("no longer misses" in x and "Remove" in x for x in lines(out, "notice"))), (0, True))
# An entry with both or neither of issue and accepted is a list error, whatever the rows are.
both = dict(accepted, issue=5)
neither = {"job": JOB, "tool": "get_a", "note": "n"}
for name, bad_entry in (("both issue and accepted", both), ("neither issue nor accepted", neither)):
    code, out, _ = run([row("get_a", 500)], [bad_entry], {"5": "open"})
    check(f"an entry with {name} fails the job", (code, any("exactly one of issue" in x for x in lines(out, "error"))), (1, True))

# An entry whose row no longer misses is a notice, not a failure.
code, out, _ = run([row("get_a", 500)], [entry("get_a", 5)], {"5": "open"})
check("a fixed row: passes", code, 0)
check("a fixed row: a notice says to remove the entry", any("no longer misses" in x for x in lines(out, "notice")), True)

# A quick run at a small scale, and a read the run did not time, say nothing about whether a known miss is fixed.
code, out, _ = run([row("get_a", 500)], [entry("get_a", 5)], {"5": "open"}, scale=0.01)
check("a small scale run: no 'no longer misses' notice", lines(out, "notice"), [])
code, out, _ = run([row("get_b", 500)], [entry("get_a", 5)], {"5": "open"})
check("an untimed tool: no notice", lines(out, "notice"), [])

# GitHub not answering counts the issue as open: a warning, and the covered miss passes.
code, out, _ = run([row("get_a", 7000)], [entry("get_a", 5)], {})
check("an API error counts as open", (code, lines(out, "error")), (0, []))
check("an API error: a warning names the issue", any("#5" in x for x in lines(out, "warning")), True)

# One gh call per distinct issue, and only for the entries of the job being checked.
_, _, calls = run([row("get_a", 7000), row("get_b", 7000)],
                  [entry("get_a", 5), entry("get_b", 5), entry("get_c", 6), entry("get_d", 7, job="lite-first-call-budget")],
                  {"5": "open", "6": "open", "7": "open"})
check("one gh call per distinct issue of the job", sorted(c.split("/")[-1].split(" ")[0] for c in calls), ["5", "6"])

# An entry of another job covers nothing here.
code, out, _ = run([row("get_a", 7000)], [entry("get_a", 5, job="lite-first-call-budget")], {"5": "open"})
check("another job's entry does not cover the row", code, 1)

# The Lite report has no miss and no Label: a row is a miss over the bar, or on an error, unless it is Live.
lite = [{"Tool": "slow", "Ms": 7000.0, "Status": "data", "Error": None, "Live": False},
        {"Tool": "fast", "Ms": 100.0, "Status": "data", "Error": None, "Live": False},
        {"Tool": "live", "Ms": 9000.0, "Status": "data", "Error": None, "Live": True},
        {"Tool": "broke", "Ms": 100.0, "Status": "error", "Error": "boom", "Live": False}]
code, out, _ = run(lite, [], {}, job="lite-first-call-budget", misses=2)
check("lite rows: the slow row and the errored row miss, the live row does not",
      sorted(x.split("lite-first-call-budget: ")[1].split(" ")[0] for x in lines(out, "error")), ["broke", "slow"])
code, out, _ = run(lite, [entry("slow", 5, job="lite-first-call-budget"), entry("broke", 6, job="lite-first-call-budget")],
                   {"5": "open", "6": "open"}, job="lite-first-call-budget", misses=2)
check("lite rows: listed misses pass", (code, lines(out, "warning")), (0, []))

# A re-timed row (#11715): the Darling report's `miss` is the verdict of both times and the error prints both. The Lite report nests the re-time
# as a Retry row, and its miss is the rule on the first time and on the re-time.
spiked = dict(row("get_a", 7600, miss=False), retry_ms=480.0)
code, out, _ = run([spiked], [], {})
check("a Darling row that passed its re-time is not a miss", (code, lines(out, "error")), (0, []))
slow_twice = dict(row("get_a", 7600, miss=True), retry_ms=6500.0)
code, out, _ = run([slow_twice], [], {})
check("a Darling row that missed twice fails, naming both times", (code, [("7600 ms and 6500 ms on the re-time" in x) for x in lines(out, "error")]), (1, [True]))
lite_retry = [{"Tool": "spike", "Ms": 7000.0, "Status": "data", "Error": None, "Live": False, "Retry": {"Tool": "spike", "Ms": 300.0, "Status": "data", "Error": None, "Live": False}},
              {"Tool": "slow", "Ms": 7000.0, "Status": "data", "Error": None, "Live": False, "Retry": {"Tool": "slow", "Ms": 6500.0, "Status": "data", "Error": None, "Live": False}},
              {"Tool": "broke", "Ms": 7000.0, "Status": "data", "Error": None, "Live": False, "Retry": {"Tool": "broke", "Ms": 0.0, "Status": "crashed", "Error": "x", "Live": False}}]
code, out, _ = run(lite_retry, [], {}, job="lite-first-call-budget", misses=2)
check("lite rows: only the rows that missed both times fail",
      sorted(x.split("lite-first-call-budget: ")[1].split(" ")[0] for x in lines(out, "error")), ["broke", "slow"])

# The fail line (#11715, Erik 12-16): 2 s is the slow-read line, 6 s is the fail line. A miss in between is a notice, not a failure.
code, out, _ = run([row("get_a", 3000)], [], {})
check("an unlisted miss under the fail line passes", (code, lines(out, "error")), (0, []))
check("an unlisted miss under the fail line: a notice names the row", [("get_a took 3000 ms" in x) for x in lines(out, "notice")], [True])
code, out, _ = run([row("get_a", 7000)], [], {})
check("an unlisted miss over the fail line fails", (code, len(lines(out, "error"))), (1, 1))
# A read that did not answer fails at any time, under the slow-read line too.
code, out, _ = run([row("get_a", 100, status="crashed", miss=True)], [], {})
check("a crashed row under the slow-read line still fails", (code, len(lines(out, "error"))), (1, 1))
code, out, _ = run([row("get_a", 100, status="timeout", miss=True)], [], {})
check("a timed out row under the slow-read line still fails", (code, len(lines(out, "error"))), (1, 1))
# A miss over the fail line whose re-time came back under it does not fail (the verdict of both times).
code, out, _ = run([dict(row("get_a", 7000, miss=True), retry_ms=3000.0)], [], {})
check("a row over the fail line whose re-time is under it passes", (code, lines(out, "error")), (0, []))

# A report with a miss count that differs from the rows is a warning.
code, out, _ = run([row("get_a", 500)], [], {}, misses=3)
check("a miss count that disagrees warns", (code, len(lines(out, "warning"))), (0, 1))

# A report that is not there fails the job.
done = subprocess.run([sys.executable, "-I", script, "--job", JOB, "--report", os.path.join(work, "none.json"), "--list", os.path.join(work, "list.json")],
                      capture_output=True, text=True, timeout=120)
check("a missing report fails", done.returncode, 1)

# The committed list is well formed: every entry loads for its own job (an entry with no job, issue, note, or both tool and label stops the job).
committed = os.path.join(here, "..", "..", "firstcall-known-misses.json")
code, out, _ = run([], [], {}, job=JOB)
done = subprocess.run([sys.executable, "-I", script, "--job", JOB, "--report", os.path.join(work, "report.json"), "--list", committed],
                      capture_output=True, text=True, timeout=120,
                      env=dict(os.environ, PATH=bin_dir + os.pathsep + os.environ["PATH"], FAKE_GH_STATES="{}", FAKE_GH_LOG=os.path.join(work, "gh.log")))
check("the committed list loads", done.returncode, 0)

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("firstcall-known-misses: all checks passed")
