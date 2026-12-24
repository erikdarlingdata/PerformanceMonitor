#!/usr/bin/env python3
"""Checks for ci-record.py (#11106). Run: python -I .github/scripts/tests/ci-record-test.py

No check talks to GitHub: the API is a stub and the `ci-data` remote is a bare repository in a temp folder. The failed-test log lines are
copied from the failed job of run 48199067436 (the shard scripts tag each runner line with `[darling 6-main] ` after the time stamp)."""
import argparse
import contextlib
import copy
import importlib.util
import io
import json
import os
import re
import select
import subprocess
import sys
import tempfile
import urllib.parse
import warnings
import zipfile
from datetime import date, datetime, timedelta

here = os.path.dirname(os.path.abspath(__file__))
script = os.path.join(here, "..", "ci-record.py")
failures = []

if not os.path.exists(script):
    print("ci-record.py: the script does not exist, so none of the checks below can pass")
    sys.exit(1)

spec = importlib.util.spec_from_file_location("cr", script)
cr = importlib.util.module_from_spec(spec)
sys.modules["cr"] = cr
spec.loader.exec_module(cr)


def check(name, actual, expected):
    if actual != expected:
        failures.append(f"{name}: expected {expected!r}, got {actual!r}")


# -- the [FAIL] lines of a job log ---------------------------------------------------------------------------------------------------
LOG = "\n".join([
    "2026-12-09T00:53:31.1666474Z [darling 6-main]     Darling.Tests.RebuiltCorrectedDailyBelowFloorLiveTests.TheClamp_OnAStoreThatIsNotFrozen_StaysAtF [FAIL]",
    # The same test failing again in a later chunk and a second class: the test is listed once.
    "2026-12-09T00:54:55.9600728Z [darling 6-main]     Darling.Tests.RebuiltCorrectedDailyBelowFloorLiveTests.TheClamp_OnAStoreThatIsNotFrozen_StaysAtF [FAIL]",
    "2026-12-09T00:54:56.0000000Z [darling 6-main]     Darling.Tests.OtherTests.ARule [FAIL]",
    # A theory case: the arguments are left off, and they may hold dots.
    "2026-12-09T00:54:57.0000000Z     Lite.Tests.ParserTests.Reads(input: \"a.b.c\", n: 3) [FAIL]",
    # A nested class joins with `+`.
    "2026-12-09T00:54:58.0000000Z \x1b[31m    Lite.Tests.Outer+Inner.Case [FAIL]\x1b[0m",
    # A test's own output and stack trace sit at 6 spaces: a [FAIL] printed there is not a result line.
    "2026-12-09T00:54:59.0000000Z [darling 6-main]       Output: the helper printed Some.Fake.Name [FAIL]",
    "2026-12-09T00:54:59.1000000Z       Printed.By.ATest.Itself [FAIL]",
    # A passing line and a summary are not failures.
    "2026-12-09T00:55:00.0000000Z [darling 6-main]     Darling.Tests.GoodTests.Works [PASS]",
    "2026-12-09T00:55:01.0000000Z   Darling.Tests.dll  Total: 10, Errors: 0, Failed: 3, Skipped: 0",
]) + "\n"
check("log: failed tests, deduped, theory arguments and tags removed",
      cr.failed_tests_of_log(LOG),
      [("Darling.Tests.OtherTests", "ARule"),
       ("Darling.Tests.RebuiltCorrectedDailyBelowFloorLiveTests", "TheClamp_OnAStoreThatIsNotFrozen_StaysAtF"),
       ("Lite.Tests.Outer+Inner", "Case"),
       ("Lite.Tests.ParserTests", "Reads")])
check("log: a log with no failure lists none", cr.failed_tests_of_log("2026-12-09T00:00:00.0Z hello\n"), [])

# -- the classes that ran, from xunit XML ----------------------------------------------------------------------------------------------
XML = ('<assemblies><assembly><collection name="timing">'
       '<test id="1" name="A.B.One" result="Pass" time="1" type="A.B" method="One" />'
       '<test id="2" name="A.B.Two" result="Fail" time="1" type="A.B" method="Two" />'
       '<test id="3" name="C.D.Skipped" result="Skip" time="0" type="C.D" method="Skipped" />'
       '<test id="4" name="E.F.Three" result="Pass" time="1" type="E.F" method="Three" />'
       '</collection></assembly></assemblies>')
check("xunit: classes with a passed or failed test, a skipped-only class left out", sorted(cr.classes_of_xunit(XML)), ["A.B", "E.F"])


def make_zip(files):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for name, text in files.items():
            z.writestr(name, text)
    return buf.getvalue()


zdata = make_zip({
    "P/TestResults/darling-timing-0-main-1-a2.xml": XML,
    "P/TestResults/lite-timing-0-main-1-a2.xml": XML.replace("A.B", "L.M"),
    "P/TestResults/darling-timing-0-main-1-a2.xml.cpu.json": "{}",
    "P/TestResults/darling-ci-0-main-1.trx": XML.replace("A.B", "NotRead.Trx"),
    "_temp/darling-pg.log": "text",
})
check("artifact zip: only the timing XML files are read", sorted(cr.classes_of_artifact_zip(zdata)), ["A.B", "E.F", "L.M"])
check("artifact zip: no timing XML to read gives None, not an empty set", cr.classes_of_artifact_zip(make_zip({"_temp/darling-pg.log": "text"})), None)
SKIPPED_XML = XML.replace('result="Pass"', 'result="Skip"').replace('result="Fail"', 'result="Skip"')
check("artifact zip: XML whose tests were all skipped gives an empty set", cr.classes_of_artifact_zip(make_zip({"a-timing.xml": SKIPPED_XML})), set())

# The XML of one artifact is capped in total: members that are each small add up (the bound is lowered here to keep the test small).
real_zip_cap = cr.MAX_ZIP_XML_BYTES
cr.MAX_ZIP_XML_BYTES = len(XML) * 2 - 1
try:
    try:
        cr.classes_of_artifact_zip(make_zip({"a-timing.xml": XML, "b-timing.xml": XML.replace("A.B", "L.M")}))
        too_large = False
    except cr.ArtifactTooLarge:
        too_large = True
    check("artifact zip: XML members over the total budget skip the artifact", too_large, True)
    check("artifact zip: XML members within the budget are read",
          sorted(cr.classes_of_artifact_zip(make_zip({"a-timing.xml": XML}))), ["A.B", "E.F"])
finally:
    cr.MAX_ZIP_XML_BYTES = real_zip_cap

# A file cut off before its `</assembly>` (a runner that died mid-write) is not read: cut before any test it would read as an all-skipped
# run ([]), and cut after some tests it would hold part of its classes.
CUT_BEFORE_TESTS = XML[:XML.index("<test ")]
CUT_AFTER_ONE = XML[:XML.index('<test id="2"')]
check("artifact zip: a file cut off before any test is not read, so it is not []",
      cr.classes_of_artifact_zip(make_zip({"a-timing.xml": CUT_BEFORE_TESTS})), None)
check("artifact zip: a file cut off after some tests is not read",
      cr.classes_of_artifact_zip(make_zip({"a-timing.xml": CUT_AFTER_ONE})), None)
check("artifact zip: a complete file beside a cut-off one is read alone",
      sorted(cr.classes_of_artifact_zip(make_zip({"a-timing.xml": CUT_AFTER_ONE, "b-timing.xml": XML.replace("A.B", "L.M")}))), ["E.F", "L.M"])

# Timing files carry their run attempt in the name: only the asked attempt's files are read, and a file with no attempt is read for any.
MIXED = make_zip({"T/darling-timing-1-1-a1.xml": XML.replace("A.B", "First.Attempt"), "T/darling-timing-1-2-a2.xml": XML.replace("A.B", "Second.Attempt"),
                  "T/odd-timing.xml": XML.replace("A.B", "No.Attempt")})
check("artifact zip: with an attempt, only that attempt's files and unnumbered ones are read",
      sorted(cr.classes_of_artifact_zip(MIXED, 2)), ["E.F", "No.Attempt", "Second.Attempt"])
check("artifact zip: an artifact left from an earlier attempt gives None, not []",
      cr.classes_of_artifact_zip(make_zip({"T/darling-timing-1-1-a1.xml": XML}), 2), None)

# -- one run attempt's record, with a stub for the API ---------------------------------------------------------------------------------


class StubApi:
    def __init__(self, routes, left=1000):
        self.routes = routes
        self.calls = []
        self._left = left

    def left(self):
        return self._left

    def _get(self, path):
        self.calls.append(path.split("?")[0])
        for prefix, value in self.routes.items():
            if path.startswith(prefix):
                return value
        raise AssertionError("unexpected call " + path)

    def json(self, path):
        return self._get(path)

    def raw(self, path, limit=None):
        return self._get(path)


REPO = "o/r"
RUN = {"id": 11, "name": "PR CI", "event": "pull_request", "head_branch": "fix/1-x", "head_sha": "abc", "pull_requests": [],
       "head_repository": {"full_name": "o/r"}, "conclusion": "failure", "created_at": "2026-12-09T00:00:00Z", "updated_at": "2026-12-09T01:00:00Z"}
api = StubApi({
    "repos/o/r/commits/abc/pulls": [{"number": 7, "head": {"sha": "zzz"}}, {"number": 9, "head": {"sha": "abc"}}],
    "repos/o/r/actions/runs/11/attempts/1/jobs": {"total_count": 3, "jobs": [
        {"id": 1, "name": "Test leg 1/2", "conclusion": "failure"},
        {"id": 2, "name": "Test leg 2/2", "conclusion": "success"},
        {"id": 3, "name": "Cancelled one", "conclusion": "cancelled"}]},
    "repos/o/r/actions/jobs/1/logs": LOG.encode(),
})
rec = cr.attempt_record(api, REPO, dict(RUN), 1, 1, {})
check("record: pull request found by head commit", rec["pr"], 9)
check("record: failed jobs are the failure conclusions only", rec["failed_jobs"], ["Test leg 1/2"])
check("record: failed tests", [(f["class"], f["method"]) for f in rec["failed"]][:1], [("Darling.Tests.OtherTests", "ARule")])
check("record: logs ok", rec["logs"], "ok")
check("record: not a fork", rec["fork"], False)
check("record: a run line has no kind", "kind" in rec, False)

ok_run = dict(RUN, id=12, conclusion="success", pull_requests=[{"number": 4}])
api2 = StubApi({})
rec2 = cr.attempt_record(api2, REPO, ok_run, 1, 1, {})
check("record: a green run reads no jobs and no logs", (rec2["failed_jobs"], rec2["logs"], rec2["pr"]), ([], "none", 4))
check("record: a green run with its pull request known makes no call", api2.calls, [])

api3 = StubApi({"repos/o/r/actions/runs/11/attempts/1/jobs": {"total_count": 0, "jobs": []}})
rec3 = cr.attempt_record(api3, REPO, dict(RUN, pull_requests=[{"number": 1}], head_repository={"full_name": "x/fork"}), 1, 2, {})
check("record: a fork run is marked", rec3["fork"], True)

# An expired log is said so, not read as a failed job with no failing test.
api3b = StubApi({"repos/o/r/actions/runs/11/attempts/1/jobs": {"total_count": 1, "jobs": [{"id": 1, "name": "Test leg 1/2", "conclusion": "failure"}]},
                 "repos/o/r/actions/jobs/1/logs": None})
rec3b = cr.attempt_record(api3b, REPO, dict(RUN, pull_requests=[{"number": 1}]), 1, 1, {})
check("record: an expired log", (rec3b["logs"], rec3b["failed_jobs"], rec3b["failed"]), ("expired", ["Test leg 1/2"], []))

# One failed job's log expired and another's did not: the tests of the readable one are kept and the line says `partial`.
api3c = StubApi({"repos/o/r/actions/runs/11/attempts/1/jobs": {"total_count": 2, "jobs": [
                     {"id": 1, "name": "Test leg 1/2", "conclusion": "failure"}, {"id": 2, "name": "Test leg 2/2", "conclusion": "failure"}]},
                 "repos/o/r/actions/jobs/1/logs": LOG.encode(), "repos/o/r/actions/jobs/2/logs": None})
rec3c = cr.attempt_record(api3c, REPO, dict(RUN, pull_requests=[{"number": 1}]), 1, 1, {})
check("record: one expired log among failed jobs is partial", (rec3c["logs"], len(rec3c["failed"])), ("partial", 4))
api3d = StubApi({"repos/o/r/actions/runs/11/attempts/1/jobs": {"total_count": 2, "jobs": [
                     {"id": 1, "name": "Test leg 1/2", "conclusion": "failure"}, {"id": 2, "name": "Test leg 2/2", "conclusion": "failure"}]},
                 "repos/o/r/actions/jobs/1/logs": None, "repos/o/r/actions/jobs/2/logs": None})
check("record: every failed job's log expired is expired", cr.attempt_record(api3d, REPO, dict(RUN, pull_requests=[{"number": 1}]), 1, 1, {})["logs"], "expired")

# -- the classes line --------------------------------------------------------------------------------------------------------------------
ARTS = {"artifacts": [
    {"id": 50, "name": "ci-test-results-1", "size_in_bytes": 10, "expired": False},
    {"id": 51, "name": "ci-test-build-darling", "size_in_bytes": 10, "expired": False},
    {"id": 52, "name": "ci-test-results-2", "size_in_bytes": 10, "expired": True},
    {"id": 53, "name": "ci-test-results-3", "size_in_bytes": 10 * 1024 * 1024 * 1024, "expired": False}]}
api4 = StubApi({"repos/o/r/actions/runs/11/artifacts": ARTS, "repos/o/r/actions/artifacts/50/zip": zdata})
c = cr.classes_record(api4, REPO, dict(RUN, run_attempt=2))
check("classes: the classes that ran, from the readable results artifacts only", (c["kind"], c["attempt"], c["classes_ran"]), ("classes", 2, ["A.B", "E.F", "L.M"]))
check("classes: no read of a build artifact, an expired one or an oversize one", [x for x in api4.calls if "artifacts/5" in x], ["repos/o/r/actions/artifacts/50/zip"])
check("classes: an artifact over the size cap is counted as skipped, an expired one is not", c.get("skipped_artifacts"), 1)
check("classes: a run with no result artifact gets a null line, so it is not looked at again",
      cr.classes_record(StubApi({"repos/o/r/actions/runs/12/artifacts": {"artifacts": []}}), REPO, dict(ok_run, run_attempt=1))["classes_ran"], None)
check("classes: too little budget for every download gives no line",
      cr.classes_record(StubApi({"repos/o/r/actions/runs/11/artifacts": {"artifacts": ARTS["artifacts"][:1] * 3}}, left=2), REPO, dict(RUN, run_attempt=1)), None)

# PR CI's pinned-hours-results and Nightly's darling-pg-failure-N hold xunit XML too (pr.yml, nightly.yml): their classes are recorded.
ARTS2 = {"artifacts": [
    {"id": 60, "name": "pinned-hours-results", "size_in_bytes": 10, "expired": False},
    {"id": 61, "name": "darling-pg-failure-1", "size_in_bytes": 10, "expired": False},
    {"id": 62, "name": "darling-runner-log-nightly-1", "size_in_bytes": 10, "expired": False}]}
api4b = StubApi({"repos/o/r/actions/runs/11/artifacts": ARTS2,
                 "repos/o/r/actions/artifacts/60/zip": make_zip({"P/TestResults/darling-timing-0-main-1-a1.xml": XML.replace("A.B", "H.Pinned")}),
                 "repos/o/r/actions/artifacts/61/zip": make_zip({"TestResults/darling-timing-1-main-1-a1.xml": XML.replace("A.B", "D.Failed"),
                                                                 "_temp/darling-pg.log": "text"})})
cb = cr.classes_record(api4b, REPO, dict(RUN, run_attempt=1))
check("classes: pinned-hours-results and darling-pg-failure-N are read", cb["classes_ran"], ["D.Failed", "E.F", "H.Pinned"])
check("classes: a runner log artifact is not downloaded", [x for x in api4b.calls if "artifacts/62" in x], [])
check("classes: a run with nothing skipped says 0", cb.get("skipped_artifacts"), 0)
# A zip whose XML is over the total budget is skipped and counted, and the classes of the other artifacts stay.
cr.MAX_ZIP_XML_BYTES = len(XML) * 2 - 1
try:
    api4e = StubApi({"repos/o/r/actions/runs/11/artifacts": {"artifacts": ARTS2["artifacts"][:2]},
                     "repos/o/r/actions/artifacts/60/zip": make_zip({"a-timing.xml": XML, "b-timing.xml": XML.replace("A.B", "L.M")}),
                     "repos/o/r/actions/artifacts/61/zip": make_zip({"TestResults/darling-timing-1-main-1-a1.xml": XML.replace("A.B", "D.Failed")})})
    ce = cr.classes_record(api4e, REPO, dict(RUN, run_attempt=1))
finally:
    cr.MAX_ZIP_XML_BYTES = real_zip_cap
check("classes: a zip whose XML is over the budget is counted as skipped and the others are read",
      (ce.get("skipped_artifacts"), ce["classes_ran"]), (1, ["D.Failed", "E.F"]))
# A re-run's classes line holds the latest attempt's files only: darling-pg-failure-N from attempt 1 stays in the run.
api4f = StubApi({"repos/o/r/actions/runs/11/artifacts": {"artifacts": ARTS2["artifacts"][:2]},
                 "repos/o/r/actions/artifacts/60/zip": make_zip({"P/darling-timing-0-main-1-a2.xml": XML.replace("A.B", "H.Rerun")}),
                 "repos/o/r/actions/artifacts/61/zip": make_zip({"TestResults/darling-timing-1-main-1-a1.xml": XML.replace("A.B", "D.Attempt1")})})
check("classes: a re-run does not take the classes of an earlier attempt's failure artifact",
      cr.classes_record(api4f, REPO, dict(RUN, run_attempt=2))["classes_ran"], ["E.F", "H.Rerun"])
api4c = StubApi({"repos/o/r/actions/runs/11/artifacts": {"artifacts": ARTS["artifacts"][:1]},
                 "repos/o/r/actions/artifacts/50/zip": make_zip({"a-timing.xml": SKIPPED_XML})})
check("classes: XML with no test that ran gives [], not null", cr.classes_record(api4c, REPO, dict(RUN, run_attempt=1))["classes_ran"], [])
api4d = StubApi({"repos/o/r/actions/runs/11/artifacts": {"artifacts": ARTS["artifacts"][:1]},
                 "repos/o/r/actions/artifacts/50/zip": make_zip({"_temp/darling-pg.log": "text"})})
check("classes: an artifact with no XML gives null", cr.classes_record(api4d, REPO, dict(RUN, run_attempt=1))["classes_ran"], None)
check("keys: a classes line and a run line of one attempt do not collide", cr.run_key(c) != cr.run_key(rec), True)

# -- which attempts a sweep reads ------------------------------------------------------------------------------------------------------
listing = {"total_count": 3, "workflow_runs": [
    {"id": 30, "run_attempt": 2, "event": "pull_request", "created_at": "2026-12-09T02:00:00Z"},
    {"id": 20, "run_attempt": 1, "event": "schedule", "created_at": "2026-12-09T01:00:00Z"},
    {"id": 10, "run_attempt": 1, "event": "push", "created_at": "2026-12-09T00:00:00Z"}]}
api5 = StubApi({"repos/o/r/actions/workflows/pr.yml/runs": listing, "repos/o/r/actions/workflows/nightly.yml/runs": {"workflow_runs": []}})
runs = cr.list_runs(api5, REPO, date(2026, 12, 9), date(2026, 12, 9))
check("list: a scheduled re-dispatch is left out", [r["id"] for r in runs], [30, 10])
todo = cr.candidates(runs, {("run", 30, 1)})
check("candidates: oldest first, an attempt already recorded left out",
      [(r["id"], a, latest) for r, a, latest in todo], [(10, 1, 1), (30, 2, 2)])

# -- publishing to ci-data -------------------------------------------------------------------------------------------------------------


def sh(*args, cwd=None):
    p = subprocess.run(args, cwd=cwd, capture_output=True, text=True, encoding="utf-8")
    if p.returncode != 0:
        raise AssertionError(" ".join(args) + ": " + p.stderr)
    return p.stdout


def mk(run_id, attempt=1, created="2026-12-09T00:00:00Z"):
    return {"run_id": run_id, "attempt": attempt, "created_at": created, "conclusion": "success"}


def remote_lines(remote, name):
    """The run ids in `runs/<name>.jsonl` (a day `YYYY-MM-DD`, or a month `YYYY-MM`) on the remote's ci-data, or None when the branch
    has no such file."""
    p = subprocess.run(["git", "-C", remote, "show", "ci-data:runs/%s.jsonl" % name], capture_output=True, text=True, encoding="utf-8")
    return [json.loads(x)["run_id"] for x in p.stdout.splitlines()] if p.returncode == 0 else None


def remote_all_lines(remote):
    """Every line of every file under runs/ on the remote's ci-data."""
    names = sh("git", "-C", remote, "ls-tree", "--name-only", "ci-data", "runs/").splitlines()
    return [json.loads(x) for n in names for x in sh("git", "-C", remote, "show", "ci-data:" + n).splitlines()]


# -- one file per day (#12232) ---------------------------------------------------------------------------------------------------------
# GitHub refuses a file over 100 MB, which December's month file reached. A record goes to the file of the day it was created, and a
# month file already on the branch counts for the keys it holds and is never written.


def ids_in(path):
    """The run ids of a JSON lines file, or None when it does not exist."""
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as f:
        return [json.loads(x)["run_id"] for x in f if x.strip()]


def write_lines(path, recs):
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        for r in recs:
            f.write(json.dumps(r, separators=(",", ":")) + "\n")


with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    runs_dir = os.path.join(tmp, "runs")
    os.makedirs(runs_dir)
    month_file = os.path.join(runs_dir, "2026-12.jsonl")
    write_lines(month_file, [mk(1, created="2026-12-05T00:00:00Z")])
    with open(month_file, "rb") as f:
        month_before = f.read()
    written = cr.append_lines(tmp, [mk(2, created="2026-12-09T23:59:59Z"), mk(3, created="2026-12-10T00:00:00Z"), mk(4, created="2026-12-09T00:00:00Z")])
    check("day files: records land in the file of the day they were created",
          (written, ids_in(os.path.join(runs_dir, "2026-12-09.jsonl")), ids_in(os.path.join(runs_dir, "2026-12-10.jsonl"))), (3, [2, 4], [3]))
    with open(month_file, "rb") as f:
        check("day files: a month file on the branch is left as it is", f.read(), month_before)

with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    runs_dir = os.path.join(tmp, "runs")
    os.makedirs(runs_dir)
    classes = {"kind": "classes", "run_id": 1, "attempt": 1, "created_at": "2026-12-09T08:00:00Z", "classes_ran": None, "skipped_artifacts": 0}
    month_file = os.path.join(runs_dir, "2026-12.jsonl")
    write_lines(month_file, [mk(1, created="2026-12-05T00:00:00Z"), dict(classes, created_at="2026-12-05T00:00:00Z")])
    with open(month_file, "rb") as f:
        month_before = f.read()
    written = cr.append_lines(tmp, [mk(1, created="2026-12-09T00:00:00Z"), classes, mk(1, attempt=2), mk(1, attempt=2)])
    keys = []
    for fn in sorted(os.listdir(runs_dir)):
        with open(os.path.join(runs_dir, fn), encoding="utf-8") as f:
            keys += [cr.run_key(json.loads(x)) for x in f]
    with open(month_file, "rb") as f:
        month_after = f.read()
    check("day files: a key in a month file is not written again, a key twice in one call is written once, and the new key is in its day file",
          (written, sorted(keys), month_after == month_before, ids_in(os.path.join(runs_dir, "2026-12-09.jsonl"))),
          (1, [("classes", 1, 1), ("run", 1, 1), ("run", 1, 2)], True, [1]))

# -- the files the script reads and writes ---------------------------------------------------------------------------------------------
# A record's day must be a date, and the day file it goes to must be a regular file. runs/ holds day files and month files by name, and
# any other entry is left alone.
BAD_DATES = [None, "", "soon", "2026-12", "2026/12/09", "2026-12-0x", "20261220T05:00:00Z", "2026-12-09".translate({c: c + 0xFF10 - 48 for c in range(48, 58)})]
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    got = []
    for bad in BAD_DATES:
        try:
            # The good record comes first: nothing of the call is written when a later record raises.
            cr.append_lines(tmp, [mk(1, created="2026-12-09T00:00:00Z"), mk(4242, created=bad)])
            got.append("no error")
        except ValueError as e:
            got.append("4242" in str(e))
    check("created_at: a record whose created_at is not a date raises, names its run, and nothing is written", (got, os.listdir(tmp)), ([True] * len(BAD_DATES), []))

with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    os.makedirs(os.path.join(tmp, "runs"))
    with open(os.path.join(tmp, "runs", "2026-12-09.jsonl"), "w", encoding="utf-8", newline="\n") as f:
        f.write("not a json line\n")
    try:
        cr.recorded_keys(tmp)
        got = "no error"
    except ValueError:
        got = "raised"
    check("run files: a day file with a bad line still raises", got, "raised")

# The keys come from the files that can hold a run of the window (#12235): the day files of its days and the month files of its months.
# A file of an earlier day or month is not opened, so a line in it that would not parse is never reached.
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    os.makedirs(os.path.join(tmp, "runs"))
    for name, rid in {"2026-12-06": 1, "2026-12-07": 2, "2026-12-09": 3, "2026-12": 4}.items():
        write_lines(os.path.join(tmp, "runs", name + ".jsonl"), [mk(rid)])
    for name in ("2026-11-30", "2026-11"):
        with open(os.path.join(tmp, "runs", name + ".jsonl"), "w", encoding="utf-8", newline="\n") as f:
            f.write("not a json line\n")
    try:
        got = sorted(k[1] for k in cr.recorded_keys(tmp, date(2026, 12, 7), date(2026, 12, 9)))
    except Exception as e:
        got = "raised " + type(e).__name__
    check("window: only the day files of the window and the month files of its months are read", got, [2, 3, 4])
try:
    got = cr.window_names(date(2026, 12, 31), date(2027, 1, 1))
except Exception as e:
    got = "raised " + type(e).__name__
check("window: the names of a window across a year end", got, ["2026-12-31.jsonl", "2026-12.jsonl", "2027-01-01.jsonl", "2027-01.jsonl"])

# runs/ is a folder or it is absent: a link or a file in its place is neither read nor written.
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    elsewhere, plain, linked = (os.path.join(tmp, n) for n in ("elsewhere", "plain", "linked"))
    for d in (elsewhere, plain, linked):
        os.makedirs(d)
    write_lines(os.path.join(elsewhere, "2026-12-09.jsonl"), [mk(7)])
    with open(os.path.join(plain, "runs"), "w", encoding="utf-8", newline="\n") as f:
        f.write("not a folder\n")
    dirs = {"file": plain}
    try:
        os.symlink(elsewhere, os.path.join(linked, "runs"), target_is_directory=True)
        dirs["link"] = linked
    except (OSError, NotImplementedError):
        print("ci-record-test.py: the runs/ link check is skipped, this system does not make links for this user")
    calls = {"read": lambda d: cr.recorded_keys(d), "windowed read": lambda d: cr.recorded_keys(d, date(2026, 12, 9), date(2026, 12, 9)),
             "write": lambda d: cr.append_lines(d, [mk(8)])}
    got = {}
    for label, d in dirs.items():
        for what, call in calls.items():
            try:
                call(d)
                got[label + " " + what] = "no error"
            except RuntimeError:
                got[label + " " + what] = "raised"
            except Exception as e:
                got[label + " " + what] = "raised " + type(e).__name__
    check("runs/: a link or a file in place of the folder is refused for reads and writes, and nothing is written through it",
          (got, os.listdir(elsewhere)), ({"%s %s" % (label, what): "raised" for label in dirs for what in calls}, ["2026-12-09.jsonl"]))

with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    runs_dir = os.path.join(tmp, "runs")
    os.makedirs(runs_dir)
    elsewhere, missing = os.path.join(tmp, "elsewhere.jsonl"), os.path.join(tmp, "missing.jsonl")
    write_lines(elsewhere, [mk(7)])
    with open(elsewhere, "rb") as f:
        elsewhere_before = f.read()
    os.mkdir(os.path.join(runs_dir, "2026-12-11.jsonl"))
    try:
        os.symlink(elsewhere, os.path.join(runs_dir, "2026-12-09.jsonl"))
        os.symlink(missing, os.path.join(runs_dir, "2026-12-10.jsonl"))
        linked = True
    except (OSError, NotImplementedError):
        linked = False
        print("ci-record-test.py: the link checks are skipped, this system does not make links for this user")
    days = ["2026-12-11"] + (["2026-12-09", "2026-12-10"] if linked else [])
    got = {}
    for day in days:
        try:
            cr.append_lines(tmp, [mk(8, created=day + "T00:00:00Z")])
            got[day] = "no error"
        except RuntimeError:
            got[day] = "raised"
    check("day file: a link or a folder in place of a day file raises", got, {d: "raised" for d in days})
    with open(elsewhere, "rb") as f:
        check("day file: the target of a link is not written", (f.read(), os.path.exists(missing), os.listdir(os.path.join(runs_dir, "2026-12-11.jsonl"))),
              (elsewhere_before, False, []))

with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    remote = os.path.join(tmp, "remote.git")
    sh("git", "init", "-q", "--bare", remote)
    work = os.path.join(tmp, "w1")

    # The branch is missing: the first sweep creates it, with a README and the month's file.
    check("publish: a missing branch is created", (cr.sync(work, remote), cr.publish(work, remote, [mk(1), mk(2, created="2026-11-30T23:00:00Z")])), (False, 2))
    check("publish: the lines land in their creation day's file", (remote_lines(remote, "2026-12-09"), remote_lines(remote, "2026-11-30")), ([1], [2]))
    check("publish: the README is on the branch", "CI data" in sh("git", "-C", remote, "show", "ci-data:README.md"), True)

    # A second sweep over the same runs writes nothing and makes no commit.
    before = sh("git", "-C", remote, "rev-parse", "ci-data")
    work2 = os.path.join(tmp, "w2")
    cr.sync(work2, remote)
    check("publish: runs already recorded write nothing", cr.publish(work2, remote, [mk(1), mk(2, created="2026-11-30T23:00:00Z")]), 0)
    check("publish: and the branch does not move", sh("git", "-C", remote, "rev-parse", "ci-data"), before)

    # A retry (attempt 2 of run 1) is its own key.
    check("publish: a new attempt is recorded", cr.publish(work2, remote, [mk(1, attempt=2)]), 1)

    # The race: a second sweep pushes between this sweep's commit and its push. The loser fetches, appends on top and pushes: both
    # sweeps' lines are on the branch, a run both recorded appears once, and the winner's commit is still in the history.
    work3 = os.path.join(tmp, "w3")
    cr.sync(work3, remote)
    work4 = os.path.join(tmp, "w4")
    cr.sync(work4, remote)

    def other_sweep_wins(attempt):
        if attempt == 0:
            cr.publish(work4, remote, [mk(3), mk(4)])

    n = cr.publish(work3, remote, [mk(4), mk(5)], before_push=other_sweep_wins)
    check("publish race: the loser writes only what the winner did not", n, 1)
    check("publish race: every run is on the branch once", sorted(remote_lines(remote, "2026-12-09") or []), [1, 1, 3, 4, 5])
    log = sh("git", "-C", remote, "log", "--format=%s", "ci-data")
    check("publish race: history is linear and keeps the winner's commit", ("Record 2 runs (3 to 4)" in log, "Record 1 runs (4 to 5)" in log), (True, True))

    # A push that keeps losing gives up with an error instead of looping.
    work5 = os.path.join(tmp, "w5")
    cr.sync(work5, remote)
    counter = [100]

    def always_loses(attempt):
        counter[0] += 1
        cr.publish(work4, remote, [mk(counter[0])])

    try:
        cr.publish(work5, remote, [mk(999)], tries=2, before_push=always_loses)
        check("publish: a push that loses every try raises", "no error", "an error")
    except RuntimeError:
        pass

# The month print: the month file when the branch has one, then every day file of the month in name order, and no other month's.


def seed_month_file(work, month, run_ids):
    os.makedirs(os.path.join(work, "runs"), exist_ok=True)
    write_lines(os.path.join(work, "runs", month + ".jsonl"), [mk(i, created=month + "-05T00:00:00Z") for i in run_ids])


def month_print(reader, month, remote="origin"):
    """cmd_read's exit code, the run ids it prints and what it says on stderr, run inside the clone `reader` (its `origin` is the remote)."""
    out, err, prev = io.StringIO(), io.StringIO(), os.getcwd()
    os.chdir(reader)
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = cr.cmd_read(argparse.Namespace(month=month, remote=remote))
    finally:
        os.chdir(prev)
    # A printed line that is not a JSON record stays as text, so a wrong print shows in the check.
    ids = []
    for x in out.getvalue().splitlines():
        try:
            ids.append(json.loads(x)["run_id"])
        except (ValueError, TypeError, KeyError):
            ids.append(x)
    return code, ids, err.getvalue()


with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    remote = os.path.join(tmp, "remote.git")
    sh("git", "init", "-q", "--bare", remote)
    work = os.path.join(tmp, "w")
    cr.sync(work, remote)
    seed_month_file(work, "2026-12", [1, 2])
    seed_month_file(work, "2026-11", [3])
    seed_month_file(work, "2026-09", [20])
    cr.git(work, "add", "runs")
    cr.git(work, "commit", "-q", "-m", "Month files")
    cr.git(work, "push", "-q", "origin", "HEAD:refs/heads/ci-data")
    # The sweep after the month files are on the branch: what the branch lacks goes to day files, and a run it has is not written again.
    n = cr.publish(work, remote, [mk(10, created="2026-12-20T05:00:00Z"), mk(11, created="2026-12-20T06:00:00Z"), mk(12, created="2026-12-21T01:00:00Z"),
                                  mk(13, created="2026-11-30T01:00:00Z"), mk(14, created="2027-01-01T00:00:00Z"), mk(1, created="2026-12-05T00:00:00Z")])
    check("day files: a sweep over a branch with month files writes only the runs it lacks", n, 5)
    check("day files: the new runs are in their days' files and the month files are as they were",
          [remote_lines(remote, d) for d in ("2026-12-20", "2026-12-21", "2026-12", "2026-11")], [[10, 11], [12], [1, 2], [3]])
    reader = os.path.join(tmp, "reader")
    sh("git", "init", "-q", reader)
    sh("git", "-C", reader, "remote", "add", "origin", remote)
    check("month print: the month file, then the day files of that month, and no other month's", month_print(reader, "2026-12")[:2], (0, [1, 2, 10, 11, 12]))
    check("month print: another month", month_print(reader, "2026-11")[:2], (0, [3, 13]))
    check("month print: a month with day files and no month file", month_print(reader, "2027-01")[:2], (0, [14]))
    check("month print: a month with a month file and no day file", month_print(reader, "2026-09")[:2], (0, [20]))
    code, ids, err = month_print(reader, "2026-10")
    check("month print: a month the branch holds nothing of prints nothing, says so and fails", (code, ids, "2026-10" in err), (1, [], True))
    # Only YYYY-MM is a month: a year, a day or other text fails and prints no line, though day files of it are on the branch.
    got = []
    for m in ("2026", "2026-12-20", "2026-1", "x"):
        code, ids, err = month_print(reader, m)
        got.append((code != 0, ids))
    check("month print: a month that is not YYYY-MM fails and prints nothing", got, [(True, [])] * 4)
    try:
        code, ids, err = month_print(reader, "2026-12", remote="-x")
        got = (code != 0, ids)
    except subprocess.CalledProcessError:
        got = "ran git"
    check("month print: a remote that starts with a dash fails and prints nothing", got, (True, []))

    # Every git call of the month print is given MAX_GIT_SECONDS (#12250).
    read_timeouts, read_run = [], subprocess.run

    def record_read_timeout(args, **kw):
        if args[0] == "git":
            read_timeouts.append(kw.get("timeout"))
        return read_run(args, **kw)

    cr.subprocess.run = record_read_timeout
    try:
        got = month_print(reader, "2026-12")[:2]
    finally:
        cr.subprocess.run = read_run
    check("month print: every git call is given MAX_GIT_SECONDS", (got, len(read_timeouts) >= 3, set(read_timeouts)),
          ((0, [1, 2, 10, 11, 12]), True, {getattr(cr, "MAX_GIT_SECONDS", 120)}))

    # A tree listing that fails says why on stderr and fails, as its own case apart from a month the branch lacks.
    orig_run = subprocess.run

    def ls_tree_fails(args, **kw):
        if list(args[:2]) == ["git", "ls-tree"]:
            return subprocess.CompletedProcess(args, 128, "", "fatal: tree-read-failed")
        return orig_run(args, **kw)

    cr.subprocess.run = ls_tree_fails
    try:
        code, ids, err = month_print(reader, "2026-12")
    finally:
        cr.subprocess.run = orig_run
    check("month print: a tree listing that fails prints nothing and says why", (code, ids, "tree-read-failed" in err), (1, [], True))

    # A folder and a link named like day files of the month are not printed, only the regular files (the link is made in the index, so
    # this runs on a system that makes no links either).
    remote_b = os.path.join(tmp, "remote-b.git")
    sh("git", "init", "-q", "--bare", remote_b)
    work_b = os.path.join(tmp, "wb")
    cr.sync(work_b, remote_b)
    seed_month_file(work_b, "2027-02", [30])
    write_lines(os.path.join(work_b, "runs", "2027-02-05.jsonl"), [mk(31, created="2027-02-05T00:00:00Z")])
    os.makedirs(os.path.join(work_b, "runs", "2027-02-03.jsonl"))
    write_lines(os.path.join(work_b, "runs", "2027-02-03.jsonl", "part"), [mk(32, created="2027-02-03T00:00:00Z")])
    cr.git(work_b, "add", "runs")

    def index_entry(mode, path, data):
        blob = subprocess.run(["git", "-C", work_b, "hash-object", "-w", "--stdin"], input=data, capture_output=True, check=True).stdout.decode().strip()
        sh("git", "-C", work_b, "update-index", "--add", "--cacheinfo", "%s,%s,%s" % (mode, blob, path))

    index_entry("120000", "runs/2027-02-04.jsonl", b"elsewhere.jsonl")
    # A day file committed with the executable bit is a regular file too.
    index_entry("100755", "runs/2027-03-02.jsonl", (json.dumps(mk(40, created="2027-03-02T00:00:00Z"), separators=(",", ":")) + "\n").encode())
    cr.git(work_b, "commit", "-q", "-m", "A folder, a link and an executable file named like day files")
    cr.git(work_b, "push", "-q", "origin", "HEAD:refs/heads/ci-data")
    reader_b = os.path.join(tmp, "reader-b")
    sh("git", "init", "-q", reader_b)
    sh("git", "-C", reader_b, "remote", "add", "origin", remote_b)
    check("month print: a folder and a link named like a day file are not printed", month_print(reader_b, "2027-02")[:2], (0, [30, 31]))
    check("month print: a day file with the executable bit is printed", month_print(reader_b, "2027-03")[:2], (0, [40]))
    # Run from a folder of the clone, the print is the same as from its root.
    os.makedirs(os.path.join(reader_b, "sub", "deeper"))
    check("month print: run from a subfolder of the clone prints what the root prints",
          [month_print(os.path.join(reader_b, *d), "2027-02")[:2] for d in (["sub"], ["sub", "deeper"])], [(0, [30, 31])] * 2)

# A file that is not a day or month file, and a folder under runs/ (also one named like a day file), are neither read nor written.
STRAY = {"runs/notes.txt": "not a json line\n", "runs/archive/part": "not a json line\n", "runs/2026-12-31.jsonl/part": "not a json line\n"}
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    remote = os.path.join(tmp, "remote.git")
    sh("git", "init", "-q", "--bare", remote)
    work = os.path.join(tmp, "w")
    cr.sync(work, remote)
    seed_month_file(work, "2026-12", [1])
    for name, text in STRAY.items():
        os.makedirs(os.path.dirname(os.path.join(work, name)), exist_ok=True)
        with open(os.path.join(work, name), "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
    cr.git(work, "add", "runs")
    cr.git(work, "commit", "-q", "-m", "A month file and other entries")
    cr.git(work, "push", "-q", "origin", "HEAD:refs/heads/ci-data")
    try:
        n = cr.publish(work, remote, [mk(10, created="2026-12-20T05:00:00Z"), mk(1, created="2026-12-05T00:00:00Z")])
    except Exception as e:
        n = "raised " + type(e).__name__
    names = sh("git", "-C", remote, "ls-tree", "-r", "--name-only", "ci-data", "runs/").splitlines()
    check("stray entries: a sweep still records the run it lacks", (n, remote_lines(remote, "2026-12-20")), (1, [10]))
    check("stray entries: the other entries are as they were and nothing else is written",
          (sorted(names), [sh("git", "-C", remote, "show", "ci-data:" + k) for k in STRAY]),
          (sorted(list(STRAY) + ["runs/2026-12.jsonl", "runs/2026-12-20.jsonl"]), list(STRAY.values())))

# -- what one run can add to a sweep is bounded (#12249) -------------------------------------------------------------------------------
# A log line and a test tag over their length limits are not read and the record says so, a record's lists and names are capped and the
# record says so, and a line over the size limit is written with its lists cut to their first entries. The limits are read from the
# script, with the values the issue names as the fallback, so a copy of the script without them still runs every check below and reports
# each failure.
MAX_LOG_LINE = getattr(cr, "MAX_LOG_LINE_CHARS", 4000)
MAX_TAG = getattr(cr, "MAX_TAG_CHARS", 4000)
MAX_LIST = getattr(cr, "MAX_LIST_ENTRIES", 2000)
MAX_NAME = getattr(cr, "MAX_NAME_CHARS", 200)
MAX_LINE = getattr(cr, "MAX_LINE_BYTES", 1000000)
STAMP = "2026-12-09T00:00:00.0000000Z "


def tried(fn):
    """fn's result, or "raised <type>" so one failing check does not stop the rest."""
    try:
        return fn()
    except Exception as e:
        return "raised " + type(e).__name__


def const(name, shown):
    """The script's constant `name`. A script without it fails a check, and `shown` stands in so the other checks still report (#12257)."""
    if not hasattr(cr, name):
        failures.append(f"{name}: the script has no such constant")
        return shown
    return getattr(cr, name)


def failed_of(*lines):
    return cr.failed_tests_of_log("".join(STAMP + x + "\n" for x in lines))


# A result line is 4 spaces, a name that starts with a non-space, white space and `[FAIL]`. The string checks give what the pattern
# `^ {4}(?P<name>\S.*?)\s+\[FAIL\]\s*$` gave on every line below.
check("log lines: trailing spaces, a tab before [FAIL] and a result line are read, other indents and a missing name are not",
      failed_of("    T.A.One [FAIL]", "    T.A.Two [FAIL]   ", "    T.A.Three\t[FAIL]", "     T.A.Five [FAIL]", "   T.A.Three2 [FAIL]",
                "\tT.A.Tab [FAIL]", "    [FAIL]", "     [FAIL]", "    T.A.Glued[FAIL]", "    T.A.Tail [FAIL] x", "    T.A.Pass [PASS]"),
      [("T.A", "One"), ("T.A", "Three"), ("T.A", "Two")])
OLD_FAIL_LINE = re.compile(r"^ {4}(?P<name>\S.*?)\s+\[FAIL\]\s*$")
variants = [indent + name + gap + tail
            for indent in ("", "   ", "    ", "     ", "\t") for name in ("", "T.A.One", "T.A.Two (a b)", "[FAIL]", " T.A.Lead")
            for gap in ("", " ", "\t", "  ") for tail in ("[FAIL]", "[FAIL] ", "[FAIL]\t", "[FAIL]x", "[PASS]")]
want = sorted({cr.split_test_name(m.group("name")) for m in (OLD_FAIL_LINE.match(cr._LOG_STAMP.sub("", STAMP + v, count=1)) for v in variants) if m})
check("log lines: the same tests as the old pattern on %d generated lines" % len(variants), (failed_of(*variants), len(want) > 0), (want, True))

# A line longer than the limit (counted with its time stamp, before anything is stripped) is not read, and the line beside it is.
room = MAX_LOG_LINE - len(STAMP) - len("    ") - len(" [FAIL]")
at_limit = "    T." + "n" * (room - 2) + " [FAIL]"
over_limit = "    T." + "n" * (room - 1) + " [FAIL]"
check("log lines: a line of exactly the limit is read and one character more is not",
      ([len(STAMP + x) for x in (at_limit, over_limit)], [len(x[1]) for x in failed_of(at_limit)], [len(x[1]) for x in failed_of(over_limit)]),
      ([MAX_LOG_LINE, MAX_LOG_LINE + 1], [room - 2], []))
check("log lines: a long line that looks like a result line is not counted and the normal line beside it is",
      failed_of("    Long.Tests.Case" + "x" * MAX_LOG_LINE + " [FAIL]", "    Good.Tests.Case [FAIL]"), [("Good.Tests", "Case")])

# A test tag longer than the limit is not read, and the tag beside it is.
head = 'result="Pass" type="Long.Class" pad="'
at_tag = "<test " + head + "p" * (MAX_TAG - len(head) - 2) + '"/>'
over_tag = "<test " + head + "p" * (MAX_TAG - len(head) - 1) + '"/>'
check("xunit: a tag of exactly the limit is read and one character more is not",
      ([len(t) - len("<test ") - 1 for t in (at_tag, over_tag)], sorted(cr.classes_of_xunit(at_tag)), sorted(cr.classes_of_xunit(over_tag))),
      ([MAX_TAG, MAX_TAG + 1], ["Long.Class"], []))
check("xunit: a tag over the limit is not read and the normal tag beside it is",
      sorted(cr.classes_of_xunit(over_tag + '<test result="Pass" type="Short.Class" />' + over_tag)), ["Short.Class"])


def failing_run(job_names, log_text, only_first=False, **run_fields):
    """A failed run whose failed jobs are `job_names`, each with the log `log_text` (with `only_first`, the first job has it and the
    others an empty log)."""
    jobs = [{"id": i + 1, "name": n, "conclusion": "failure"} for i, n in enumerate(job_names)]
    logs = {"repos/o/r/actions/jobs/1/logs": log_text.encode(), "repos/o/r/actions/jobs/": b""} if only_first else {"repos/o/r/actions/jobs/": log_text.encode()}
    stub = StubApi({"repos/o/r/actions/runs/11/attempts/1/jobs": {"total_count": len(jobs), "jobs": jobs}, **logs})
    return cr.attempt_record(stub, REPO, dict(RUN, pull_requests=[{"number": 1}], **run_fields), 1, 1, {})


def classes_line(types, extra=""):
    """The classes line of a run whose one result artifact holds a passed test of each class in `types`, then the text `extra`."""
    xml = "<assemblies><assembly><collection>" + "".join('<test result="Pass" type="%s" />' % t for t in types) + extra + "</collection></assembly></assemblies>"
    stub = StubApi({"repos/o/r/actions/runs/11/artifacts": {"artifacts": ARTS["artifacts"][:1]},
                    "repos/o/r/actions/artifacts/50/zip": make_zip({"a-timing.xml": xml})})
    return cr.classes_record(stub, REPO, dict(RUN, run_attempt=1))


def log_of(names):
    return "".join(STAMP + "    %s [FAIL]\n" % n for n in names)


def written_line(rec):
    """(the bytes append_lines writes for `rec`, that line parsed, what it printed)."""
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            cr.append_lines(tmp, [rec])
        with open(os.path.join(tmp, "runs", rec["created_at"][:10] + ".jsonl"), "rb") as f:
            raw = f.read()
    return raw, json.loads(raw), out.getvalue()


def written_or_error(rec):
    """written_line(rec), or empty bytes, an empty line and "raised <type>" so one failing check does not stop the rest."""
    try:
        return written_line(rec)
    except Exception as e:
        return b"", {}, "raised " + type(e).__name__


def wide(i):
    """A class name of exactly MAX_NAME characters that serializes to 6 bytes a character (`\\u00e9`)."""
    return "%04d" % i + "\u00e9" * (MAX_NAME - 4)


def prefix_kept(cut_list, full_list):
    """True when `cut_list` is not empty, is shorter than `full_list` and is its first entries."""
    return 0 < len(cut_list) < len(full_list) and cut_list == full_list[:len(cut_list)]


def names_of(rec):
    return [(f["class"], f["method"]) for f in rec["failed"]]


# Lists: a list over the cap keeps its first MAX_LIST entries in sorted order, and the record is marked. At the cap nothing is cut.
tests_all = ["N.T%05d.Method" % i for i in range(MAX_LIST + 5)]
r_over = tried(lambda: failing_run(["Job"], log_of(reversed(tests_all))))
check("caps: failed tests over the list cap keep the first entries in sorted order and mark the record",
      tried(lambda: (names_of(r_over) == [("N.T%05d" % i, "Method") for i in range(MAX_LIST)], len(r_over["failed"]), r_over["truncated"])),
      (True, MAX_LIST, True))
r_at = tried(lambda: failing_run(["Job"], log_of(tests_all[:MAX_LIST])))
check("caps: failed tests at the cap are all kept and the record is not marked", tried(lambda: (len(r_at["failed"]), "truncated" in r_at)), (MAX_LIST, False))
jobs_all = ["Job %05d" % i for i in range(MAX_LIST + 3)]
r_jobs = tried(lambda: failing_run(list(reversed(jobs_all)), ""))
check("caps: failed jobs over the list cap keep the first entries in sorted order and mark the record",
      tried(lambda: (r_jobs["failed_jobs"] == jobs_all[:MAX_LIST], r_jobs["truncated"])), (True, True))
# A run with that many failed jobs reads only some of their logs and says so (#12257), so the cap itself is checked on the record's lists.
check("caps: failed jobs at the cap are all kept and the record is not marked",
      tried(lambda: (lambda r: (len(r["failed_jobs"]), "truncated" in r))(cr.bound_record({"failed_jobs": jobs_all[:MAX_LIST], "classes_ran": None}))),
      (MAX_LIST, False))
classes_all = ["C%05d.X" % i for i in range(MAX_LIST + 5)]
c_over = tried(lambda: classes_line(reversed(classes_all)))
check("caps: classes that ran over the list cap keep the first entries in sorted order and mark the line",
      tried(lambda: (c_over["classes_ran"] == classes_all[:MAX_LIST], c_over["truncated"], c_over["skipped_artifacts"])), (True, True, 0))
c_at = tried(lambda: classes_line(classes_all[:MAX_LIST]))
check("caps: classes that ran at the cap are all kept and the line is not marked", tried(lambda: (len(c_at["classes_ran"]), "truncated" in c_at)), (MAX_LIST, False))
check("caps: a null classes_ran stays null and a line with none is not marked",
      tried(lambda: (lambda c: (c["classes_ran"], "truncated" in c))(cr.classes_record(StubApi({"repos/o/r/actions/runs/11/artifacts": {"artifacts": []}}), REPO,
                                                                                       dict(RUN, run_attempt=1)))), (None, False))

# Names: a class, method, job, workflow, branch or classes_ran name over the cap is cut to it, and the record is marked.
r_names = tried(lambda: failing_run(["J" * (MAX_NAME + 100)], log_of(["K" * (MAX_NAME + 100) + "." + "M" * (MAX_NAME + 100)]), name="W" * (MAX_NAME + 100),
                                    head_branch="B" * (MAX_NAME + 100)))
check("caps: a class, method, job, workflow and branch name over the cap are cut to it and the record is marked",
      tried(lambda: (names_of(r_names), r_names["failed_jobs"], r_names["workflow"], r_names["branch"], r_names["truncated"])),
      ([("K" * MAX_NAME, "M" * MAX_NAME)], ["J" * MAX_NAME], "W" * MAX_NAME, "B" * MAX_NAME, True))
c_name = tried(lambda: classes_line(["K" * (MAX_NAME + 100)]))
check("caps: a class name over the cap in classes_ran is cut to it and the line is marked",
      tried(lambda: (c_name["classes_ran"], c_name["truncated"])), (["K" * MAX_NAME], True))
r_exact = tried(lambda: failing_run(["J" * MAX_NAME], log_of(["K" * MAX_NAME + "." + "M" * MAX_NAME]), name="W" * MAX_NAME, head_branch="B" * MAX_NAME))
check("caps: names of exactly the cap are kept and the record is not marked",
      tried(lambda: (names_of(r_exact), r_exact["failed_jobs"], len(r_exact["workflow"]), len(r_exact["branch"]), "truncated" in r_exact)),
      ([("K" * MAX_NAME, "M" * MAX_NAME)], ["J" * MAX_NAME], MAX_NAME, MAX_NAME, False))

# Two names that differ only after the cap are one entry once cut, in the place of the first, in every list.
twin_a, twin_b = "T" * MAX_NAME + "a", "T" * MAX_NAME + "b"
r_twins = tried(lambda: failing_run([twin_a, twin_b, "Z"], log_of([twin_a + ".Same", twin_b + ".Same", "N.M.Other"])))
check("caps: names that differ only after the cap leave one entry in the failed tests and the failed jobs",
      tried(lambda: (names_of(r_twins), r_twins["failed_jobs"], r_twins["truncated"])),
      ([("N.M", "Other"), ("T" * MAX_NAME, "Same")], ["T" * MAX_NAME, "Z"], True))
c_twins = tried(lambda: classes_line([twin_a, twin_b]))
check("caps: class names that differ only after the cap leave one entry in classes_ran",
      tried(lambda: (c_twins["classes_ran"], c_twins["truncated"])), (["T" * MAX_NAME], True))

# Two pairs that are in order before the cut and out of order after it (the classes are equal once cut, the methods are not) are sorted again.
pair_a, pair_b = "K" * MAX_NAME + "a", "K" * MAX_NAME + "b"
r_pairs = tried(lambda: failing_run(["Job"], log_of([pair_a + ".Z", pair_b + ".A"])))
check("caps: failed stays sorted by class and method after the class names are cut",
      tried(lambda: (names_of(r_pairs), r_pairs["truncated"])), ([("K" * MAX_NAME, "A"), ("K" * MAX_NAME, "Z")], True))

# A list far over the cap keeps the first MAX_LIST entries of its sorted input, as it does when no name is cut, and the entries after the
# one that proves the cap are not looked at.
far_tests = ["N.T%05d.Method" % i for i in range(3 * MAX_LIST)]
r_far = tried(lambda: failing_run(["Job"], log_of(reversed(far_tests))))
check("caps: failed tests far over the list cap keep the first entries in sorted order and mark the record",
      tried(lambda: (names_of(r_far) == [("N.T%05d" % i, "Method") for i in range(MAX_LIST)], len(r_far["failed"]), r_far["truncated"])), (True, MAX_LIST, True))


class CountedList(list):
    """A list that counts the entries handed out when it is iterated."""
    reads = 0

    def __iter__(self):
        for item in super().__iter__():
            self.reads += 1
            yield item


far_jobs = CountedList("Job %05d" % i for i in range(3 * MAX_LIST))
r_count = tried(lambda: cr.bound_record({"failed_jobs": far_jobs, "classes_ran": None}))
check("caps: a list far over the cap is cut after the entry that proves the cap",
      tried(lambda: (r_count["failed_jobs"] == ["Job %05d" % i for i in range(MAX_LIST)], r_count["classes_ran"], r_count["truncated"], far_jobs.reads <= MAX_LIST + 1)),
      (True, None, True, True))

# An over-long input that is not read marks the record, and what is read beside it is recorded.
over_line = "    Long.Tests.Case" + "x" * MAX_LOG_LINE + " [FAIL]"
dropped_lines, dropped_tags = [], []
check("dropped: a log line over the limit is not read, the line beside it is, and its length goes in the out list",
      tried(lambda: (cr.failed_tests_of_log(STAMP + over_line + "\n" + STAMP + "    Good.Tests.Case [FAIL]\n", dropped_lines), dropped_lines)),
      ([("Good.Tests", "Case")], [len(STAMP + over_line)]))
check("dropped: tags over the limit are not read, the tag beside them is, and their count goes in the out list",
      tried(lambda: (sorted(cr.classes_of_xunit(over_tag + '<test result="Pass" type="Short.Class" />' + over_tag, dropped_tags)), dropped_tags)),
      (["Short.Class"], [2]))
kept_lines, kept_tags = [], []
check("dropped: a tag and a line of exactly the limit leave the out lists empty",
      tried(lambda: (cr.failed_tests_of_log(STAMP + at_limit + "\n", kept_lines), cr.classes_of_xunit(at_tag, kept_tags), kept_lines, kept_tags)),
      ([("T", "n" * (room - 2))], {"Long.Class"}, [], []))
r_long = tried(lambda: failing_run(["Job"], log_of(["A.B.One", "C.D.Two"]) + STAMP + over_line + "\n"))
check("dropped: a run with an over-long log line beside normal failed lines records the normal ones and is marked truncated",
      tried(lambda: (names_of(r_long), r_long["truncated"])), ([("A.B", "One"), ("C.D", "Two")], True))
c_long = tried(lambda: classes_line(["Short.Class"], over_tag))
check("dropped: a classes line with an over-long tag beside a normal one lists the normal one and is marked truncated",
      tried(lambda: (c_long["classes_ran"], c_long["truncated"])), (["Short.Class"], True))
# A skipped log line marks the record only when `[FAIL]` is in its last 64 characters (it could have been a result line).
plain_long = "    Printed output " + "x" * MAX_LOG_LINE
head_marker = "    Long.Tests.Case [FAIL] " + "x" * MAX_LOG_LINE
tail_marker = "    Long.Tests.Case" + "x" * MAX_LOG_LINE + " [FAIL]" + " " * 40
unmarked = []
check("dropped: a long log line is counted when [FAIL] is in its last 64 characters and not when it is elsewhere or missing",
      tried(lambda: (cr.failed_tests_of_log("".join(STAMP + x + "\n" for x in (plain_long, head_marker, tail_marker, "    Good.Tests.Case [FAIL]")), unmarked), unmarked)),
      ([("Good.Tests", "Case")], [len(STAMP + tail_marker)]))
# The last 64 characters are those left after colour codes and trailing white space are removed (#12250).
coloured_tail = "    Long.Tests.Case" + "x" * MAX_LOG_LINE + " [FAIL]" + "\x1b[0m" * 20 + " " * 40
far_tail = "    Long.Tests.Case" + "x" * MAX_LOG_LINE + " [FAIL]" + "\x1b[0m" * 20 + "z" * 70
marked_lines = []
check("dropped: a long line whose [FAIL] is followed by colour codes and spaces past 64 characters is counted, and one whose [FAIL] is far from its end is not",
      tried(lambda: (cr.failed_tests_of_log("".join(STAMP + x + "\n" for x in (coloured_tail, far_tail)), marked_lines), marked_lines)),
      ([], [len(STAMP + coloured_tail)]))
r_plain = tried(lambda: failing_run(["Job"], log_of(["A.B.One", "C.D.Two"]) + STAMP + plain_long + "\n"))
check("dropped: a run with a long log line that has no result marker is recorded as it is and is not marked truncated",
      tried(lambda: (names_of(r_plain), "truncated" in r_plain)), ([("A.B", "One"), ("C.D", "Two")], False))

# An artifact that cannot be read is skipped and counted, the run's other artifacts are still read, and the line is still written. A
# budget or call error from the API is not one of them and goes on up.
ARTS3 = {"artifacts": [{"id": 70 + i, "name": "ci-test-results-%d" % i, "size_in_bytes": 10, "expired": False} for i in range(2)]}
good_zip = make_zip({"P/darling-timing-0-main-1-a1.xml": XML.replace("A.B", "G.Good")})
TIMING = "P/darling-timing-0-main-1-a1.xml"


def zip_with_method(method):
    """A zip whose one timing file is stored with the compression method `method`."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(TIMING, XML, compress_type=method)
    return buf.getvalue()


def lzma_zip_overwritten():
    """A zip whose one timing file is stored with LZMA and whose compressed stream (after the 4 header and 5 property bytes) is overwritten."""
    data = bytearray(zip_with_method(zipfile.ZIP_LZMA))
    info = zipfile.ZipFile(io.BytesIO(bytes(data))).infolist()[0]
    at = info.header_offset
    first = at + 30 + int.from_bytes(data[at + 26:at + 28], "little") + int.from_bytes(data[at + 28:at + 30], "little")
    data[first + 9:first + info.compress_size] = b"\xff" * (info.compress_size - 9)
    return bytes(data)


def two_entries_for_one_offset():
    """A zip whose directory lists its one timing file twice, at the same offset."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(TIMING, XML)
        z.filelist.append(copy.copy(z.filelist[0]))
    return buf.getvalue()


def read_gives_warning(data):
    """True when this Python's zip module warns while it reads every file of `data` (the warning for two entries at one offset is newer)."""
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        try:
            with zipfile.ZipFile(io.BytesIO(data)) as z:
                for i in z.infolist():
                    with z.open(i) as f:
                        f.read()
        except Warning:
            return True
        except Exception:
            return False
    return False


unreadable = [("bytes that are not a zip", b"not a zip"),
              ("a member name with a number that does not parse", make_zip({"P/darling-timing-0-main-1-a" + "9" * 5000 + ".xml": XML})),
              ("an LZMA member whose compressed data is overwritten", lzma_zip_overwritten()),
              ("a valid BZIP2 member", zip_with_method(zipfile.ZIP_BZIP2))]
if read_gives_warning(two_entries_for_one_offset()):
    unreadable.append(("two directory entries for one offset", two_entries_for_one_offset()))
for label, bad in unreadable:
    stub_bad = StubApi({"repos/o/r/actions/runs/11/artifacts": ARTS3, "repos/o/r/actions/artifacts/70/zip": bad, "repos/o/r/actions/artifacts/71/zip": good_zip})
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        c_bad = tried(lambda: cr.classes_record(stub_bad, REPO, dict(RUN, run_attempt=1)))
    got_line = tried(lambda: written_or_error(c_bad)[1]["skipped_artifacts"])
    check("unreadable: an artifact with %s is skipped and counted, the other is read and the line is written" % label,
          tried(lambda: (c_bad["classes_ran"], c_bad["skipped_artifacts"], got_line, "truncated" in c_bad)), (["E.F", "G.Good"], 1, 1, False))
    check("unreadable: one line is printed with the run id and nothing from the artifact (%s)" % label,
          (len(out.getvalue().splitlines()), "11" in out.getvalue(), any(x in out.getvalue() for x in ("9999", "zip file", "digits", "timing")), "P/" in out.getvalue()),
          (1, True, False, False))

# The line for an artifact that cannot be read carries the error's type name and not its text (#12250).
try:
    zipfile.ZipFile(io.BytesIO(b"not a zip"))
    bad_type, bad_text = "", ""
except Exception as e:
    bad_type, bad_text = type(e).__name__, str(e)
stub_bad = StubApi({"repos/o/r/actions/runs/11/artifacts": ARTS3, "repos/o/r/actions/artifacts/70/zip": b"not a zip", "repos/o/r/actions/artifacts/71/zip": good_zip})
out = io.StringIO()
with contextlib.redirect_stdout(out):
    tried(lambda: cr.classes_record(stub_bad, REPO, dict(RUN, run_attempt=1)))
check("unreadable: the printed line carries the type name of the error and not its text",
      (bad_type != "" and bad_type in out.getvalue(), bad_text != "" and bad_text in out.getvalue()), (True, False))

# A file inside an artifact that is over MAX_MEMBER_BYTES is not read and the artifact counts once in skipped_artifacts, while the
# artifact's other files are read (#12250).
small_a, small_b = XML.replace("A.B", "G.Good"), XML.replace("A.B", "H.Other")
big_member = XML.replace("A.B", "Big.Class") + " " * 3000
member_zip = make_zip({"P/big-timing-a1.xml": big_member, "P/darling-timing-0-main-1-a1.xml": small_a, "P/lite-timing-0-main-1-a1.xml": small_b})
ARTS1 = {"artifacts": [{"id": 70, "name": "ci-test-results-0", "size_in_bytes": 10, "expired": False}]}
real_member_cap, cr.MAX_MEMBER_BYTES = cr.MAX_MEMBER_BYTES, max(len(small_a), len(small_b)) + 10
try:
    stub_member = StubApi({"repos/o/r/actions/runs/11/artifacts": ARTS1, "repos/o/r/actions/artifacts/70/zip": member_zip})
    c_member = tried(lambda: cr.classes_record(stub_member, REPO, dict(RUN, run_attempt=1)))
finally:
    cr.MAX_MEMBER_BYTES = real_member_cap
check("member size: an artifact with one file over the limit counts once as skipped, and the classes of its other files are read",
      tried(lambda: (c_member["skipped_artifacts"], c_member["classes_ran"])), (1, ["E.F", "G.Good", "H.Other"]))


class BudgetApi(StubApi):
    def __init__(self, routes, error, at="/71/"):
        super().__init__(routes)
        self.error = error
        self.at = at

    def raw(self, path):
        if self.at in path:
            raise self.error
        return super().raw(path)


BUDGET_ROUTES = {"repos/o/r/actions/runs/11/artifacts": ARTS3, "repos/o/r/actions/artifacts/70/zip": good_zip}
for err in (cr.OutOfBudget("the call budget is spent"), RuntimeError("gh api failed")):
    check("unreadable: %s from the API call is not swallowed" % type(err).__name__,
          tried(lambda: cr.classes_record(BudgetApi(BUDGET_ROUTES, err), REPO, dict(RUN, run_attempt=1))), "raised " + type(err).__name__)

# A sweep whose time ends inside a run's read (an OutOfBudget with time_stop at the second artifact) gives the line of what was read when the
# caller passes a list for the reason: the artifact not read is counted as skipped, the line is marked truncated and the error is in the
# list (#12250). At the first artifact nothing was read, a call that gives no list sees the error, and so does a stop that is not the
# sweep's time (the quota reserve or a rate-limit answer): no line is written then.
ended_late, ended_first, ended_quota = [], [], []
stopped_err = cr.OutOfBudget("the sweep's time is spent")
stopped_err.time_stop = True
quota_err = cr.OutOfBudget("150 REST calls are left of 1000, and 200 are kept for the other workflows")
late_line = tried(lambda: cr.classes_record(BudgetApi(BUDGET_ROUTES, stopped_err), REPO, dict(RUN, run_attempt=1), ended_late))
check("unreadable: an OutOfBudget at a later artifact, with a list for it, gives the line of what was read, the artifact not read counted as skipped, and the error in the list",
      tried(lambda: (late_line["classes_ran"], late_line["skipped_artifacts"], ended_late)), (["E.F", "G.Good"], 1, [stopped_err]))
check("unreadable: the line of a time stop inside the run is marked truncated, and one with no stop is not",
      tried(lambda: (late_line["truncated"], "truncated" in cr.classes_record(
          StubApi(dict(BUDGET_ROUTES, **{"repos/o/r/actions/artifacts/71/zip": good_zip})), REPO, dict(RUN, run_attempt=1)))), (True, False))
check("unreadable: an OutOfBudget at the first artifact is raised and the list stays empty",
      tried(lambda: (cr.classes_record(BudgetApi(BUDGET_ROUTES, stopped_err, "/70/"), REPO, dict(RUN, run_attempt=1), ended_first), ended_first)),
      "raised OutOfBudget")
check("unreadable: an OutOfBudget at a later artifact that is not a time stop is raised and the list stays empty",
      tried(lambda: (cr.classes_record(BudgetApi(BUDGET_ROUTES, quota_err), REPO, dict(RUN, run_attempt=1), ended_quota), ended_quota)),
      "raised OutOfBudget")
check("unreadable: a time stop at a later artifact with no list for it is raised (a boundary check)",
      tried(lambda: cr.classes_record(BudgetApi(BUDGET_ROUTES, stopped_err), REPO, dict(RUN, run_attempt=1))), "raised OutOfBudget")

# A record under every cap has no "truncated" key and is written as it always was: the same keys in the same order, and the line is the
# compact JSON of the record as it was before bound_record ran, so a change bound_record makes to such a record fails the check.
before_bound = []
real_bound = getattr(cr, "bound_record", lambda rec, *a, **k: rec)
cr.bound_record = lambda rec, *a, **k: (before_bound.append(json.dumps(rec, separators=(",", ":")) + "\n"), real_bound(rec, *a, **k))[1]
try:
    r_small = cr.attempt_record(api, REPO, dict(RUN), 1, 1, {})
    c_small = cr.classes_record(api4, REPO, dict(RUN, run_attempt=2))
finally:
    cr.bound_record = real_bound
KEYS = ["run_id", "attempt", "workflow", "event", "branch", "head_sha", "pr", "fork", "conclusion", "created_at", "finished_at", "failed_jobs", "failed", "logs"]
check("record: a record under every cap has the keys it always had and no truncated key",
      (list(r_small), list(c_small)), (KEYS, ["kind", "run_id", "attempt", "created_at", "classes_ran", "skipped_artifacts"]))
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    cr.append_lines(tmp, [r_small, c_small])
    with open(os.path.join(tmp, "runs", "2026-12-09.jsonl"), "rb") as f:
        written = f.read()
check("record: the line written for a record under every cap is its compact JSON from before bound_record ran",
      (len(before_bound), written), (2, "".join(before_bound).encode("utf-8")))

# The size backstop: a name is capped in characters and the limit is in serialized bytes, so a record of capped names can pass the limit.
# A line over MAX_LINE bytes is written with its longest list halved until it fits (a list of one becomes empty) and the record marked,
# and one that is still over with every list empty raises before anything is written.
big = {"failed": [{"class": "c" * 1000 + str(i), "method": "m"} for i in range(MAX_LINE // 1000 + 100)], "failed_jobs": ["j"], "classes_ran": None}
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        n = tried(lambda: cr.append_lines(tmp, [dict(mk(4711), **big), mk(4712)]))
    lines = tried(lambda: open(os.path.join(tmp, "runs", "2026-12-09.jsonl"), "rb").read().splitlines())
    check("backstop: a line over the size limit is written under it with its longest list halved, the others kept and the record marked",
          tried(lambda: (n, [len(x) < MAX_LINE for x in lines], [(json.loads(x)["run_id"], json.loads(x).get("failed"), json.loads(x).get("failed_jobs"),
                                                              json.loads(x).get("classes_ran"), json.loads(x).get("truncated")) for x in lines])),
          (2, [True, True], [(4711, big["failed"][:len(big["failed"]) // 2], ["j"], None, True), (4712, None, None, None, None)]))
    check("backstop: one line is printed and it names the run", (len(out.getvalue().splitlines()), "4711" in out.getvalue(), "4712" in out.getvalue()), (1, True, False))

# A record of MAX_LIST capped names whose characters serialize to several bytes each passes the size limit: it is written under it, marked,
# and each list holds the first entries of its capped, sorted list.
wide_names = [wide(i) for i in range(MAX_LIST)]
r_wide = tried(lambda: failing_run(wide_names, "".join(STAMP + "    %s.%s [FAIL]\n" % (n, "\u00e9" * MAX_NAME) for n in wide_names), only_first=True))
raw_w, w, said_w = written_or_error(r_wide)
check("backstop: a record of capped names that is over the size limit in bytes is written under it, marked, with each list's first entries",
      tried(lambda: (len(r_wide["failed"]), len(r_wide["failed_jobs"]), "truncated" in r_wide, len(raw_w) <= MAX_LINE, w["truncated"],
                     prefix_kept(w["failed"], r_wide["failed"]), prefix_kept(w["failed_jobs"], r_wide["failed_jobs"]))),
      # The record is marked before the size limit applies: of its MAX_LIST failed jobs only the first logs are read (#12257).
      (MAX_LIST, MAX_LIST, True, True, True, True, True))
c_wide = tried(lambda: classes_line(wide_names))
raw_c, c_w, said_c = written_or_error(c_wide)
check("backstop: a classes line of capped names over the size limit in bytes is written under it, marked, with the first classes",
      tried(lambda: (len(c_wide["classes_ran"]), "truncated" in c_wide, len(raw_c) <= MAX_LINE, c_w["truncated"], prefix_kept(c_w["classes_ran"], c_wide["classes_ran"]))),
      (MAX_LIST, False, True, True, True))
check("backstop: a size cut prints one line naming the run", (len(said_w.splitlines()), "11" in said_w, len(said_c.splitlines())), (1, True, 1))

# Only one list is long: the others keep every entry.
r_one = tried(lambda: failing_run(["Job A", "Job B"], "".join(STAMP + "    %s.%s [FAIL]\n" % (n, "\u00e9" * MAX_NAME) for n in wide_names)))
raw_o, one_w, _said = written_or_error(r_one)
check("backstop: a record with one long list cuts that list and keeps the others whole",
      tried(lambda: (len(raw_o) <= MAX_LINE, one_w["truncated"], one_w["failed_jobs"], one_w["logs"], prefix_kept(one_w["failed"], r_one["failed"]))),
      (True, True, ["Job A", "Job B"], "ok", True))
# A list of one becomes empty, and a null list stays null.
single = dict(mk(4740), failed=[{"class": "c" * MAX_LINE, "method": "m"}], failed_jobs=["j"], classes_ran=None)
with contextlib.redirect_stdout(io.StringIO()):
    one_line = tried(lambda: json.loads(cr.record_line(single)))
check("backstop: a list of one that does not fit becomes empty, the others are kept and a null list stays null",
      tried(lambda: (one_line["failed"], one_line["failed_jobs"], one_line["classes_ran"], one_line["truncated"])), ([], ["j"], None, True))
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    try:
        cr.append_lines(tmp, [mk(4720), dict(mk(4721), head_sha="s" * MAX_LINE)])
        got_msg = "no error"
    except RuntimeError as e:
        got_msg = "raised RuntimeError " + str(e)
    except Exception as e:
        got_msg = "raised " + type(e).__name__
    check("backstop: a line still over the limit with its lists emptied raises naming the run and nothing is written",
          ("4721" in got_msg, got_msg.startswith("raised RuntimeError"), os.listdir(tmp)), (True, True, []))
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    exact = dict(mk(4730), head_sha="")
    exact["head_sha"] = "s" * (MAX_LINE - len(json.dumps(exact, separators=(",", ":"))) - 1)
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        n = tried(lambda: cr.append_lines(tmp, [exact]))
    with open(os.path.join(tmp, "runs", "2026-12-09.jsonl"), "rb") as f:
        written = f.read()
    check("backstop: a line of exactly the limit is written as it is",
          (n, len(written), written == (json.dumps(exact, separators=(",", ":")) + "\n").encode("utf-8"), out.getvalue()), (1, MAX_LINE, True, ""))

# -- what a sweep reads and writes in total (#12257) ----------------------------------------------------------------------------------
# A day file has a ceiling and a share for fork runs, the logs of only some of a run's failed jobs are read, one log is read only to a byte
# limit, and a run's result artifacts are read only to a count. The limits are read from the script (one it lacks fails a check, see
# `const`), and a check that needs a small one sets it on the loaded module.
MAX_LOGS = const("MAX_FAILED_LOGS_PER_RUN", 20)
MAX_ARTS = const("MAX_RESULT_ARTIFACTS_PER_RUN", 40)
MAX_SWEEP = const("MAX_SWEEP_SECONDS", 720)


@contextlib.contextmanager
def lowered(name, value):
    """The script's constant `name` set to `value` inside the block and put back after it. A script without it fails a check."""
    had, old = hasattr(cr, name), getattr(cr, name, None)
    if not had:
        failures.append(f"{name}: the script has no such constant")
    setattr(cr, name, value)
    try:
        yield
    finally:
        if had:
            setattr(cr, name, old)
        else:
            delattr(cr, name)


def with_lists(i, names):
    """A record of run `i` on the 9th whose three lists hold `names`."""
    return dict(mk(i), failed=[{"class": n, "method": "m"} for n in names], failed_jobs=list(names), classes_ran=list(names))


def line_size(rec):
    return len(cr.record_line(rec).encode("utf-8"))


def append_said(tmp, recs, said=None):
    """(the lines append_lines wrote, what it printed). `said` is the set of runs already named, shared between calls like a sweep's."""
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        n = cr.append_lines(tmp, recs) if said is None else cr.append_lines(tmp, recs, said=said)
    return n, out.getvalue()


def day_records(tmp):
    with open(os.path.join(tmp, "runs", "2026-12-09.jsonl"), encoding="utf-8") as f:
        return [json.loads(x) for x in f]


# A record that would pass a day file's ceiling is written as a key-only line (#12250): `kind` when it has one, `run_id`, `attempt`,
# `created_at`, `truncated` and, for a fork run, `fork`, and nothing else.
# The ceiling is set so that the first record fits, the second (long lists) does not, and the third fits alone but not after the first two
# are in the file or queued for it.
rec_a, rec_e = with_lists(4801, ["A"]), with_lists(4805, ["E", "F"])
rec_b = dict(with_lists(4802, ["B%03d" % i for i in range(40)]), classes_ran=None)


def key_line_of(r):
    """The key-only line of record `r`, built field by field here."""
    out = {k: r[k] for k in ("kind", "run_id", "attempt", "created_at") if k in r}
    out["truncated"] = True
    if r.get("fork") is True:
        out["fork"] = True
    return out


ceiling = line_size(rec_a) + line_size(key_line_of(rec_b)) + line_size(rec_e) - 1
with lowered("MAX_DAY_FILE_BYTES", ceiling):
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        first = tried(lambda: append_said(tmp, [rec_a, rec_b]))
        got_lines = tried(lambda: day_records(tmp))
        check("day ceiling: a record that fits is written whole, one that would pass the ceiling is a line of its key fields only, and its key lands",
              tried(lambda: (first[0], got_lines == [rec_a, key_line_of(rec_b)], ("run", 4802, 1) in cr.recorded_keys(tmp))), (2, True, True))
        check("day ceiling: the key-only line of a run record is its run_id, attempt, created_at and truncated",
              tried(lambda: got_lines[1]), {"run_id": 4802, "attempt": 1, "created_at": "2026-12-09T00:00:00Z", "truncated": True})
        check("day ceiling: one line is printed and it names the run that was cut",
              tried(lambda: (len(first[1].splitlines()), "4802" in first[1], "4801" in first[1])), (1, True, False))
        # The file's size on disk counts: a record that fits an empty file is cut after the two above.
        later = tried(lambda: append_said(tmp, [rec_e]))
        check("day ceiling: the size of the file on disk counts", tried(lambda: (later[0], day_records(tmp)[-1] == key_line_of(rec_e))), (1, True))
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        queued = tried(lambda: append_said(tmp, [rec_a, rec_b, rec_e]))
        check("day ceiling: the lines queued in the same call count", tried(lambda: (queued[0], day_records(tmp) == [rec_a, key_line_of(rec_b), key_line_of(rec_e)])), (3, True))
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    whole = tried(lambda: append_said(tmp, [rec_a, rec_b, rec_e]))
    check("day ceiling: with the ceiling at its value the same records are written whole and nothing is printed",
          tried(lambda: (whole, day_records(tmp) == [rec_a, rec_b, rec_e])), ((3, ""), True))


# The records of fork runs have their own share of a day file: a record with a true `fork` whose line would take the fork lines of its
# day file (those on disk, and those queued in the call) past it is written as a key-only line, with a printed line naming the run,
# and a same-repo record queued after it in the same call is held only to the day file's ceiling.
fork_a, fork_b = dict(with_lists(4901, ["A"]), fork=True, logs="ok"), dict(with_lists(4902, ["B%03d" % i for i in range(40)]), fork=True, logs="ok")
same_c = dict(with_lists(4903, ["C%03d" % i for i in range(40)]), fork=False, logs="ok")
fork_e = dict(with_lists(4905, ["E", "F"]), fork=True, logs="ok")
# Each of fork_a and fork_e fits the share alone, and the two together do not.
fork_share = line_size(fork_a) + line_size(fork_e) - 1
with lowered("MAX_FORK_DAY_BYTES", fork_share):
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        queued_f = tried(lambda: append_said(tmp, [fork_a, fork_b, same_c]))
        check("fork share: a fork record past the fork share is written as a key-only line that keeps fork, a same-repo record queued after it is written whole",
              tried(lambda: (queued_f[0], day_records(tmp) == [fork_a, key_line_of(fork_b), same_c])), (3, True))
        check("fork share: one line is printed and it names the fork run that was cut",
              tried(lambda: (len(queued_f[1].splitlines()), "4902" in queued_f[1], "4901" in queued_f[1], "4903" in queued_f[1])), (1, True, False, False))
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        both_f = tried(lambda: append_said(tmp, [fork_a, fork_e]))
        check("fork share: the fork lines queued in the same call count",
              tried(lambda: (both_f[0], day_records(tmp) == [fork_a, key_line_of(fork_e)], "4905" in both_f[1])), (2, True, True))
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        tried(lambda: append_said(tmp, [fork_a]))
        later_f = tried(lambda: append_said(tmp, [fork_e]))
        check("fork share: the fork lines already on disk count", tried(lambda: (later_f[0], day_records(tmp)[-1] == key_line_of(fork_e))), (1, True))
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        tried(lambda: append_said(tmp, [same_c]))
        after_same = tried(lambda: append_said(tmp, [fork_e]))
        check("fork share: the lines of same-repo runs on disk do not count against the fork share",
              tried(lambda: (after_same[0], after_same[1], day_records(tmp) == [same_c, fork_e])), (1, "", True))
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    whole_f = tried(lambda: append_said(tmp, [fork_a, fork_b, same_c, fork_e]))
    check("fork share: with the share at its value the same records are written whole and nothing is printed",
          tried(lambda: (whole_f, day_records(tmp) == [fork_a, fork_b, same_c, fork_e])), ((4, ""), True))
# Both sides of the share: fork lines that total exactly the share are written whole, and one byte less of share makes the later one a
# key-only line (the check above, with the share at that value less one). The whole side passes without the key-only line.
with lowered("MAX_FORK_DAY_BYTES", fork_share + 1):
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        exact_f = tried(lambda: append_said(tmp, [fork_a, fork_e]))
        check("fork share: fork lines that total exactly the share are written whole and nothing is printed (a boundary check)",
              tried(lambda: (exact_f, day_records(tmp) == [fork_a, fork_e])), ((2, ""), True))

# A record whose key-only line would still pass the higher size of the day file is left out (#12250): it is not in the file and its key is
# not on the branch, so a later sweep reads the run again, and the line that names it is printed once per run in a sweep.
hard_day = line_size(rec_a) + line_size(key_line_of(rec_b)) + line_size(key_line_of(rec_e)) - 1
with lowered("MAX_DAY_FILE_BYTES", line_size(rec_a)), lowered("MAX_DAY_FILE_HARD_BYTES", hard_day):
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        sweep_said = set()
        left = tried(lambda: append_said(tmp, [rec_a, rec_b, rec_e], sweep_said))
        check("day hard size: a record whose key-only line would pass it is not written and its key is not on the branch, the others are written",
              tried(lambda: (left[0], day_records(tmp) == [rec_a, key_line_of(rec_b)], ("run", 4805, 1) in cr.recorded_keys(tmp))), (2, True, False))
        check("day hard size: one printed line names the run that was left out",
              tried(lambda: len([x for x in left[1].splitlines() if "4805" in x])), 1)
        again = tried(lambda: append_said(tmp, [rec_e], sweep_said))
        check("day hard size: the same run in the same sweep is not named again, and nothing is written", again, (0, ""))
        later = tried(lambda: append_said(tmp, [rec_e]))
        check("day hard size: a later sweep reads the run again and names it again",
              tried(lambda: (later[0], len([x for x in later[1].splitlines() if "4805" in x]), ("run", 4805, 1) in cr.recorded_keys(tmp))), (0, 1, False))
# The fork lines have a hard size of their own, and a same-repo record queued after a left-out fork record is held only to the day file's.
hard_fork = line_size(fork_a) + line_size(key_line_of(fork_b)) + line_size(key_line_of(fork_e)) - 1
with lowered("MAX_FORK_DAY_BYTES", line_size(fork_a)), lowered("MAX_FORK_DAY_HARD_BYTES", hard_fork):
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        left_f = tried(lambda: append_said(tmp, [fork_a, fork_b, fork_e, same_c]))
        check("fork hard size: a fork record whose key-only line would pass it is not written and its key is not on the branch, a same-repo record after it is written whole",
              tried(lambda: (left_f[0], day_records(tmp) == [fork_a, key_line_of(fork_b), same_c], ("run", 4905, 1) in cr.recorded_keys(tmp))),
              (3, True, False))
        check("fork hard size: one printed line names the fork run that was left out",
              tried(lambda: len([x for x in left_f[1].splitlines() if "4905" in x])), 1)

# A key-only line is read like any other by the readers in this script: its key is found (so the run is not written again), and the bytes of
# a key-only line of a fork run count for the fork share. A classes line keeps its kind.
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    os.makedirs(os.path.join(tmp, "runs"))
    key_fp = os.path.join(tmp, "runs", "2026-12-09.jsonl")
    key_classes = key_line_of(dict(mk(4950), kind="classes"))
    write_lines(key_fp, [fork_a, key_line_of(fork_b), key_classes])
    fork_lines = sum(len(json.dumps(x, separators=(",", ":"))) + 1 for x in (fork_a, key_line_of(fork_b)))
    seen_sizes = {}
    seen_keys = tried(lambda: sorted(cr.recorded_keys(tmp, date(2026, 12, 9), date(2026, 12, 9), seen_sizes)))
    check("key-only line: recorded_keys finds every key, and counts the bytes of the fork lines, a key-only one included",
          (seen_keys, seen_sizes), ([("classes", 4950, 1), ("run", 4901, 1), ("run", 4902, 1)], {key_fp: fork_lines}))
    check("key-only line: a record whose key is on the branch as a key-only line is not written again", tried(lambda: append_said(tmp, [fork_b])), (0, ""))
with lowered("MAX_DAY_FILE_BYTES", 1):
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        tried(lambda: append_said(tmp, [dict(mk(4951), kind="classes", fork=True, classes_ran=["A"], skipped_artifacts=2)]))
        check("key-only line: a classes line of a fork run past a ceiling is exactly its kind, run_id, attempt, created_at, truncated and fork",
              tried(lambda: day_records(tmp)),
              [{"kind": "classes", "run_id": 4951, "attempt": 1, "created_at": "2026-12-09T00:00:00Z", "truncated": True, "fork": True}])

# A day file is read once for its keys and its fork lines (#12250): a fork record queued for it does not read it a second time.
read_paths = []
real_open = open


def counting_open(path, mode="r", *a, **kw):
    if str(path).endswith("2026-12-09.jsonl") and "r" in mode:
        read_paths.append(path)
    return real_open(path, mode, *a, **kw)


with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    tried(lambda: append_said(tmp, [fork_a]))
    cr.open = counting_open
    try:
        tried(lambda: append_said(tmp, [fork_e]))
    finally:
        del cr.open
check("day file read: a day file with fork lines is opened for reading once when a fork record is queued for it", len(read_paths), 1)

# A classes line of a fork run carries "fork": true, and one of a same-repo run has no such key and is written as the literal line below.
c_fork = tried(lambda: cr.classes_record(api4, REPO, dict(RUN, run_attempt=2, head_repository={"full_name": "x/fork"})))
c_same = tried(lambda: cr.classes_record(api4, REPO, dict(RUN, run_attempt=2)))
SAME_LINE = '{"kind":"classes","run_id":11,"attempt":2,"created_at":"2026-12-09T00:00:00Z","classes_ran":["A.B","E.F","L.M"],"skipped_artifacts":1}\n'
check("fork share: a classes line of a fork run carries fork: true after the line's other fields, and the fields are the same-repo line's",
      tried(lambda: (c_fork["fork"], list(c_fork)[-1], {k: v for k, v in c_fork.items() if k != "fork"} == c_same)), (True, "fork", True))
check("fork share: a classes line of a same-repo run has no fork key and is written byte for byte as the literal line",
      tried(lambda: ("fork" in c_same, written_line(c_same)[0] == SAME_LINE.encode("utf-8"))), (False, True))


def logs_run(jobs):
    """(the record, the log paths asked for) of a failed run whose failed jobs are the (id, name) pairs `jobs`, each with a log of its own."""
    routes = {"repos/o/r/actions/runs/11/attempts/1/jobs": {"total_count": len(jobs), "jobs": [{"id": i, "name": n, "conclusion": "failure"} for i, n in jobs]}}
    routes.update({"repos/o/r/actions/jobs/%d/logs" % i: log_of(["Ns.C%03d.M" % i]).encode() for i, _n in jobs})
    stub = StubApi(routes)
    rec = cr.attempt_record(stub, REPO, dict(RUN, pull_requests=[{"number": 1}]), 1, 1, {})
    return rec, sorted(c for c in stub.calls if c.endswith("/logs"))


def log_paths(ids):
    return sorted("repos/o/r/actions/jobs/%d/logs" % i for i in ids)


# Failed jobs are read in order of name, then id, and only the first MAX_LOGS of them. The ids run opposite to the names here.
over_jobs = [(100 - i, "Job %02d" % i) for i in range(MAX_LOGS + 3)]
read_ids = [100 - i for i in range(MAX_LOGS)]
over = tried(lambda: logs_run(over_jobs))
check("logs per run: a run with more failed jobs than the limit reads the logs of the first ones by name and lists every failed job",
      tried(lambda: (over[1] == log_paths(read_ids), over[0]["failed_jobs"] == sorted(n for _i, n in over_jobs),
                     sorted(f["class"] for f in over[0]["failed"]) == sorted("Ns.C%03d" % i for i in read_ids))), (True, True, True))
check("logs per run: such a run says partial and is marked", tried(lambda: (over[0]["logs"], over[0]["truncated"])), ("partial", True))
exact = tried(lambda: logs_run(over_jobs[:MAX_LOGS]))
check("logs per run: a run with exactly the limit reads every log, says ok and is not marked",
      tried(lambda: (len(exact[1]), exact[0]["logs"], "truncated" in exact[0])), (MAX_LOGS, "ok", False))
tied = tried(lambda: logs_run([(i, "Same") for i in range(MAX_LOGS + 5, 0, -1)]))
check("logs per run: jobs of one name are read in order of their ids",
      tried(lambda: (tied[1] == log_paths(range(1, MAX_LOGS + 1)), tied[0]["failed_jobs"], tied[0]["logs"])), (True, ["Same"], "partial"))


class LimitApi(StubApi):
    """A stub whose raw honours `limit` as Api.raw does (at most limit + 1 bytes of a response) and keeps the limits it was asked for."""

    def __init__(self, routes):
        super().__init__(routes)
        self.limits = []

    def raw(self, path, limit=None):
        self.limits.append(limit)
        data = super().raw(path)
        return data if limit is None or data is None else data[:limit + 1]


def limited_run(text):
    """(the record, the limits asked for) of a failed run whose one failed job has the log `text`."""
    stub = LimitApi({"repos/o/r/actions/runs/11/attempts/1/jobs": {"total_count": 1, "jobs": [{"id": 1, "name": "Job", "conclusion": "failure"}]},
                     "repos/o/r/actions/jobs/1/logs": text.encode()})
    return cr.attempt_record(stub, REPO, dict(RUN, pull_requests=[{"number": 1}]), 1, 1, {}), stub.limits


# A log over the byte limit is kept to its last whole line inside the limit: the result line before the limit is recorded, the one that
# crosses it and the one after it are not.
LIMIT = 3000
before_line = STAMP + "    A.B.Before [FAIL]\n"
over_log = (before_line + "p\n" * ((LIMIT - 10 - len(before_line)) // 2) + STAMP + "    Straddle.Tests.Case [FAIL]\n" + STAMP + "    C.D.After [FAIL]\n")
need = LIMIT - len(before_line)
exact_log = before_line + "p\n" * (need // 2) + "p" * (need % 2)
with lowered("MAX_LOG_BYTES", LIMIT):
    cut_run = tried(lambda: limited_run(over_log))
    check("log limit: a log over the limit is read to its last whole line, the record is partial and marked, and the limit is asked for",
          tried(lambda: (names_of(cut_run[0]), cut_run[0]["logs"], cut_run[0]["truncated"], cut_run[1])), ([("A.B", "Before")], "partial", True, [LIMIT]))
    exact_run = tried(lambda: limited_run(exact_log))
    check("log limit: a log of exactly the limit is read whole",
          tried(lambda: (len(exact_log), names_of(exact_run[0]), exact_run[0]["logs"], "truncated" in exact_run[0], exact_run[1])),
          (LIMIT, [("A.B", "Before")], "ok", False, [LIMIT]))
    one_run = tried(lambda: limited_run(exact_log + "q"))
    check("log limit: a log one byte over the limit is cut",
          tried(lambda: (names_of(one_run[0]), one_run[0]["logs"], one_run[0]["truncated"])), ([("A.B", "Before")], "partial", True))

# The classes of one run are bounded between its artifacts: the set handed on holds at most MAX_LIST + 1 names, and the record is what the
# whole sorted list gives. The artifacts interleave the names, and two names over the length cap are one name once cut.
classes_total = 2 * MAX_LIST + 600
long_names = ["A" * (MAX_NAME + 50), "A" * (MAX_NAME + 80)]
parts = [["C%05d.X" % i for i in range(k, classes_total, 3)] + ([long_names[k - 1]] if k else []) for k in range(3)]


def classes_over(names_by_artifact):
    arts = [{"id": 80 + i, "name": "ci-test-results-%d" % i, "size_in_bytes": 10, "expired": False} for i in range(len(names_by_artifact))]
    routes = {"repos/o/r/actions/runs/11/artifacts": {"artifacts": arts}}
    for i, names in enumerate(names_by_artifact):
        xml = "<assemblies><assembly><collection>" + "".join('<test result="Pass" type="%s" />' % n for n in names) + "</collection></assembly></assemblies>"
        routes["repos/o/r/actions/artifacts/%d/zip" % (80 + i)] = make_zip({"a-timing.xml": xml})
    return cr.classes_record(StubApi(routes), REPO, dict(RUN, run_attempt=1))


handed, real_b = [], cr.bound_record
cr.bound_record = lambda rec, *a, **k: (handed.append(len(rec["classes_ran"])), real_b(rec, *a, **k))[1]
try:
    c_run = tried(lambda: classes_over(parts))
finally:
    cr.bound_record = real_b
c_want = real_b({"kind": "classes", "run_id": 11, "attempt": 1, "created_at": RUN["created_at"], "classes_ran": sorted(n for p in parts for n in p), "skipped_artifacts": 0})
check("class names: a run whose artifacts hold more names than the limit has the record the whole sorted list gives, marked, and no more than the limit + 1 reach bound_record",
      tried(lambda: (c_run == c_want, len(c_run["classes_ran"]), c_run["classes_ran"] == sorted(c_run["classes_ran"]), c_run["truncated"], handed[0] <= MAX_LIST + 1)),
      (True, MAX_LIST, True, True, True))

# The failed tests of one run are bounded between its logs: the set handed on holds at most MAX_LIST + 1 entries, and the record is the
# one bound_record gives for the whole sorted list. Two names that are cut to one class (their classes differ only after the cap) and are
# in order before the cut and out of order after it sit at the edge of the list, so the entry kept is the first in the uncut order.
f_base = "N.T01998" + "q" * (MAX_NAME - 8)
f_names = [["N.T%05d.M" % i for i in range(k, 2 * MAX_LIST + 600, 3)] for k in range(3)]
f_names[0].append(f_base + "a.Z")
f_names[2].append(f_base + "b.A")


def run_of_logs(texts):
    """The record of a failed run with one failed job for each of the log texts `texts`."""
    jobs = [{"id": i + 1, "name": "Job %d" % (i + 1), "conclusion": "failure"} for i in range(len(texts))]
    routes = {"repos/o/r/actions/runs/11/attempts/1/jobs": {"total_count": len(jobs), "jobs": jobs}}
    routes.update({"repos/o/r/actions/jobs/%d/logs" % (i + 1): t.encode() for i, t in enumerate(texts)})
    return cr.attempt_record(StubApi(routes), REPO, dict(RUN, pull_requests=[{"number": 1}]), 1, 1, {})


f_handed, f_real = [], cr.bound_record
cr.bound_record = lambda rec, *a, **k: (f_handed.append(len(rec["failed"])), f_real(rec, *a, **k))[1]
try:
    f_rec = tried(lambda: run_of_logs([log_of(n) for n in f_names]))
finally:
    cr.bound_record = f_real
f_want = f_real({"failed": [{"class": c, "method": m} for c, m in sorted(cr.split_test_name(n) for p in f_names for n in p)]})
check("failed tests: logs that together hold more tests than the limit give the record the whole sorted list gives, and no more than the limit + 1 "
      "reach bound_record",
      tried(lambda: (f_rec["failed"] == f_want["failed"], len(f_rec["failed"]), f_rec["truncated"], f_handed[0] <= MAX_LIST + 1)), (True, MAX_LIST, True, True))
check("failed tests: of two tests cut to one class, the one first in the uncut order is kept",
      tried(lambda: [f["method"] for f in f_rec["failed"] if f["class"] == f_base]), ["Z"])

# A run's result artifacts are read to a count: the first MAX_ARTS in order of name, then id, and the rest are counted in skipped_artifacts.


def artifact_run(arts, left=1000):
    """(the classes line, the zip paths asked for) of a run whose result artifacts are the (name, id) pairs `arts`, in listing order, each
    holding `zdata`, with `left` calls in the budget."""
    routes = {"repos/o/r/actions/runs/11/artifacts": {"artifacts": [{"id": i, "name": n, "size_in_bytes": 10, "expired": False} for n, i in arts]}}
    routes.update({"repos/o/r/actions/artifacts/%d/zip" % i: zdata for _n, i in arts})
    stub = StubApi(routes, left=left)
    return cr.classes_record(stub, REPO, dict(RUN, run_attempt=2)), [c for c in stub.calls if c.endswith("/zip")]


def zip_path(i):
    return "repos/o/r/actions/artifacts/%d/zip" % i


many_arts = [("ci-test-results-%03d" % i, 5000 - i) for i in range(MAX_ARTS + 3)]
many = tried(lambda: artifact_run(list(reversed(many_arts))))
check("result artifacts: a run with more than the limit reads the first ones in order of name and counts the rest as skipped",
      tried(lambda: (many[1] == [zip_path(5000 - i) for i in range(MAX_ARTS)], many[0]["skipped_artifacts"], many[0]["classes_ran"])), (True, 3, ["A.B", "E.F", "L.M"]))
at_arts = tried(lambda: artifact_run(many_arts[:MAX_ARTS]))
check("result artifacts: a run with exactly the limit reads every one and skips none", tried(lambda: (len(at_arts[1]), at_arts[0]["skipped_artifacts"])), (MAX_ARTS, 0))
check("result artifacts: the budget check counts the artifacts that will be read",
      tried(lambda: (artifact_run(many_arts, left=MAX_ARTS)[0] is not None, artifact_run(many_arts, left=MAX_ARTS - 1)[0] is None)), (True, True))
with lowered("MAX_RESULT_ARTIFACTS_PER_RUN", 2):
    tied_arts = tried(lambda: artifact_run([("ci-test-results-1", 30), ("ci-test-results-1", 10), ("ci-test-results-1", 20)]))
    check("result artifacts: artifacts of one name are read in order of their ids",
          tried(lambda: (tied_arts[1] == [zip_path(10), zip_path(20)], tied_arts[0]["skipped_artifacts"])), (True, 1))

# A log's lines end at "\n" only, and one "\r" before it is dropped: a log with "\r\n" ends gives the tests a "\n" log gives, and a form feed,
# a line separator or another character that str.splitlines() splits at does not end a result line.
crlf_names = ["A.B.One", "C.D.Two"]
check("log lines: a log with CR LF line ends gives the tests a log with LF line ends gives",
      tried(lambda: (cr.failed_tests_of_log("".join(STAMP + "    %s [FAIL]\r\n" % n for n in crlf_names)), cr.failed_tests_of_log(log_of(crlf_names)))),
      ([("A.B", "One"), ("C.D", "Two")], [("A.B", "One"), ("C.D", "Two")]))
SEPARATORS = ["\x0b", "\x0c", "\x1c", "\x1d", "\x1e", "\x85", "\u2028", "\u2029"]
check("log lines: a result line with a character inside it that str.splitlines() splits at is one line",
      tried(lambda: [failed_of("    A.B.T%sx [FAIL]" % s) for s in SEPARATORS]), [[("A.B", "T%sx" % s)] for s in SEPARATORS])

# A run with no head repository is recorded as a fork.
no_repo = {k: v for k, v in ok_run.items() if k != "head_repository"}
check("record: a run with no head repository is recorded as a fork",
      tried(lambda: tuple(cr.attempt_record(StubApi({}), REPO, r, 1, 1, {})["fork"] for r in (no_repo, dict(ok_run, head_repository=None)))), (True, True))

# publish stages the files the sweep wrote and README.md, not the whole runs/ folder: an untracked file there stays out of the commit.
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    remote = os.path.join(tmp, "remote.git")
    sh("git", "init", "-q", "--bare", remote)
    work = os.path.join(tmp, "w")
    cr.sync(work, remote)
    os.makedirs(os.path.join(work, "runs", "later"))
    for name in ("runs/notes.txt", "runs/2026-12-30.jsonl.bak", "runs/later/part"):
        with open(os.path.join(work, name), "w", encoding="utf-8", newline="\n") as f:
            f.write("not a json line\n")
    n = tried(lambda: cr.publish(work, remote, [mk(1), mk(2, created="2026-12-10T00:00:00Z")]))
    check("publish: the commit holds the day files the sweep wrote and README.md, and not the other files under runs/",
          (n, sorted(sh("git", "-C", remote, "ls-tree", "-r", "--name-only", "ci-data").splitlines())),
          (2, ["README.md", "runs/2026-12-09.jsonl", "runs/2026-12-10.jsonl"]))
    check("publish: the files left alone are still in the data folder", (os.path.exists(os.path.join(work, "runs", "notes.txt")),
                                                                      os.path.exists(os.path.join(work, "runs", "later", "part"))), (True, True))

# git's error text is one line: a push that loses every try says why with its lines joined, and so does a git command that fails.
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    remote = os.path.join(tmp, "remote.git")
    sh("git", "init", "-q", "--bare", remote)
    first, second = os.path.join(tmp, "a"), os.path.join(tmp, "b")
    cr.sync(first, remote)
    cr.publish(first, remote, [mk(1)])
    cr.sync(first, remote)
    cr.sync(second, remote)
    cr.publish(second, remote, [mk(2)])
    try:
        cr.publish(first, remote, [mk(3)], tries=1)
        got = "no error"
    except RuntimeError as e:
        got = str(e)
    check("publish: a push that fails says why on one line", ("\n" in got, got != "no error"), (False, True))
    real_run_git, real_popen_git = cr.subprocess.run, cr.subprocess.Popen

    class FailingGit:
        """The process a `git` call starts, run through Popen directly or through subprocess.run: it has failed with a message over several lines."""
        returncode = 1

        def __init__(self, args, **kw):
            self.args = args

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            pass

        def communicate(self, input=None, timeout=None):
            return "", "fatal: first line\n\n  second   line\nthird line\n"

        def poll(self):
            return self.returncode

        def kill(self):
            pass

    cr.subprocess.Popen = FailingGit
    try:
        cr.git(tmp, "status")
        got = "no error"
    except RuntimeError as e:
        got = str(e)
    finally:
        cr.subprocess.Popen = real_popen_git
    check("git: an error's text is joined on one line", ("\n" in got, "first line second line third line" in got), (False, True))
    # A remote git cannot read says why on one line, and so does a gh call that keeps failing.
    try:
        cr.sync(os.path.join(tmp, "c"), os.path.join(tmp, "no-such-remote.git"))
        got = "no error"
    except RuntimeError as e:
        got = str(e)
    check("sync: a remote that cannot be read fails with its error text on one line", ("\n" in got, got != "no error"), (False, True))
    cr.subprocess.run = lambda args, **kw: subprocess.CompletedProcess(args, 1, b"", b"first line\n\n  second   line\nthird line\n")
    real_sleep, cr.time.sleep = cr.time.sleep, lambda s: None
    try:
        gh_api = cr.Api(10)
        gh_api.check_reserve = lambda: None
        gh_api.raw("repos/o/r/actions/runs/1")
        got = "no error"
    except RuntimeError as e:
        got = str(e)
    finally:
        cr.subprocess.run = real_run_git
        cr.time.sleep = real_sleep
    check("api: a call that keeps failing fails with its error text on one line", ("\n" in got, "first line second line third line" in got), (False, True))

# -- the rate-limit reserve for the other workflows (#11106) ---------------------------------------------------------------------------
# GITHUB_TOKEN's hourly quota is shared by every workflow in the repository. A sweep reads `gh api rate_limit` (free) before its first
# call and every 25 calls, stops when what is left is under the reserve, and still publishes what it recorded. `gh` is stubbed in
# subprocess; git is real, against a bare remote in a temp folder.
real_run = subprocess.run
real_popen = subprocess.Popen


class FakeGh:
    """The process a stubbed `gh` call gives when the script starts it with Popen (a log read): it has finished, and its stdout holds what
    the stub answered."""

    def __init__(self, done, kw):
        self.stdout = io.BytesIO(done.stdout)
        self.returncode = done.returncode
        if kw.get("stderr") is not None:
            kw["stderr"].write(done.stderr)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.stdout.close()

    def poll(self):
        return self.returncode

    def wait(self, timeout=None):
        return self.returncode

    def kill(self):
        pass


NOW = datetime(2026, 12, 9, 12, 0, 0)


class FixedDT(datetime):
    """cr.datetime with a fixed `now`, so a sweep's window is the same on every day the test runs."""

    @classmethod
    def now(cls, tz=None):
        return NOW.replace(tzinfo=tz)


def runs_page(runs, path, cap=cr.MAX_QUERY_RESULTS):
    """The reply of the runs endpoint: the runs matching `created` (`>=DATE` or `LO..HI`, a date or a time stamp), a page of
    `per_page`, and at most `cap` results across the pages (a later page is empty) while total_count says how many match."""
    q = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)
    created = q["created"][0]
    if created.startswith(">="):
        lo, hi = created[2:], "9999-12-31T23:59:59Z"
    else:
        lo, hi = created.split("..")
    lo = lo if "T" in lo else lo + "T00:00:00Z"
    hi = hi if "T" in hi else hi + "T23:59:59Z"
    match = [r for r in runs if lo <= r["created_at"] <= hi]
    per, page = int(q["per_page"][0]), int(q["page"][0])
    body = {"total_count": len(match), "workflow_runs": match[:cap][(page - 1) * per:page * per]}
    return body


def sweep(tmp, name, rate_answers, runs=None, days=2, budget=500, fail_path=None, rc=None, seed=None, read_back=True, on_call=None, clock=None,
          answer=None, fail_text=b"HTTP 500: Server Error"):
    """One `record` sweep, with a stubbed `gh`, over `runs` (default: 30 failed runs of the repository on the 8th, one jobs call each).
    rate_answers: the rate_limit reads' replies in order (a (remaining, limit) pair, or None for a read that fails), the last one
    repeating. A call whose path contains `fail_path` fails every time with `fail_text` (an HTTP 500 by default). `rc`, a list, gets the
    sweep's exit code. Returns (run ids on the
    branch, the non-rate_limit calls, the rate_limit reads). `seed(remote, work_dir)` puts files on the remote's branch before the sweep, and
    `read_back=False` leaves the branch unread afterwards (None for the ids), for a branch that holds lines the checks do not parse.
    `on_call(path)` is called before each call other than a rate_limit read is answered. `clock`, a function, is the sweep's clock in the
    place of time.monotonic. `answer(path)` gives a call's reply (bytes, or a value sent as JSON) or None to leave it to the defaults. Both `subprocess.run` and `subprocess.Popen` answer a `gh` call from the stub (git runs for real), so no
    check can start the real `gh`."""
    remote = os.path.join(tmp, name + ".git")
    sh("git", "init", "-q", "--bare", remote)
    if seed:
        seed(remote, os.path.join(tmp, name + "-seed"))
    if runs is None:
        runs = [{"id": i, "run_attempt": 1, "event": "push", "conclusion": "failure", "created_at": "2026-12-08T00:%02d:00Z" % i,
                 "head_repository": {"full_name": "o/r"}} for i in range(1, 31)]
    api_calls, rate_reads = [], []

    def gh(args, **kw):
        if args[0] != "gh":
            return real_run(args, **kw)
        path = args[2]
        if path == "rate_limit":
            ans = rate_answers[min(len(rate_reads), len(rate_answers) - 1)]
            rate_reads.append(ans)
            if ans is None:
                return subprocess.CompletedProcess(args, 1, b"", b"HTTP 500")
            body = {"resources": {"core": {"remaining": ans[0], "limit": ans[1]}}}
            return subprocess.CompletedProcess(args, 0, json.dumps(body).encode(), b"")
        api_calls.append(path)
        if on_call:
            on_call(path)
        if fail_path and fail_path in path:
            return subprocess.CompletedProcess(args, 1, b"", fail_text)
        given = answer(path) if answer else None
        if given is not None:
            return subprocess.CompletedProcess(args, 0, given if isinstance(given, bytes) else json.dumps(given).encode(), b"")
        if "workflows/pr.yml/runs" in path:
            body = runs_page(runs, path)
        elif "workflows/" in path:
            body = {"total_count": 0, "workflow_runs": []}
        elif "/jobs" in path:
            body = {"total_count": 0, "jobs": []}
        else:
            body = {}
        return subprocess.CompletedProcess(args, 0, json.dumps(body).encode(), b"")

    ns = argparse.Namespace(repo="o/r", days=days, budget=budget, data_dir=os.path.join(tmp, name + "-w"), remote=remote, dry_run=False)
    def popen(args, *a, **kw):
        return FakeGh(gh(args), kw) if args[0] == "gh" else real_popen(args, *a, **kw)

    cr.subprocess.run = gh
    cr.subprocess.Popen = popen
    cr.datetime = FixedDT
    real_sleep, cr.time.sleep = cr.time.sleep, lambda s: None
    real_clock = cr.time.monotonic
    if clock:
        cr.time.monotonic = clock
    try:
        code = cr.cmd_record(ns)
    finally:
        cr.subprocess.run = real_run
        cr.subprocess.Popen = real_popen
        cr.datetime = datetime
        cr.time.sleep = real_sleep
        cr.time.monotonic = real_clock
    if rc is not None:
        rc.append(code)
    ids = sorted(x["run_id"] for x in remote_all_lines(remote) if x.get("kind") != "classes") if read_back else None
    return ids, api_calls, rate_reads


with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    # Plenty of quota at the first read, little at the second (call 25): the sweep stops there and publishes the runs it recorded. Six
    # list calls (a window of 3 days, 2 workflows) and 19 jobs calls are 25 calls, and the 20th run's jobs call is the one the second
    # read stops.
    ids, calls, reads = sweep(tmp, "low", [(900, 1000), (150, 1000)])
    check("reserve: the sweep stops when the quota left is under the reserve", (len(calls), reads), (25, [(900, 1000), (150, 1000)]))
    check("reserve: and publishes what it recorded before that", ids, list(range(1, 20)))

    # A rate_limit read that fails changes nothing: the sweep records all 30 runs on its own budget.
    ids, calls, reads = sweep(tmp, "failing", [None])
    check("reserve: a failed rate_limit read does not stop the sweep", (ids, len(reads) > 0), (list(range(1, 31)), True))

    # The classes pass does not skip a run for its age: darling-pg-failure-N sets no retention-days, so a run from before the 7 days most
    # artifacts live can still hold one. The run is 7 days old here, and its artifact list is read.
    old_run = [{"id": 7, "run_attempt": 1, "event": "push", "conclusion": "failure", "created_at": "2026-12-02T00:00:00Z"}]
    ids, calls, reads = sweep(tmp, "older", [(900, 1000)], runs=old_run, days=8)
    check("classes pass: a run older than the 7 days most artifacts live is still asked for its artifacts",
          [c for c in calls if "/artifacts" in c], ["repos/o/r/actions/runs/7/artifacts?per_page=100"])

    # The runs endpoint answers 1,000 results at most for a filtered query and then empty pages. A catch-up window of 4 days holds 2,000
    # runs here (1,200 of them on one day), so a single query for the window drops the oldest 1,000: every run is recorded only when the
    # sweep asks for each day, and splits the day that is over the cap.
    big = [{"id": i, "run_attempt": 1, "event": "pull_request", "conclusion": "cancelled", "pull_requests": [{"number": 1}],
            "created_at": (datetime(2026, 12, 6) + timedelta(seconds=n * 72)).strftime("%Y-%m-%dT%H:%M:%SZ")}
           for i, n in enumerate(list(range(0, 100)) + list(range(1200, 1900)) + list(range(2000, 3200)), start=1)]
    # Run n is created n * 72 seconds after midnight on the 6th (1,200 runs a day): 100 runs on the 6th, 1,100 on the 7th, 800 on the 8th.
    per_day = {}
    for r in big:
        per_day[r["created_at"][:10]] = per_day.get(r["created_at"][:10], 0) + 1
    ids, calls, reads = sweep(tmp, "big", [(900, 1000)], runs=big, days=3, budget=100000)
    check("list: a window with over 1,000 runs, and a day with over 1,000, loses none", (len(ids), ids == sorted(r["id"] for r in big)),
          (len(big), True))
    check("list: the test's window has a day over the cap", max(per_day.values()) > 1000, True)

    # A call that keeps failing (here run 20's jobs call) stops the sweep, which still publishes the 19 runs it recorded before it and
    # exits 1. Before #11106's fix the error threw the whole sweep away.
    rc = []
    ids, calls, reads = sweep(tmp, "broken", [(900, 1000)], fail_path="runs/20/attempts", rc=rc)
    check("error: a failing call still publishes the runs recorded before it, and the sweep exits 1", (ids, rc), (list(range(1, 20)), [1]))

    # The attempt records are on the branch before the classes pass makes its first call, and the totals count both publishes (#12257).
    at_classes = []

    def when_classes_start(path):
        if "/artifacts" in path and not at_classes:
            at_classes.append(tried(lambda: sorted(x["run_id"] for x in remote_all_lines(os.path.join(tmp, "order.git")))))

    out, rc = io.StringIO(), []
    with contextlib.redirect_stdout(out):
        got = tried(lambda: sweep(tmp, "order", [(900, 1000)], rc=rc, on_call=when_classes_start))
    check("publish order: the attempt records are on the branch before the classes pass starts, and the totals count both publishes",
          tried(lambda: (at_classes, "wrote 60 lines" in out.getvalue(), got[0], rc)), ([list(range(1, 31))], True, list(range(1, 31)), [0]))

    # A first publish whose pushes really fail (the remote cannot take the ref: its lock file is there) is handled like any failing call:
    # the job fails and the classes pass is skipped. Its lines stay in a local commit of the data folder, and the last publish, once the
    # remote takes pushes again, starts from the remote's tip and sends every attempt record (#12257). The pushes fail after the commit is
    # made, so a last publish that sends nothing is told from one that sends the records.
    real_publish = cr.publish

    def sweep_with_refused_pushes(name, seeded=False):
        """(what sweep returns, the exit codes, what it printed) for a sweep whose pushes are refused until its first publish has failed.
        With `seeded` the remote has the branch, with one run outside the sweep's window on it, before the pushes are refused."""
        lock = os.path.join(tmp, name + ".git", "refs", "heads", cr.BRANCH + ".lock")

        def publish_refused(*a, **k):
            try:
                return real_publish(*a, **k)
            except RuntimeError:
                os.remove(lock)
                raise

        def seed(remote, work):
            if seeded:
                cr.sync(work, remote)
                real_publish(work, remote, [mk(900, created="2026-12-01T00:00:00Z")])
                sh("git", "-C", remote, "config", "uploadpack.allowFilter", "true")
                sh("git", "-C", remote, "config", "uploadpack.allowAnySHA1InWant", "true")
            with open(lock, "w", encoding="utf-8"):
                pass

        out, rc = io.StringIO(), []
        cr.publish = publish_refused
        try:
            with contextlib.redirect_stdout(out):
                got = tried(lambda: sweep(tmp, name, [(900, 1000)], rc=rc, seed=seed))
        finally:
            cr.publish = real_publish
        return got, rc, out.getvalue()

    got, rc, said = sweep_with_refused_pushes("refused", seeded=True)
    check("publish retry: after a first publish whose pushes all fail, the last publish sends every attempt record, the totals count them, no classes "
          "pass runs, and the sweep exits 1",
          tried(lambda: (got[0], [c for c in got[1] if "/artifacts" in c], rc, "wrote 30 lines" in said)), (list(range(1, 31)) + [900], [], [1], True))
    got, rc, said = sweep_with_refused_pushes("refused-new")
    check("publish retry: the same on a remote that has no branch yet",
          tried(lambda: (got[0], [c for c in got[1] if "/artifacts" in c], rc, "wrote 30 lines" in said)), (list(range(1, 31)), [], [1], True))

    # The sweep's clock passes its deadline while the attempts are read: the records read before are published, the classes pass does not
    # start and the exit code is 0, as when the call budget is spent.
    now = [0.0]

    def clock_runs_out(path):
        if "runs/10/attempts" in path:
            now[0] = MAX_SWEEP + 1

    rc = []
    with contextlib.redirect_stdout(io.StringIO()):
        got = tried(lambda: sweep(tmp, "deadline", [(900, 1000)], rc=rc, on_call=clock_runs_out, clock=lambda: now[0]))
    check("time limit: a sweep whose clock passes the deadline in the attempts loop publishes the records read before it and starts no classes pass",
          tried(lambda: (got[0], [c for c in got[1] if "/artifacts" in c], rc)), (list(range(1, 11)), [], [0]))

    # The runs of the repository itself go through both passes before the runs of forks (#12250). Runs 2 and 4 are the repository's, 1 and
    # 3 a fork's. The six list calls come first: a budget of 8 ends the sweep after the attempts of the two own runs, and a budget of 12
    # ends it after the own runs' attempts and artifact lists (newest first) and the attempts of the two fork runs.
    def mixed_run(i, own):
        return {"id": i, "run_attempt": 1, "event": "push", "conclusion": "failure", "created_at": "2026-12-08T00:%02d:00Z" % i,
                "head_repository": {"full_name": "o/r" if own else "x/fork"}}

    def called_runs(calls, tail):
        return [int(c.split("/runs/")[1].split("/")[0]) for c in calls if "/runs/" in c and tail in c]

    mixed_runs = [mixed_run(3, False), mixed_run(2, True), mixed_run(1, False), mixed_run(4, True)]
    with contextlib.redirect_stdout(io.StringIO()):
        short_attempts = tried(lambda: sweep(tmp, "own-first-a", [(900, 1000)], runs=mixed_runs, budget=8))
        short_classes = tried(lambda: sweep(tmp, "own-first-b", [(900, 1000)], runs=mixed_runs, budget=12))
    check("read order: the attempts pass reads the repository's own runs first, oldest first, before any fork run",
          tried(lambda: (called_runs(short_attempts[1], "/jobs"), short_attempts[0])), ([2, 4], [2, 4]))
    check("read order: the classes pass reads the repository's own runs first, newest first, before any fork run",
          tried(lambda: (called_runs(short_classes[1], "/jobs"), called_runs(short_classes[1], "/artifacts"))), ([2, 4, 1, 3], [4, 2]))

    def classes_of_remote(name):
        return tried(lambda: [x for x in remote_all_lines(os.path.join(tmp, name + ".git")) if x.get("kind") == "classes"])

    def call_order(calls):
        return [("jobs" if "/jobs" in c else "artifacts", int(c.split("/runs/")[1].split("/")[0]))
                for c in calls if "/runs/" in c and ("/jobs" in c or "/artifacts" in c)]

    # A budget of 11 ends the sweep in the attempts of the fork runs (the jobs call of fork run 1 is the last), after the classes pass of the
    # repository's own runs: each of them has its classes line.
    with contextlib.redirect_stdout(io.StringIO()):
        tried(lambda: sweep(tmp, "own-first-c", [(900, 1000)], runs=mixed_runs, budget=11, read_back=False))
        full_sweep = tried(lambda: sweep(tmp, "own-first-d", [(900, 1000)], runs=mixed_runs, read_back=False))
    check("read order: a sweep that ends in the attempts of the fork runs has the classes line of every run of the repository",
          tried(lambda: sorted(x["run_id"] for x in classes_of_remote("own-first-c"))), [2, 4])
    check("read order: a full sweep reads the own runs' attempts, their classes, the fork runs' attempts and their classes, in that order",
          tried(lambda: call_order(full_sweep[1])),
          [("jobs", 2), ("jobs", 4), ("artifacts", 4), ("artifacts", 2), ("jobs", 1), ("jobs", 3), ("artifacts", 3), ("artifacts", 1)])

    # The sweep's clock passes the deadline between two artifact reads of one run: the run's classes line holds the classes of the artifact
    # read, counts the two artifacts not read in skipped_artifacts, carries the truncation mark, and a second sweep does not read the run
    # again. The run is the first one its group's classes pass reads, so it had the pass's whole time (#12250).
    zips_by_id = {100 + n: make_zip({"T/darling-timing-0-main-1-a1.xml": XML.replace("A.B", "K.N%d" % n)}) for n in (1, 2, 3)}
    mid_run = [{"id": 7, "run_attempt": 1, "event": "push", "conclusion": "success", "created_at": "2026-12-08T00:07:00Z",
                "head_repository": {"full_name": "o/r"}}]

    def mid_answer(path):
        if "/runs/7/artifacts" in path:
            return {"artifacts": [{"id": 100 + n, "name": "ci-test-results-%d" % n, "size_in_bytes": 10, "expired": False} for n in (3, 1, 2)]}
        if "/actions/artifacts/" in path:
            return zips_by_id[int(path.split("/actions/artifacts/")[1].split("/")[0])]
        return None

    mid_now = [0.0]

    def clock_after_first_zip(path):
        if "/actions/artifacts/101/zip" in path:
            mid_now[0] = MAX_SWEEP + 1

    with contextlib.redirect_stdout(io.StringIO()):
        first_sweep = tried(lambda: sweep(tmp, "mid-run", [(900, 1000)], runs=mid_run, answer=mid_answer, on_call=clock_after_first_zip,
                                          clock=lambda: mid_now[0], read_back=False))
        classes_lines = tried(lambda: [x for x in remote_all_lines(os.path.join(tmp, "mid-run.git")) if x.get("kind") == "classes"])
        second_sweep = tried(lambda: sweep(tmp, "mid-run", [(900, 1000)], runs=mid_run, answer=mid_answer, read_back=False))
    check("read order: a sweep whose time ends between two artifact reads of the first run it reads writes the line with the classes read, the artifacts not read counted as skipped and the truncation mark",
          tried(lambda: [(x["classes_ran"], x["skipped_artifacts"], x.get("truncated")) for x in classes_lines]), [(["E.F", "K.N1"], 2, True)])
    check("read order: a second sweep does not read that run's artifacts again",
          tried(lambda: called_runs(second_sweep[1], "/artifacts")), [])

    # A time stop inside a run that is not the first of its group writes nothing for it. Runs 8 and 9 are the repository's, run 9 is read
    # first and whole, and the clock passes the deadline after run 8's first artifact. A later sweep reads run 8 whole (#12250).
    two_runs = [dict(mid_run[0], id=8, created_at="2026-12-08T00:08:00Z"), dict(mid_run[0], id=9, created_at="2026-12-08T00:09:00Z")]

    def two_answer(path):
        if "/artifacts?" in path:
            rid = int(path.split("/runs/")[1].split("/")[0])
            return {"artifacts": [{"id": rid * 10 + n, "name": "ci-test-results-%d" % n, "size_in_bytes": 10, "expired": False} for n in (1, 2)]}
        if "/actions/artifacts/" in path:
            return zips_by_id[100 + int(path.split("/actions/artifacts/")[1].split("/")[0]) % 10]
        return None

    two_now = [0.0]

    def clock_after_run_8_first(path):
        if "/actions/artifacts/81/zip" in path:
            two_now[0] = MAX_SWEEP + 1

    def line_facts(x):
        return (x["run_id"], x["classes_ran"], x["skipped_artifacts"], "truncated" in x)

    with contextlib.redirect_stdout(io.StringIO()):
        tried(lambda: sweep(tmp, "not-first", [(900, 1000)], runs=two_runs, answer=two_answer, on_call=clock_after_run_8_first,
                            clock=lambda: two_now[0], read_back=False))
        not_first_lines = classes_of_remote("not-first")
        not_first_again = tried(lambda: sweep(tmp, "not-first", [(900, 1000)], runs=two_runs, answer=two_answer, read_back=False))
        not_first_after = classes_of_remote("not-first")
    check("read order: a time stop inside a run that is not the first of its group writes nothing for that run",
          tried(lambda: [line_facts(x) for x in not_first_lines]), [(9, ["E.F", "K.N1", "K.N2"], 0, False)])
    check("read order: a later sweep reads the run that was stopped inside whole",
          tried(lambda: (called_runs(not_first_again[1], "/artifacts"), sorted(line_facts(x) for x in not_first_after))),
          ([8], [(8, ["E.F", "K.N1", "K.N2"], 0, False), (9, ["E.F", "K.N1", "K.N2"], 0, False)]))

    # A rate-limit answer inside the first run, and a quota reserve that is reached inside it, are not the sweep's time: nothing is
    # written for the run and a later sweep reads it whole (#12250). The reserve is read at the 25th call: the 19th download of a run with
    # 20 artifacts.
    def rate_answer(path):
        if "/runs/7/artifacts" in path:
            return {"artifacts": [{"id": 300 + n, "name": "ci-test-results-%d" % n, "size_in_bytes": 10, "expired": False} for n in range(1, 21)]}
        return zips_by_id[101] if "/actions/artifacts/" in path else None

    with contextlib.redirect_stdout(io.StringIO()):
        tried(lambda: sweep(tmp, "rate-answer", [(900, 1000)], runs=mid_run, answer=mid_answer, fail_path="/actions/artifacts/102/zip",
                            fail_text=b"HTTP 403: API rate limit exceeded", read_back=False))
        rate_lines = classes_of_remote("rate-answer")
        tried(lambda: sweep(tmp, "rate-answer", [(900, 1000)], runs=mid_run, answer=mid_answer, read_back=False))
        rate_after = classes_of_remote("rate-answer")
        tried(lambda: sweep(tmp, "reserve", [(900, 1000), (150, 1000)], runs=mid_run, answer=rate_answer, read_back=False))
        reserve_lines = classes_of_remote("reserve")
        tried(lambda: sweep(tmp, "reserve", [(900, 1000)], runs=mid_run, answer=rate_answer, read_back=False))
        reserve_after = classes_of_remote("reserve")
    check("read order: a rate-limit answer inside the first run writes nothing for it, and a later sweep reads it whole",
          tried(lambda: (rate_lines, [(x["classes_ran"], x["skipped_artifacts"], "truncated" in x) for x in rate_after])),
          ([], [(["E.F", "K.N1", "K.N2", "K.N3"], 0, False)]))
    check("read order: a quota reserve reached inside the first run writes nothing for it, and a later sweep reads it whole",
          tried(lambda: (reserve_lines, [(x["classes_ran"], x["skipped_artifacts"], "truncated" in x) for x in reserve_after])),
          ([], [(["E.F", "K.N1"], 0, False)]))

    # A `gh` call that runs past its own limit while the sweep has time left leaves the run it was reading and the sweep goes on with the
    # next run (#12290). Run 9 is read first and its first download is stopped: it has no classes line, run 8 has its line, the sweep
    # exits 0, and a later sweep reads run 9 whole. The same for the classes pass of fork runs.
    def stop_run_9_download(path):
        if "/actions/artifacts/91/zip" in path:
            raise subprocess.TimeoutExpired(["gh"], cr.MAX_CALL_SECONDS)

    for who, repo_name in (("the repository's own runs", "o/r"), ("fork runs", "x/fork")):
        pair = [dict(r, head_repository={"full_name": repo_name}) for r in two_runs]
        folder, rc = "call-stop-" + repo_name.split("/")[0], []
        with contextlib.redirect_stdout(io.StringIO()):
            tried(lambda: sweep(tmp, folder, [(900, 1000)], runs=pair, answer=two_answer, on_call=stop_run_9_download, rc=rc, read_back=False))
            stopped_lines = classes_of_remote(folder)
            call_stop_again = tried(lambda: sweep(tmp, folder, [(900, 1000)], runs=pair, answer=two_answer, read_back=False))
            stopped_after = classes_of_remote(folder)
        check("call limit: a download that runs past its own limit with time left to the sweep leaves that run with no line and the next run "
              "of %s gets its line, and the sweep exits 0" % who,
              tried(lambda: ([line_facts(x) for x in stopped_lines], rc)), ([(8, ["E.F", "K.N1", "K.N2"], 0, False)], [0]))
        check("call limit: a later sweep reads the run that was left, whole, and no other, in %s" % who,
              tried(lambda: (called_runs(call_stop_again[1], "/artifacts"), sorted(line_facts(x) for x in stopped_after))),
              ([9], [(8, ["E.F", "K.N1", "K.N2"], 0, False), (9, ["E.F", "K.N1", "K.N2"], 0, False)]))

    # A run left for a slow call is named in a workflow warning, so a run left again and again shows in the job summary (#12319). The
    # warning holds fixed text and the run's number.
    classes_out = io.StringIO()
    with contextlib.redirect_stdout(classes_out):
        tried(lambda: sweep(tmp, "call-warn", [(900, 1000)], runs=two_runs, answer=two_answer, on_call=stop_run_9_download, read_back=False))
    classes_warnings = [x for x in classes_out.getvalue().splitlines() if x.startswith("::warning::")]
    check("call limit: a run left for a slow download is named in one workflow warning that carries its number and not the other run's",
          [("run 9 " in x, "run 8 " in x) for x in classes_warnings], [(True, False)])

    # A run left for a slow call is not read through, so the next run is still the one that gets a line when the sweep's time ends inside
    # its reads: run 9's first download is stopped, then the clock passes the deadline after run 8's first artifact.
    left_now = [0.0]

    def stop_run_9_then_time_ends(path):
        stop_run_9_download(path)
        if "/actions/artifacts/81/zip" in path:
            left_now[0] = MAX_SWEEP + 1

    with contextlib.redirect_stdout(io.StringIO()):
        tried(lambda: sweep(tmp, "call-stop-then-time", [(900, 1000)], runs=two_runs, answer=two_answer, on_call=stop_run_9_then_time_ends,
                            clock=lambda: left_now[0], read_back=False))
        left_then_time = classes_of_remote("call-stop-then-time")
    check("call limit: when the sweep's time ends inside the next run, after a run was left for a slow call, that run gets the line of what was read, marked truncated",
          tried(lambda: [line_facts(x) for x in left_then_time]), [(8, ["E.F", "K.N1"], 1, True)])

    # The attempts pass: a call that runs past its own limit while reading a run's attempt leaves that attempt with no record, and the next
    # runs are recorded. A later sweep records the attempt that was left.
    three = [{"id": i, "run_attempt": 1, "event": "push", "conclusion": "failure", "created_at": "2026-12-08T00:%02d:00Z" % i,
              "head_repository": {"full_name": "o/r"}} for i in (1, 2, 3)]

    def stop_run_2_jobs(path):
        if "runs/2/attempts/1/jobs" in path:
            raise subprocess.TimeoutExpired(["gh"], cr.MAX_CALL_SECONDS)

    rc, attempt_out = [], io.StringIO()
    with contextlib.redirect_stdout(attempt_out):
        left_attempt = tried(lambda: sweep(tmp, "call-stop-attempt", [(900, 1000)], runs=three, on_call=stop_run_2_jobs, rc=rc))
        left_again = tried(lambda: sweep(tmp, "call-stop-attempt", [(900, 1000)], runs=three))
    check("call limit: a call that runs past its own limit in the attempts pass leaves that attempt with no record, the other runs are recorded, and the sweep exits 0",
          tried(lambda: (left_attempt[0], rc)), ([1, 3], [0]))
    check("call limit: the attempt left in the attempts pass is named in one workflow warning that carries the run's number",
          [("attempt 1 of run 2 " in x) for x in attempt_out.getvalue().splitlines() if x.startswith("::warning::")], [True])
    check("call limit: a later sweep records the attempt that was left",
          tried(lambda: left_again[0]), [1, 2, 3])

    # A publish that stops after its lines are written and before they are committed leaves them in the data folder. The last publish
    # starts from a clean checkout of the branch tip, so every record is on the remote once and the printed total counts them (#12250).
    def sweep_with_stopped_publish(name, seeded=False, lock=False, move_tip=False, seed_day="2026-12-01"):
        """(what sweep returns, the exit codes, what it printed) for a sweep whose first publish stops once, after its lines are written
        and before the commit (`write_readme` raises on its first call). With `seeded` the remote has the branch, with one run created on
        `seed_day` on it (a day outside the sweep's window by default, the day of the sweep's runs when the stopped try appends to a file
        the checkout tracks). With `lock` the stopped try leaves `.git/index.lock` in the data folder, and with `move_tip` another
        sweep has pushed a commit to the day file of the lines the try wrote before the next try starts."""
        real_readme, armed, stopped = cr.write_readme, [], []

        def stop_once(data_dir):
            if armed and not stopped:
                stopped.append(True)
                if lock:
                    with open(os.path.join(data_dir, ".git", "index.lock"), "w", encoding="utf-8"):
                        pass
                if move_tip:
                    other, remote = os.path.join(tmp, name + "-other"), os.path.join(tmp, name + ".git")
                    cr.sync(other, remote)
                    real_publish(other, remote, [mk(60, created="2026-12-08T00:59:00Z")])
                    sh("git", "-C", remote, "config", "uploadpack.allowFilter", "true")
                    sh("git", "-C", remote, "config", "uploadpack.allowAnySHA1InWant", "true")
                raise RuntimeError("the try stopped before its commit")
            return real_readme(data_dir)

        def seed(remote, work):
            if seeded:
                cr.sync(work, remote)
                real_publish(work, remote, [mk(900, created=seed_day + "T00:00:00Z")])
                sh("git", "-C", remote, "config", "uploadpack.allowFilter", "true")
                sh("git", "-C", remote, "config", "uploadpack.allowAnySHA1InWant", "true")
            armed.append(True)

        out, rc = io.StringIO(), []
        cr.write_readme = stop_once
        try:
            with contextlib.redirect_stdout(out):
                got = tried(lambda: sweep(tmp, name, [(900, 1000)], rc=rc, seed=seed))
        finally:
            cr.write_readme = real_readme
        return got, rc, out.getvalue()

    got, rc, said = sweep_with_stopped_publish("stopped", seeded=True)
    check("publish stopped before its commit: the last publish writes and sends every record once, and the printed total counts them",
          tried(lambda: (got[0], rc, "wrote 30 lines" in said)), (list(range(1, 31)) + [900], [1], True))
    got, rc, said = sweep_with_stopped_publish("stopped-new")
    check("publish stopped before its commit: the same on a remote that has no branch yet",
          tried(lambda: (got[0], rc, "wrote 30 lines" in said)), (list(range(1, 31)), [1], True))

    # A stopped git call leaves its lock file, and the next try removes it before it starts (#12250).
    got, rc, said = sweep_with_stopped_publish("stopped-lock", seeded=True, lock=True)
    check("publish stopped before its commit: a lock file the stopped try left in the data folder does not stop the next try",
          tried(lambda: (got[0], rc, "wrote 30 lines" in said)), (list(range(1, 31)) + [900], [1], True))
    # The remote's tip moved to a commit that touches the day file the stopped try wrote its lines in (a file the checkout tracks, so the
    # lines are an uncommitted change to it): the next try drops those lines and checks the tip out, then writes them again on it.
    got, rc, said = sweep_with_stopped_publish("stopped-moved", seeded=True, move_tip=True, seed_day="2026-12-08")
    check("publish stopped before its commit: lines the stopped try left in a day file the remote's moved tip changes do not stop the next try",
          tried(lambda: (got[0], rc, "wrote 30 lines" in said)), (list(range(1, 31)) + [60, 900], [1], True))
    got, rc, said = sweep_with_stopped_publish("stopped-moved-new", move_tip=True)
    check("publish stopped before its commit: the same on a remote that had no branch when the try stopped (a boundary check)",
          tried(lambda: (got[0], rc, "wrote 30 lines" in said)), (list(range(1, 31)) + [60], [1], True))

    # A folder with no commit yet has nothing to reset before the sync (a boundary check: the same on the earlier script).
    def unborn(work, remote):
        sh("git", "init", "-q", work)
        sh("git", "-C", work, "symbolic-ref", "HEAD", "refs/heads/" + cr.BRANCH)
        sh("git", "-C", work, "remote", "add", "origin", remote)

    for how, prepare in (("a folder with no checkout", None), ("a checkout with no commit", unborn)):
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as fresh:
            fresh_remote, fresh_work = os.path.join(fresh, "r.git"), os.path.join(fresh, "w")
            sh("git", "init", "-q", "--bare", fresh_remote)
            if prepare:
                prepare(fresh_work, fresh_remote)
            check("restart: %s is synced and its lines are sent (a boundary check)" % how,
                  tried(lambda: (cr.publish(fresh_work, fresh_remote, [mk(1)], resync=True), remote_lines(fresh_remote, "2026-12-09"))), (1, [1]))

# -- lock files a stopped git call left (#12290) ------------------------------------------------------------------------------------------
# `restart` removes the lock files of a stopped git call before the next try: those at the top of `.git` that git takes for a commit, a
# fetch, a reset, a config change and a ref pack, and every `*.lock` file under `.git/refs/` in folders of any depth. A folder or a link with such a
# name stays, and so does what a link points to. A `restart` that fails is a failed try of `publish`.
LOCKS = ["index.lock", "shallow.lock", "HEAD.lock", "ORIG_HEAD.lock", "config.lock", "packed-refs.lock", "refs/heads/ci-data.lock",
         "refs/remotes/origin/ci-data.lock", "refs/heads/team/deeper/topic.lock"]
real_restart = cr.restart


def published_folder(tmp, name):
    """(remote, data folder) of a data folder that has published once, so its `.git` holds a checkout of the branch."""
    remote, work = os.path.join(tmp, name + ".git"), os.path.join(tmp, name)
    sh("git", "init", "-q", "--bare", remote)
    cr.sync(work, remote)
    cr.publish(work, remote, [mk(1)])
    return remote, work


def write_file(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)


with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    remote, work = published_folder(tmp, "locks")
    git_dir = os.path.join(work, ".git")
    for rel in LOCKS:
        write_file(os.path.join(git_dir, *rel.split("/")), "held\n")
    kept_folder = os.path.join(git_dir, "refs", "stay", "folder.lock")
    write_file(os.path.join(kept_folder, "keep.txt"), "kept\n")
    outside_file, outside_lock = os.path.join(tmp, "outside", "other.txt"), os.path.join(tmp, "outside", "held.lock")
    write_file(outside_file, "outside\n")
    write_file(outside_lock, "outside\n")
    kept_link, kept_folder_link = os.path.join(git_dir, "refs", "stay", "link.lock"), os.path.join(git_dir, "refs", "stay", "linkdir")
    try:
        os.symlink(outside_file, kept_link)
        os.symlink(os.path.dirname(outside_file), kept_folder_link, target_is_directory=True)
        linked = True
    except (OSError, NotImplementedError):
        linked = False
        print("ci-record-test.py: the lock file link checks are skipped, this system does not make links for this user")
    restarted = tried(lambda: cr.restart(work, remote, None))
    left = [rel for rel in LOCKS if os.path.lexists(os.path.join(git_dir, *rel.split("/")))]
    check("restart: the lock files a stopped git call left are removed, at the top of .git and under refs/ at any depth, and git goes on",
          (restarted, left), (None, []))
    check("restart: a folder with a lock name stays, with what it holds",
          (os.path.isdir(kept_folder), os.path.isfile(os.path.join(kept_folder, "keep.txt"))), (True, True))
    if linked:
        check("restart: a link with a lock name, a link to a folder, and what they point to stay",
              (os.path.islink(kept_link), os.path.islink(kept_folder_link), os.path.exists(outside_file), os.path.exists(outside_lock)),
              (True, True, True, True))

# A folder where git makes its lock is no lock file `restart` may remove, so git's reset fails there. That is a failed try: the next try
# runs, and the last one ends the publish as a failed push does, with a RuntimeError.
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    remote, work = published_folder(tmp, "stuck")
    os.mkdir(os.path.join(work, ".git", "index.lock"))
    restarts = []
    cr.restart = lambda *a: (restarts.append(1), real_restart(*a))[1]
    try:
        stuck = tried(lambda: cr.publish(work, remote, [mk(2)], tries=2, resync=True))
    finally:
        cr.restart = real_restart
    check("publish: a restart whose reset fails is a failed try, the next try runs, and the last one ends the publish with a RuntimeError",
          (stuck, len(restarts), remote_lines(remote, "2026-12-09")), ("raised RuntimeError", 2, [1]))

# A restart that fails once, then works: the next try sends the lines.
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    remote, work = published_folder(tmp, "flaky")
    restarts = []

    def fails_once(*a):
        restarts.append(1)
        if len(restarts) == 1:
            raise RuntimeError("git reset failed: a lock file is held")
        return real_restart(*a)

    cr.restart = fails_once
    try:
        flaky = tried(lambda: cr.publish(work, remote, [mk(2)], tries=2, resync=True))
    finally:
        cr.restart = real_restart
    check("publish: a restart that fails once is a failed try, and the next try sends the lines",
          (flaky, len(restarts), remote_lines(remote, "2026-12-09")), (1, 2, [1, 2]))

# A publish whose restart fails on every try ends with an error that names the step that failed (the sync's own error text), and does not
# say a push failed: no push ran (#12290).
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    remote, work = published_folder(tmp, "no-push")
    pushes = []

    def sync_fails(*a):
        raise RuntimeError("git ls-remote failed: the remote cannot be read")

    real_git = cr.git
    cr.restart = sync_fails
    cr.git = lambda data_dir, *args, **kw: (pushes.append(args[0]) if args and args[0] == "push" else None, real_git(data_dir, *args, **kw))[1]
    try:
        publish_error = ""
        try:
            cr.publish(work, remote, [mk(2)], tries=2, resync=True)
        except RuntimeError as e:
            publish_error = str(e)
    finally:
        cr.restart = real_restart
        cr.git = real_git
    check("publish: a restart that fails on every try ends with an error that names the failed step and does not say a push failed, and no push ran",
          ("ls-remote" in publish_error, "restart of the" in publish_error, "push" in publish_error, pushes), (True, True, False, []))

# Tries that fail at different steps (a refused push, then restarts that fail) end with an error that gives the count of tries once and
# names the last step, so the count is not read as the count of that step's failures (#12319).
with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    remote, work = published_folder(tmp, "mixed")
    restarts, pushes = [], []

    def restart_fails(*a):
        restarts.append(1)
        raise RuntimeError("git ls-remote failed: the remote cannot be read")

    real_git = cr.git

    def git_refuses_push(data_dir, *args, **kw):
        if args and args[0] == "push":
            pushes.append(1)
            return subprocess.CompletedProcess(args, 1, "", "! [rejected] ci-data (fetch first)")
        return real_git(data_dir, *args, **kw)

    cr.restart, cr.git = restart_fails, git_refuses_push
    try:
        mixed_error = ""
        try:
            cr.publish(work, remote, [mk(2)], tries=3)
        except RuntimeError as e:
            mixed_error = str(e)
    finally:
        cr.restart, cr.git = real_restart, real_git
    check("publish: tries that fail at different steps end with an error that counts the tries once, before the step, and names the last step",
          (len(pushes), len(restarts), "restart of the" in mixed_error, mixed_error.count("3"), mixed_error.find("3") < mixed_error.find("restart of the"),
           "push to" in mixed_error),
          (1, 2, True, 1, True, False))

# -- a sweep reads and downloads only what its window can touch (#12235) -------------------------------------------------------------------
# The window of a sweep with `days` 2 on 2026-12-09 is the 7th to the 9th, for the files read and for the keys. A run is recorded in the
# file of its creation day, or in the month file of its month, so no older file is read, checked out or sent again.
NOT_JSON = "not a json line\n"


def jl(recs):
    return "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in recs)


def mkrun(i, created, **more):
    return dict({"id": i, "run_attempt": 1, "event": "push", "conclusion": "success", "created_at": created, "updated_at": created}, **more)


def seed_branch(remote, work, files, readme=None, extra=None, readme_link=None):
    """Put `files` (name under runs/ -> text) on the remote's ci-data in one commit, and let the remote filter what a fetch sends.
    `readme` (text or bytes) replaces the README, `extra` (name -> text) adds files at the top of the tree, and `readme_link` (a
    target) makes README.md a link in the commit. The commit stores every file as written, whatever attributes it carries."""
    cr.sync(work, remote)
    with open(os.path.join(work, ".git", "info", "attributes"), "w", encoding="utf-8", newline="\n") as f:
        f.write("* -filter -ident -text -working-tree-encoding\n")
    if readme is not None:
        with open(os.path.join(work, "README.md"), "wb") as f:
            f.write(readme if isinstance(readme, bytes) else readme.encode("utf-8"))
    os.makedirs(os.path.join(work, "runs"), exist_ok=True)
    for rel, text in list(extra.items() if extra else []) + [("runs/" + n, t) for n, t in files.items()]:
        with open(os.path.join(work, rel), "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
    cr.git(work, "add", "-A")
    if readme_link is not None:
        blob = subprocess.run(["git", "-C", work, "hash-object", "-w", "--stdin"], input=readme_link.encode(), capture_output=True, check=True).stdout.decode().strip()
        sh("git", "-C", work, "update-index", "--add", "--cacheinfo", "120000,%s,README.md" % blob)
    cr.git(work, "commit", "-q", "-m", "Seed")
    cr.git(work, "push", "-q", "origin", "HEAD:refs/heads/ci-data")
    sh("git", "-C", remote, "config", "uploadpack.allowFilter", "true")
    sh("git", "-C", remote, "config", "uploadpack.allowAnySHA1InWant", "true")


def swept(tmp, name, runs, files, days=2, **seed_args):
    """The exit code of one sweep over `runs` against a branch seeded with `files` (and the other seed_branch arguments), as a list, or
    what the sweep raised."""
    rc = []
    try:
        sweep(tmp, name, [(900, 1000)], runs=runs, days=days, rc=rc, seed=lambda remote, work: seed_branch(remote, work, files, **seed_args),
              read_back=False)
    except Exception as e:
        return "raised " + type(e).__name__
    return rc


def run_ids(remote, names):
    """name -> the run ids of the run lines (not the classes lines) of runs/<name> on the remote's ci-data, None for a missing file."""
    out = {}
    for n in names:
        p = subprocess.run(["git", "-C", remote, "show", "ci-data:runs/" + n], capture_output=True, text=True, encoding="utf-8")
        out[n] = [r["run_id"] for r in map(json.loads, p.stdout.splitlines()) if r.get("kind") != "classes"] if p.returncode == 0 else None
    return out


def tree_blobs(repo, rev):
    """path -> blob id of every file under runs/ in the commit `rev`."""
    return {l.partition("\t")[2]: l.split()[2] for l in sh("git", "-C", repo, "ls-tree", "-r", rev, "--", "runs/").splitlines()}


def tree_files(d):
    """The files of a working tree (not .git), as sorted slash paths."""
    out = []
    for root, dirs, files in os.walk(d):
        dirs[:] = [x for x in dirs if x != ".git"]
        out += [os.path.relpath(os.path.join(root, f), d).replace(os.sep, "/") for f in files]
    return sorted(out)


def missing_objects(repo):
    """How many objects reachable from HEAD the clone does not hold (the contents a filtered fetch left out)."""
    return len([x for x in sh("git", "-C", repo, "rev-list", "--objects", "--missing=print", "HEAD").splitlines() if x.startswith("?")])


def blob_bytes(repo, spec):
    """The bytes of `git show spec`, or None when there is no such object."""
    p = subprocess.run(["git", "-C", repo, "show", spec], capture_output=True)
    return p.stdout if p.returncode == 0 else None


with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    # A run recorded in a month file of the window is not written again, and the month file is as it was.
    month_text = jl([mk(5, created="2026-12-08T10:00:00Z")])
    rc = swept(tmp, "inmonth", [mkrun(5, "2026-12-08T10:00:00Z"), mkrun(6, "2026-12-08T11:00:00Z")], {"2026-12.jsonl": month_text})
    got = run_ids(os.path.join(tmp, "inmonth.git"), ["2026-12.jsonl", "2026-12-08.jsonl"])
    check("window: a run recorded in a month file inside the window is not written again", (rc, got),
          ([0], {"2026-12.jsonl": [5], "2026-12-08.jsonl": [6]}))

    # A run created 1 second before midnight UTC and finished after it is recorded in its creation day's file, and found there.
    rc = swept(tmp, "midnight", [mkrun(7, "2026-12-08T23:59:59Z", updated_at="2026-12-09T00:00:30Z"), mkrun(8, "2026-12-09T00:00:00Z")],
               {"2026-12-08.jsonl": jl([mk(7, created="2026-12-08T23:59:59Z")])})
    got = run_ids(os.path.join(tmp, "midnight.git"), ["2026-12-08.jsonl", "2026-12-09.jsonl"])
    check("window: a run created just before midnight and finished after it is found in its creation day's file",
          (rc, got), ([0], {"2026-12-08.jsonl": [7], "2026-12-09.jsonl": [8]}))

    # `days` 14: the day files from the 25th of November, the month files of November and December, and no older file. The older files
    # hold a line that would not parse, so a sweep that read one would fail.
    files = {"2026-11.jsonl": jl([mk(20, created="2026-11-26T10:00:00Z")]), "2026-11-25.jsonl": jl([mk(21, created="2026-11-25T00:00:00Z")]),
             "2026-12-02.jsonl": jl([mk(22, created="2026-12-02T10:00:00Z")]),
             "2026-11-24.jsonl": NOT_JSON, "2026-11-23.jsonl": NOT_JSON, "2026-10-31.jsonl": NOT_JSON, "2026-10.jsonl": NOT_JSON}
    # Run 20 sits only in the November month file: it is not written again, so no day file of the 26th is made (it is not a success, so
    # no classes line goes there either).
    runs = [mkrun(20, "2026-11-26T10:00:00Z", conclusion="cancelled"), mkrun(21, "2026-11-25T00:00:00Z"), mkrun(22, "2026-12-02T10:00:00Z"),
            mkrun(23, "2026-12-09T01:00:00Z")]
    rc = swept(tmp, "fourteen", runs, files, days=14)
    got = run_ids(os.path.join(tmp, "fourteen.git"), ["2026-11.jsonl", "2026-11-25.jsonl", "2026-11-26.jsonl", "2026-12-02.jsonl", "2026-12-09.jsonl"])
    check("window: with days 14 the keys come from the files of the window and its months, and no older file is read", (rc, got),
          ([0], {"2026-11.jsonl": [20], "2026-11-25.jsonl": [21], "2026-11-26.jsonl": None, "2026-12-02.jsonl": [22], "2026-12-09.jsonl": [23]}))

    # A branch with many old day files and an old month file: none is read, checked out, downloaded or changed.
    old = {(date(2026, 1, 1) + timedelta(days=i)).strftime("%Y-%m-%d") + ".jsonl": "not a json line %d\n" % i for i in range(80)}
    old["2026-01.jsonl"] = NOT_JSON
    files = dict(old, **{"2026-12-08.jsonl": jl([mk(5, created="2026-12-08T01:00:00Z")]), "2026-12.jsonl": jl([mk(4, created="2026-12-01T00:00:00Z")])})
    rc = swept(tmp, "many", [mkrun(5, "2026-12-08T01:00:00Z"), mkrun(6, "2026-12-09T01:00:00Z")], files)
    remote, work = os.path.join(tmp, "many.git"), os.path.join(tmp, "many-w")
    check("old files: a sweep over a branch with many old day files reads none of them", (rc, run_ids(remote, ["2026-12-08.jsonl", "2026-12-09.jsonl"])),
          ([0], {"2026-12-08.jsonl": [5], "2026-12-09.jsonl": [6]}))
    check("old files: the working tree holds README.md and the window's files only", tree_files(work),
          ["README.md", "runs/2026-12-08.jsonl", "runs/2026-12-09.jsonl", "runs/2026-12.jsonl"])
    # The sweep publishes twice (its attempt records, then its classes lines): the files are compared with the seed commit's.
    after, before = tree_blobs(remote, "ci-data"), tree_blobs(remote, "ci-data^{/Seed}")
    check("old files: the pushed commit's tree lists every old file with its blob unchanged",
          ({p: after.get(p) for p in before if "2026-12" not in p}, len([p for p in before if "2026-12" not in p])),
          ({p: b for p, b in before.items() if "2026-12" not in p}, len(old)))
    missing = [x for x in sh("git", "-C", work, "rev-list", "--objects", "--missing=print", "HEAD").splitlines() if x.startswith("?")]
    check("old files: their contents are not downloaded", len(missing), len(old))

with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    # A push that loses a race fetches the same way again: the retry checks out the window's files only, and the old files stay.
    remote = os.path.join(tmp, "remote.git")
    sh("git", "init", "-q", "--bare", remote)
    old = {"2026-%02d-01.jsonl" % m: "not a json line %d\n" % m for m in range(1, 11)}
    seed_branch(remote, os.path.join(tmp, "seed"), dict(old, **{"2026-12-08.jsonl": jl([mk(5, created="2026-12-08T01:00:00Z")])}))
    window = (date(2026, 12, 7), date(2026, 12, 9))
    work, work2 = os.path.join(tmp, "w"), os.path.join(tmp, "w2")

    def other_sweep_wins(attempt):
        if attempt == 0:
            cr.publish(work2, remote, [mk(30, created="2026-12-09T00:00:00Z")], window=window)

    try:
        cr.sync(work, remote, window)
        cr.sync(work2, remote, window)
        n = cr.publish(work, remote, [mk(5, created="2026-12-08T01:00:00Z"), mk(31, created="2026-12-09T01:00:00Z")], before_push=other_sweep_wins, window=window)
        after, before = tree_blobs(remote, "ci-data"), tree_blobs(remote, "ci-data~2")
        got = (n, remote_lines(remote, "2026-12-09"), tree_files(work), {p: after.get(p) for p in ["runs/" + k for k in old]}, missing_objects(work))
        want = (1, [30, 31], ["README.md", "runs/2026-12-08.jsonl", "runs/2026-12-09.jsonl"], {p: before[p] for p in ["runs/" + k for k in old]}, len(old))
    except Exception as e:
        got, want = "raised " + type(e).__name__, "no error"
    check("retry: a push that loses a race fetches the same way again and keeps the old files", got, want)

with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    # A sync with no window after a windowed one in the same folder leaves every file of the branch in the checkout, and the patterns of a
    # windowed sync are not cone patterns (#12250).
    remote = os.path.join(tmp, "remote.git")
    sh("git", "init", "-q", "--bare", remote)
    every_day = {"2026-12-0%d.jsonl" % d: jl([mk(d, created="2026-12-0%dT01:00:00Z" % d)]) for d in range(1, 10)}
    seed_branch(remote, os.path.join(tmp, "seed"), every_day)
    work = os.path.join(tmp, "w")
    try:
        cr.sync(work, remote, (date(2026, 12, 8), date(2026, 12, 9)))
        cone = cr.git(work, "config", "--get", "core.sparseCheckoutCone", check=False)
        windowed = tree_files(work)
        cr.sync(work, remote)
        got = (windowed, tree_files(work), (cone.returncode, cone.stdout.strip()))
        want = (["README.md", "runs/2026-12-08.jsonl", "runs/2026-12-09.jsonl"], ["README.md"] + ["runs/" + n for n in sorted(every_day)], (0, "false"))
    except Exception as e:
        got, want = "raised " + type(e).__name__, "no error"
    check("sync: with no window after a windowed sync the checkout is full, and a windowed sync sets the cone setting to false", got, want)

with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    # A branch made before day files has a README that describes month files: the next sweep that records something rewrites it.
    remote = os.path.join(tmp, "remote.git")
    sh("git", "init", "-q", "--bare", remote)
    stale = "# CI data\n\nOne JSON line per run, in `runs/<YYYY-MM>.jsonl`.\n"
    seed_branch(remote, os.path.join(tmp, "seed"), {"2026-12-01.jsonl": jl([mk(1, created="2026-12-01T00:00:00Z")])}, readme=stale)
    window = (date(2026, 12, 8), date(2026, 12, 9))
    work = os.path.join(tmp, "w")
    try:
        cr.sync(work, remote, window)
        n = cr.publish(work, remote, [mk(2, created="2026-12-09T00:00:00Z")], window=window)
        got = (n, sh("git", "-C", remote, "show", "ci-data:README.md") == cr.README, stale != cr.README)
    except Exception as e:
        got = "raised " + type(e).__name__
    check("README: a sweep rewrites a README whose text differs from the current one", got, (1, True, True))

with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    # A branch whose attributes ask for another encoding in the working tree: a day file is read as stored, and a record is written as stored.
    seed_text = jl([mk(5, created="2026-12-08T01:00:00Z")])
    rc = swept(tmp, "encoded", [mkrun(5, "2026-12-08T01:00:00Z"), mkrun(6, "2026-12-08T02:00:00Z")], {"2026-12-08.jsonl": seed_text},
               extra={".gitattributes": "runs/*.jsonl working-tree-encoding=UTF-16\n"})
    blob = blob_bytes(os.path.join(tmp, "encoded.git"), "ci-data:runs/2026-12-08.jsonl") or b""
    try:
        new = sorted(r["run_id"] for r in (json.loads(x) for x in blob.decode("utf-8").splitlines()) if r.get("kind") != "classes")
    except ValueError:
        new = "not UTF-8 lines"
    check("attributes: a day file is read as stored and a record is written as stored, whatever the branch's attributes ask for",
          (rc, blob.startswith(seed_text.encode("utf-8")), new), ([0], True, [5, 6]))

with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    # A README that is not valid UTF-8 is rewritten, and the sweep goes on.
    rc = swept(tmp, "badreadme", [mkrun(6, "2026-12-08T02:00:00Z")], {}, readme=b"# CI data\n\xff\xfe not UTF-8\n")
    remote = os.path.join(tmp, "badreadme.git")
    check("README: a README that is not valid UTF-8 is rewritten and the sweep succeeds",
          (rc, blob_bytes(remote, "ci-data:README.md") == cr.README.encode("utf-8"), run_ids(remote, ["2026-12-08.jsonl"])),
          ([0], True, {"2026-12-08.jsonl": [6]}))

with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    # A README.md that is a link is left as it is: the sweep still records its runs, and the link stays a link.
    try:
        os.symlink("elsewhere.md", os.path.join(tmp, "probe"))
        linked = True
    except (OSError, NotImplementedError):
        linked = False
        print("ci-record-test.py: the README link check is skipped, this system does not make links for this user")
    if linked:
        # git makes the link in the working tree only when core.symlinks is true, which some systems leave off.
        prev_env = {k: os.environ.get(k) for k in ("GIT_CONFIG_COUNT", "GIT_CONFIG_KEY_0", "GIT_CONFIG_VALUE_0")}
        os.environ.update({"GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "core.symlinks", "GIT_CONFIG_VALUE_0": "true"})
        try:
            rc = swept(tmp, "linkreadme", [mkrun(6, "2026-12-08T02:00:00Z")], {}, readme_link="elsewhere.md")
        finally:
            for k, v in prev_env.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
        remote = os.path.join(tmp, "linkreadme.git")
        entry = sh("git", "-C", remote, "ls-tree", "ci-data", "README.md")
        check("README: a README.md that is a link is left a link and the sweep still records",
              (rc, run_ids(remote, ["2026-12-08.jsonl"]), entry == sh("git", "-C", remote, "ls-tree", "ci-data^{/Seed}", "README.md"), entry.startswith("120000"),
               os.path.islink(os.path.join(tmp, "linkreadme-w", "README.md"))),
              ([0], {"2026-12-08.jsonl": [6]}, True, True, True))

with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    # A record whose day is outside the days of the sweep is left for a later sweep, and the others are written.
    out = io.StringIO()
    try:
        with contextlib.redirect_stdout(out):
            n = cr.append_lines(tmp, [mk(1, created="2026-12-08T01:00:00Z"), mk(2, created="2026-12-01T01:00:00Z")], cr.window_names(date(2026, 12, 8), date(2026, 12, 9)))
        got = (n, sorted(os.listdir(os.path.join(tmp, "runs"))), ids_in(os.path.join(tmp, "runs", "2026-12-08.jsonl")), "run 2 " in out.getvalue())
    except Exception as e:
        got = "raised " + type(e).__name__
    check("window: a record created outside the days of the sweep is left out with a line and the others are written", got,
          (1, ["2026-12-08.jsonl"], [1], True))

with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    # An earlier attempt whose own metadata gives another creation day is recorded under the day the listing gave for its run (#12250).
    rc = []
    run5 = mkrun(5, "2026-12-08T10:00:00Z", run_attempt=2)
    earlier = {"id": 5, "run_attempt": 1, "status": "completed", "conclusion": "success", "event": "push", "created_at": "2026-12-06T23:00:00Z",
               "updated_at": "2026-12-06T23:30:00Z"}
    ids, _calls, _reads = sweep(tmp, "attemptday", [(900, 1000)], runs=[run5], rc=rc,
                                answer=lambda p: earlier if p.endswith("/runs/5/attempts/1") else None)
    remote = os.path.join(tmp, "attemptday.git")
    check("attempts: an earlier attempt whose own creation day differs from the listing's is recorded under the listing's day",
          (rc, ids, run_ids(remote, ["2026-12-08.jsonl", "2026-12-06.jsonl"])), ([0], [5, 5], {"2026-12-08.jsonl": [5, 5], "2026-12-06.jsonl": None}))


# A newer gh refuses to output a response with terminal escape sequences, which every job log has, unless it is passed
# --allow-escape-sequences (#11106). An older gh does not know the flag and answers "unknown flag", and then the call goes without it.
def gh_stub(knows_flag, seen):
    def run(args, **kw):
        seen.append(list(args))
        if "--allow-escape-sequences" in args:
            if knows_flag:
                return subprocess.CompletedProcess(args, 0, b"\x1b[36mlog\x1b[0m", b"")
            return subprocess.CompletedProcess(args, 1, b"", b"unknown flag: --allow-escape-sequences\n\nUsage:  gh api <endpoint> [flags]")
        if knows_flag:
            return subprocess.CompletedProcess(args, 1, b"", b"the response contains terminal escape sequences; pass --allow-escape-sequences")
        return subprocess.CompletedProcess(args, 0, b"\x1b[36mlog\x1b[0m", b"")
    return run


for knows_flag, label in ((True, "a gh that refuses escape sequences"), (False, "a gh without the flag")):
    seen = []
    cr.subprocess.run = gh_stub(knows_flag, seen)
    real_sleep, cr.time.sleep = cr.time.sleep, lambda s: None
    try:
        api = cr.Api(10)
        api.check_reserve = lambda: None
        first = api.raw("repos/o/r/actions/jobs/1/logs")
        second = api.raw("repos/o/r/actions/jobs/2/logs")
    finally:
        cr.subprocess.run = real_run
        cr.time.sleep = real_sleep
    flagged = ["--allow-escape-sequences" in a for a in seen]
    check("escapes: %s reads both logs" % label, (first, second), (b"\x1b[36mlog\x1b[0m", b"\x1b[36mlog\x1b[0m"))
    check("escapes: %s, the calls made" % label, flagged, [True, True] if knows_flag else [True, False, False])

# With a limit, Api.raw holds at most limit + 1 bytes of the response and stops the process once that many came back (#12257). `gh` is a
# Python child that writes what each case needs, and the arguments the script gives gh are the child's argv.
def child_raw(body, limit):
    """What Api.raw(path, limit) gives, or raises, against a child process that runs `body`."""
    prog = "import sys\n" + body + "\n"
    real_popen, real_sleep = subprocess.Popen, cr.time.sleep
    subprocess.Popen = lambda args, **kw: real_popen([sys.executable, "-I", "-c", prog] + list(args)[1:], **kw)
    cr.time.sleep = lambda s: None
    try:
        child_api = cr.Api(10)
        child_api.check_reserve = lambda: None
        try:
            return child_api.raw("repos/o/r/actions/jobs/1/logs", limit=limit)
        except Exception as e:
            return e
    finally:
        subprocess.Popen = real_popen
        cr.time.sleep = real_sleep


over_out = child_raw("sys.stdout.buffer.write(b'x' * 300000)\nsys.stdout.buffer.flush()", 1000)
at_limit_out = child_raw("sys.stdout.buffer.write(b'y' * 1000)", 1000)
short_out = child_raw("sys.stdout.buffer.write(b'z' * 10)", 1000)
check("api limit: a response over the limit comes back as limit + 1 bytes, one at the limit or under it comes back whole",
      (over_out == b"x" * 1001, at_limit_out == b"y" * 1000, short_out == b"z" * 10), (True, True, True))
not_found = child_raw("sys.stderr.write('HTTP 404: Not Found')\nsys.exit(1)", 1000)
rate_limited = child_raw("sys.stderr.write('HTTP 403: API rate limit exceeded')\nsys.exit(1)", 1000)
keeps_failing = child_raw("sys.stderr.write('first line\\n\\n  second   line\\nthird line')\nsys.exit(1)", 1000)
check("api limit: a 404 answers None, a rate limit answers OutOfBudget and a call that keeps failing raises with its error text on one line",
      (not_found is None, isinstance(rate_limited, cr.OutOfBudget), isinstance(keeps_failing, RuntimeError) and "\n" not in str(keeps_failing)
       and "first line second line third line" in str(keeps_failing)), (True, True, True))
unknown_flag = child_raw("if '--allow-escape-sequences' in sys.argv:\n    sys.stderr.write('unknown flag: --allow-escape-sequences')\n    sys.exit(1)\n"
                         "sys.stdout.buffer.write(b'log')", 1000)
check("api limit: a gh without the escape sequence flag is called again without it", unknown_flag, b"log")

# -- a sweep and a call have a time bound (#12257) ------------------------------------------------------------------------------------------
# A call that starts at or after the Api's deadline raises OutOfBudget and makes no call. A call that runs longer than MAX_CALL_SECONDS is
# stopped and raises OutOfBudget too (a reserve read that runs too long changes nothing), and no child process is left running.
started = []


def refuse_to_start(args, *a, **kw):
    started.append(list(args))
    return subprocess.CompletedProcess(args, 0, b"ok", b"")


def late_call(now, deadline=100.0):
    """(what `Api.raw` gave or raised, how many calls it counted) for an Api with `deadline` whose clock reads `now`."""
    late = cr.Api(10, deadline, lambda: now)
    late.check_reserve = lambda: None
    try:
        return late.raw("repos/o/r/actions/runs/1"), late.calls
    except cr.OutOfBudget:
        return "OutOfBudget", late.calls


cr.subprocess.run, cr.subprocess.Popen = refuse_to_start, refuse_to_start
try:
    at_deadline, past_deadline = tried(lambda: late_call(100.0)), tried(lambda: late_call(250.0))
    before_deadline = tried(lambda: late_call(99.5))
finally:
    cr.subprocess.run, cr.subprocess.Popen = real_run, real_popen
check("time limit: an Api whose clock is at or past its deadline raises OutOfBudget at the next call and makes no call",
      (at_deadline, past_deadline, len(started)), (("OutOfBudget", 0), ("OutOfBudget", 0), 1))
check("time limit: a call that starts before the deadline is made", before_deadline, (b"ok", 1))


unbounded_reads = []


class CutPopen(real_popen):
    """A child process whose `communicate` is given at most `cut` seconds when `cut` is set (a `git` call's time limit is the timeout of
    its `communicate`). With `ready` set its first character of stdout, which the child writes once it is set up, is read before that
    time starts. A `communicate` with no time limit reads the pipes to their end whatever holds them: it is recorded in `unbounded_reads`
    (a failure of the check that reads them) and calls `release`, so a held child does not make the test run wait for ever."""
    cut = None
    release = None
    ready = False

    def communicate(self, input=None, timeout=None):
        if timeout is None:
            unbounded_reads.append(self.args)
            if self.release:
                self.release()
        else:
            if self.ready:
                self.ready = False
                self.stdout.read(1)
            if self.cut:
                timeout = min(timeout, self.cut)
        return super().communicate(input, timeout)


def hung(call, seconds=("MAX_CALL_SECONDS", 1), only=lambda args: True, first_only=False, cut=None, program=None, pass_fds=(), ready=False,
         after=None):
    """(what `call` raised or gave, whether each child process it started had ended when `call` returned, whether a child got to the end
    of its program, how many `communicate` calls without a time limit there were, what `after` gave) with the time limit `seconds` (a
    constant's name and value) set small. Each child that stands in for a call `only` accepts (the first such call when `first_only`; with
    `cut` its time limit is that many seconds) runs `program` (a function of the path of its marker file, which the program creates at
    its end) or by default blocks on a pipe this function holds open until the end, so a child the script does not stop is still running
    when `call` returns, and is released here. `pass_fds` stay open in the child, and `ready` makes `communicate` wait for the child's
    first character of stdout. `after(marker)` runs when `call` has returned, before the release. A call that has no time limit is not
    held: its child is released at once, so a script without a limit fails a check and does not wait for ever. A `subprocess.run` call's
    limit is its `timeout`, and a `Popen` call's is the `timeout` of its `communicate`."""
    procs = []
    gate_r, gate_w = os.pipe()
    released = []
    del unbounded_reads[:]

    def release():
        if not released:
            released.append(True)
            os.close(gate_w)

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as marker_dir:
        marker = os.path.join(marker_dir, "finished")
        text = program(marker) if program else "import sys\nsys.stdin.buffer.read(1)\nopen(%r, 'w').close()" % marker

        def start(args, *a, **kw):
            if not only(args) or (first_only and procs):
                return real_popen(args, *a, **kw)
            procs.append(CutPopen([sys.executable, "-I", "-c", text] + list(args)[1:], *a, stdin=gate_r, pass_fds=pass_fds, **kw))
            procs[-1].cut, procs[-1].release, procs[-1].ready = cut, release, ready
            return procs[-1]

        def run(args, *a, **kw):
            if only(args) and not (first_only and procs):
                if kw.get("timeout") is None:
                    release()
                elif cut:
                    kw["timeout"] = cut
            return real_run(args, *a, **kw)

        subprocess.Popen, subprocess.run = start, run
        try:
            with lowered(*seconds):
                try:
                    result = call()
                except Exception as e:
                    result = e
            ended = [p.poll() is not None for p in procs]
            extra = after(marker) if after else None
            unbounded = len(unbounded_reads)
        finally:
            subprocess.Popen, subprocess.run = real_popen, real_run
            release()
            for p in procs:
                try:
                    p.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
            os.close(gate_r)
        return result, ended, os.path.exists(marker), unbounded, extra


def child_api():
    a = cr.Api(10)
    a.check_reserve = lambda: None
    return a


no_limit_call = hung(lambda: child_api().raw("repos/o/r/actions/runs/1"))
check("time limit: a gh call with no byte limit that runs past MAX_CALL_SECONDS is stopped and raises OutOfBudget, and its child has ended",
      (isinstance(no_limit_call[0], cr.OutOfBudget), no_limit_call[1], no_limit_call[2]), (True, [True], False))
limit_call = hung(lambda: child_api().raw("repos/o/r/actions/jobs/1/logs", limit=1000))
check("time limit: a gh call with a byte limit that runs past MAX_CALL_SECONDS is stopped and raises OutOfBudget, and its child has ended",
      (isinstance(limit_call[0], cr.OutOfBudget), limit_call[1], limit_call[2]), (True, [True], False))
check("time limit: a gh call stopped at its own limit, with no deadline to the sweep, raises CallTooLong with and without a byte limit, and it is no time stop",
      (isinstance(no_limit_call[0], getattr(cr, "CallTooLong", ())), isinstance(limit_call[0], getattr(cr, "CallTooLong", ())),
       getattr(no_limit_call[0], "time_stop", None),
       getattr(limit_call[0], "time_stop", None)), (True, True, False, False))
reserve_call = hung(lambda: cr.Api(10).check_reserve())
check("time limit: a rate limit read that runs past MAX_CALL_SECONDS changes nothing, and its child has ended", reserve_call[:3], (None, [True], False))


# A `gh` call that hits its own limit while the sweep still has time to its deadline is not the sweep's time: the run being read gets no
# partial line, and a later sweep reads it. A call stopped once the deadline has passed is the sweep's time and gives the partial line
# (#12290). The first artifact comes from canned bytes, and the second goes through the real `gh` call path to a child that does not end.
class DownloadApi(cr.Api):
    def raw(self, path, limit=None):
        if path.startswith("repos/o/r/actions/runs/11/artifacts"):
            return json.dumps(ARTS3).encode("utf-8")
        if path.endswith("/artifacts/70/zip"):
            return good_zip
        return super().raw(path, limit)


def second_download_stops(deadline_passes):
    """(what classes_record gave or raised, the errors it put in the list for a stop) when the second artifact's `gh` call runs past its
    limit and the clock reads, by the time the call is stopped, a time before the sweep's deadline or a time after it."""
    now, ended = [0.0], []
    api = DownloadApi(10, 100.0, lambda: now[0])
    api.check_reserve = lambda: None

    def start(args):
        if deadline_passes:
            now[0] = 500.0
        return True

    got = hung(lambda: cr.classes_record(api, REPO, dict(RUN, run_attempt=1), ended), only=start)[0]
    if isinstance(got, Exception):
        got = "raised " + type(got).__name__
    elif isinstance(got, dict):
        got = (got["classes_ran"], got["skipped_artifacts"], got.get("truncated"))
    return got, [type(e).__name__ for e in ended]


check("time limit: a download that runs past MAX_CALL_SECONDS with time left to the sweep's deadline writes no line for the run, and leaves the list empty",
      tried(lambda: second_download_stops(False)), ("raised CallTooLong", []))
check("time limit: a download stopped after the sweep's deadline gives the line of what was read, marked truncated, with the error in the list",
      tried(lambda: second_download_stops(True)), ((["E.F", "G.Good"], 1, True), ["OutOfBudget"]))


# One `gh` call, and the rate limit read before it, run for at most the smaller of MAX_CALL_SECONDS and the time left to the sweep's
# deadline, and at least 1 second while the deadline has not passed (#12250). The stub keeps the timeout each call is given.
def timeouts_of(now, deadline):
    """The timeouts of the calls `Api.raw` makes (the rate limit read first, then the call) for an Api whose clock reads `now`."""
    seen = []

    def stub(args, *a, **kw):
        seen.append(kw.get("timeout"))
        return subprocess.CompletedProcess(args, 0, b"ok", b"")

    cr.subprocess.run = stub
    try:
        tried(lambda: cr.Api(10, deadline, lambda: now).raw("repos/o/r/actions/runs/1"))
    finally:
        cr.subprocess.run = real_run
    return seen


check("time limit: with 5 seconds to the deadline the rate limit read and the call are each given at most 5", tried(lambda: timeouts_of(95.0, 100.0)), [5, 5])
check("time limit: with the deadline far off the calls are given MAX_CALL_SECONDS", tried(lambda: timeouts_of(0.0, 100000.0)), [cr.MAX_CALL_SECONDS] * 2)
check("time limit: with under a second to a deadline that has not passed the calls are given 1 second",
      tried(lambda: timeouts_of(99.5, 100.0)), [1, 1])


def timer_seconds(now, deadline):
    """The seconds the byte-limited path of `Api.raw` gives its timer, for an Api whose clock reads `now`."""
    seen = []
    real_timer = cr.threading.Timer

    class Recording(real_timer):
        def __init__(self, interval, *a, **kw):
            seen.append(interval)
            super().__init__(interval, *a, **kw)

    cr.threading.Timer = Recording
    cr.subprocess.Popen = lambda args, **kw: FakeGh(subprocess.CompletedProcess(args, 0, b"log", b""), kw)
    try:
        limited = cr.Api(10, deadline, lambda: now)
        limited.check_reserve = lambda: None
        tried(lambda: limited.raw("repos/o/r/actions/jobs/1/logs", limit=1000))
    finally:
        cr.threading.Timer = real_timer
        cr.subprocess.Popen = real_popen
    return seen


check("time limit: a call with a byte limit is given the time left to the deadline too", tried(lambda: timer_seconds(95.0, 100.0)), [5])

# A `git` call that does not end is stopped after MAX_GIT_SECONDS and counts as a failed try of its step, like a push that fails: a publish
# whose first push hangs sends its lines with the next try, and with one try it fails. The hung push is a child blocked on a held pipe.
git_timeouts = []


class RecordingPopen(real_popen):
    """A child process that keeps the time limit each `git` call gives its `communicate`."""

    def communicate(self, input=None, timeout=None):
        if self.args[0] == "git":
            git_timeouts.append(timeout)
        return super().communicate(input, timeout)


with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
    git_remote, git_work = os.path.join(tmp, "r.git"), os.path.join(tmp, "w")
    sh("git", "init", "-q", "--bare", git_remote)
    cr.subprocess.Popen = RecordingPopen
    try:
        tried(lambda: (cr.sync(git_work, git_remote), cr.publish(git_work, git_remote, [mk(1)])))
    finally:
        cr.subprocess.Popen = real_popen
check("time limit: every git call of a sync and a publish is given MAX_GIT_SECONDS", (len(git_timeouts) > 8, set(git_timeouts)),
      (True, {const("MAX_GIT_SECONDS", 120)}))

for tries, label in ((2, "the next try sends the lines"), (1, "the publish fails")):
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        git_remote, git_work = os.path.join(tmp, "r.git"), os.path.join(tmp, "w")
        sh("git", "init", "-q", "--bare", git_remote)
        cr.sync(git_work, git_remote)
        held = hung(lambda: cr.publish(git_work, git_remote, [mk(1)], tries=tries), ("MAX_GIT_SECONDS", 20),
                    lambda args: args[0] == "git" and "push" in args, first_only=True, cut=1)
        check("time limit: a git push that runs past MAX_GIT_SECONDS is stopped and counts as a failed try, %s" % label,
              tried(lambda: (held[0] if tries == 2 else type(held[0]).__name__, held[1], held[2], remote_lines(git_remote, "2026-12-09"))),
              (1, [True], False, [1]) if tries == 2 else ("RuntimeError", [True], False, None))

# A process git starts can keep git's pipes open after git itself is gone (its network helper, for one). A `git` call that ran past its time
# must not read a pipe to its end afterwards, or the call lasts as long as that process (#12250). The stand-in for git starts a second
# process that holds the pipes it inherited, blocked on the pipe `hung` holds, and writes `r` to its stdout once it is set up. `probe_w`
# stays open in both processes (POSIX), so the end of file of `probe_r` says every one of them has ended.
POSIX = os.name == "posix"


def git_with_helper(leader_ignores_term, helper_ignores_term, helper_apart, wait_for_end):
    """(the exception `git` raised, whether its process ended, how many pipe reads had no time limit, (the helper has not reached the end
    of its program, the helper still holds the probe pipe or None off POSIX), whether the helper ended once released or None off POSIX)
    for a `git` call whose stand-in starts a helper. `helper_apart` puts the helper in a session of its own, outside git's process group.
    The helper is released after `git` returned; `wait_for_end` is how long the first look at the probe waits for its end of file."""
    probe_r, probe_w = os.pipe() if POSIX else (None, None)
    helper = ["import signal, sys", "signal.signal(signal.SIGTERM, signal.SIG_IGN)" if helper_ignores_term else "",
              "sys.stdout.write('r')", "sys.stdout.flush()", "sys.stdin.buffer.read(1)"]

    def program(marker):
        helper_text = "\n".join(helper + ["open(%r, 'w').close()" % (marker + "-helper")])
        # The helper is given the standard handles by name: on Windows a child started with none given inherits no handle of its parent.
        # Only the helper reads the pipe `hung` holds: on Windows the start of a process that shares a pipe with a reader waits for the read.
        return "\n".join(["import signal, subprocess, sys, threading", "signal.signal(signal.SIGTERM, signal.SIG_IGN)" if leader_ignores_term else "",
                          "subprocess.Popen([sys.executable, '-I', '-c', %r], stdin=sys.stdin, stdout=sys.stdout, stderr=sys.stderr, "
                          "start_new_session=%r%s)" % (helper_text, helper_apart and POSIX, ", pass_fds=(%d,)" % probe_w if POSIX else ""),
                          "threading.Event().wait()"])

    def after(marker):
        open_probe = None
        if POSIX:
            os.close(probe_w)
            open_probe = not select.select([probe_r], [], [], wait_for_end)[0]
        return not os.path.exists(marker + "-helper"), open_probe

    def git_call():
        with lowered("GIT_STOP_SECONDS", 1):
            return cr.git(tempfile.gettempdir(), "status")

    got = hung(git_call, ("MAX_GIT_SECONDS", 20), lambda args: args[0] == "git", first_only=True, cut=1, program=program,
               pass_fds=(probe_w,) if POSIX else (), ready=True, after=after)
    helper_ended = None
    if POSIX:
        helper_ended = bool(select.select([probe_r], [], [], 30)[0]) and os.read(probe_r, 1) == b""
        os.close(probe_r)
    return type(got[0]).__name__, got[1], got[3], got[4], helper_ended


# The helper is outside git's process group (a session of its own) and holds the pipes: `git` returns, and the helper is still there.
check("time limit: a git call that runs past MAX_GIT_SECONDS returns while a process git started still holds its pipes, and reads no pipe to its end",
      tried(lambda: git_with_helper(False, False, True, 0)),
      ("GitTimeout", [True], 0, (True, True if POSIX else None), True if POSIX else None))

if POSIX:
    # git ignores SIGTERM and so does its helper in the same process group: the group is killed once git has had GIT_STOP_SECONDS to end.
    check("time limit: a git call that ignores the request to stop is killed with its process group",
          tried(lambda: git_with_helper(True, True, False, 10)), ("GitTimeout", [True], 0, (True, False), True))
    # git ends at SIGTERM and its helper in the group does not: the kill of the group is sent although git has ended.
    check("time limit: a helper in git's process group that outlives git's end at the request to stop is killed",
          tried(lambda: git_with_helper(False, True, False, 10)), ("GitTimeout", [True], 0, (True, False), True))


class StubbornGit:
    """A `git` process that records the calls made to end it; its waits with a time limit time out until it is killed, unless it `ends`
    at `terminate`."""

    def __init__(self, ends):
        self.calls, self.ends = [], ends

    def terminate(self):
        self.calls.append("terminate")

    def kill(self):
        self.calls.append("kill")

    def wait(self, timeout=None):
        self.calls.append("wait" if timeout is None else "wait(%s)" % timeout)
        if timeout is not None and not self.ends and "kill" not in self.calls:
            raise subprocess.TimeoutExpired("git", timeout)
        return 0


# Without a process group (Windows) a `git` call is terminated, and killed when it has not ended: TerminateProcess ends a real child, so
# the kill is reached here through a stand-in that does not end, on every platform.
def stopped_calls(ends):
    stuck = StubbornGit(ends)
    with lowered("GIT_STOP_SECONDS", 3):
        cr.stop_git(stuck, False)
    return stuck.calls


check("time limit: a git process without a process group is terminated, and killed when it has not ended after GIT_STOP_SECONDS",
      (tried(lambda: stopped_calls(False)), tried(lambda: stopped_calls(True))),
      (["terminate", "wait(3)", "kill", "wait"], ["terminate", "wait(3)", "wait"]))

if failures:
    print(f"{len(failures)} check(s) failed:")
    print("\n".join(failures))
    sys.exit(1)
print("ci-record-test.py: all checks passed")
