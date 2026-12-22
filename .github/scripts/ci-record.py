#!/usr/bin/env python3
"""Record each finished PR CI and Nightly Build run's test results on the `ci-data` branch (#11106).

Anyone who wants the history of which tests failed, and which classes ran, used to read it through the API: list the runs, list each
failed run's jobs, read each failed job's log. Measuring which tests catch real defects (#11104) took about 7,500 calls that way and ran
the account's 5,000 an hour allowance out twice. This script reads each run once, inside CI, and appends one JSON line per run and
attempt to `runs/<YYYY-MM-DD>.jsonl` (the day the run was created) on an orphan branch, so a reader gets the whole history with
`git fetch` and makes no API call. A month file `runs/<YYYY-MM>.jsonl` from before day files is read and never written (#12232).

  python -I .github/scripts/ci-record.py record --repo OWNER/NAME [--days 2] [--budget 500] [--dry-run]
  python -I .github/scripts/ci-record.py read [--month YYYY-MM] [--remote origin]     # prints the month's lines (git fetch + git show)

`record` is a sweep, not an event handler: it lists the completed runs of the last --days days, skips every run and attempt already on
the branch, reads the rest oldest first, the repository's own runs before the runs of forks, and publishes the lines in one or two
commits. A run is recorded in the file of its creation day (or the month file
of its month), so the sweep fetches the branch without file contents, checks out README.md and the files of the days it covers, and reads
only those (#12235). Nothing from the triggering event is read, so it does not matter which event started it, and two sweeps that
overlap record each run once (the key is run id plus attempt, checked again after every push race). A sweep stops reading at --budget
API calls, when the token's hourly quota is nearly gone (see Api.check_reserve), or at a call that keeps failing, at the sweep's time
limit (MAX_SWEEP_SECONDS) or at one `gh` call that runs past MAX_CALL_SECONDS, and publishes what it has, and the next sweep starts at
the oldest run left. A failing call makes it exit 1.

A line holds: run_id, attempt, workflow, event, branch, head_sha, pr (the pull request number, or null), fork, conclusion, created_at,
finished_at, failed_jobs (the names of the jobs that ended in failure), failed (each failed test's class and method, from the `[FAIL]`
lines of those jobs' logs) and logs ("ok" when every failed job's log was read whole, "expired" when every failed job's log had expired,
"partial" otherwise: some failed job's log expired, was not read, or was read only to its first bytes, or "none" when no job failed).

Reading a run's xunit XML costs one list call and up to about 20 downloads, so it is a separate pass that runs on the calls left after
the attempts of its group of runs are recorded, newest runs first (the artifacts expire after 7 days). A sweep goes in this order: the
attempts of the repository's own runs, the first publish, the classes lines of the own runs, the attempts of fork runs, the classes lines
of fork runs, the last publish (#12250). Its result is a separate line for the same run and attempt,
`{"kind":"classes","run_id":..,"attempt":..,"created_at":..,"classes_ran":[..],"skipped_artifacts":N}`: the distinct classes whose tests
passed or failed in the run's xunit XML, `[]` when XML was read and no test in it passed or failed, or null when the run uploaded none
that can still be read. `skipped_artifacts` counts the result artifacts left unread for size (over MAX_ARTIFACT_BYTES, or a zip whose
XML is over MAX_ZIP_XML_BYTES), those with a file over MAX_MEMBER_BYTES, those past MAX_RESULT_ARTIFACTS_PER_RUN, those that cannot be
read and, in a line written when the sweep's time ran out inside the run's reads, those not yet read (the line then has
`"truncated":true`, see classes_record), so a reader can tell a classes_ran that lacks those artifacts' classes (a failed Darling shard
that uploaded a crash dump is the likely one) from a complete one. It is 0 when none were skipped. A classes line of a fork run also
carries `"fork":true` (a same-repo line has no such key). A reader joins the line to the run's line on run_id and attempt. A run line has
no "kind". A run whose classes line is missing was not reached yet, its artifacts expired first, or its record was left out at a day
file's hard size (it has no line until a later sweep writes it).

Limits a reader should know:
  * The classes line holds only what the run's artifacts hold. A green Nightly run usually uploads no Darling XML (nightly.yml uploads the
    Darling shards' results only as `darling-pg-failure-N` when a shard fails, or when its `stop_pg` step ends in failure, which is
    continue-on-error, so a shard whose tests passed can upload too), so its classes line usually holds Lite classes only.
  * Artifacts belong to the run and a re-run overwrites each by name, so only the latest attempt's classes line can be written. The XML
    files carry their attempt in the name (`-a<attempt>.xml`), and only the latest attempt's files are read. After a partial re-run (only
    the failed jobs), the artifacts of legs that were not re-run hold only attempt 1's files, so the latest attempt's classes line holds
    the classes of the legs that ran in that attempt and nothing from attempt 1.
  * A run is found while it is inside the `--days` window of a sweep. A run that is re-run after it left the window gets no line for the
    new attempt, because the window is by creation date and the sweep never lists it again.

What it reads is data and never code: the run's metadata, its jobs, the failed jobs' log text (read line by line) and the xunit XML
inside the run's result artifacts (matched with a regex, size-capped, never handed to an XML parser, and never extracted to disk).
What one run can add to a sweep is bounded: see MAX_LOG_LINE_CHARS, MAX_TAG_CHARS, MAX_LIST_ENTRIES, MAX_NAME_CHARS and MAX_LINE_BYTES,
and what a sweep reads and writes in total: MAX_FAILED_LOGS_PER_RUN and MAX_RESULT_ARTIFACTS_PER_RUN (per run), MAX_LOG_BYTES (per log),
MAX_DAY_FILE_BYTES and MAX_FORK_DAY_BYTES (per day file, with the higher MAX_DAY_FILE_HARD_BYTES and MAX_FORK_DAY_HARD_BYTES for a key-only
line), and the time limits MAX_SWEEP_SECONDS, MAX_CALL_SECONDS and MAX_GIT_SECONDS (#12257, #12250).
A record where a cap applied, an over-long tag or a log line that ends in `[FAIL]` was not read, a failed job's log was left unread or
cut, the size limit cut a list, or a classes line was written with some of its run's artifacts not read (the sweep's time ran out) has
`"truncated": true`, and its lists are then the first entries of the full list (a name is capped in
characters and the limit is in bytes, so a list can be shorter than its cap; `failed` is the first entries of the full list only when
every failed job's log was read whole, and otherwise holds what the logs that were read hold). A record written when its day file is
full, or its fork runs' share of it, is a key-only line: `kind` (a classes line), `run_id`, `attempt`, `created_at`, `"truncated": true`
and, for a fork run, `"fork": true`, and a reader takes every other key as empty. A record whose key-only line would pass
MAX_DAY_FILE_HARD_BYTES (or MAX_FORK_DAY_HARD_BYTES for a fork run) is left out with a printed line, once per run in a sweep, and is
read again by the later sweeps while its day is in their window (#12250).
A sweep records the attempts of the repository's own runs, then their classes lines, then the attempts of fork runs and their classes
lines (see candidates, classes_order and cmd_record), so the runs of forks are read only after the repository's own runs.
It writes only to `ci-data`. The caller checks out no pull request code."""
import argparse
import base64
import heapq
import io
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
import warnings
import zipfile
from datetime import date, datetime, timedelta, timezone

BRANCH = "ci-data"
# The workflows recorded, by file. A run of the `schedule` event only re-dispatches the real run, so it holds no results.
WORKFLOWS = ("pr.yml", "nightly.yml")
SKIP_EVENTS = ("schedule",)
# The artifacts that hold xunit XML: PR CI's per-leg results and its pinned-hours job's results (pr.yml), and Nightly's Lite timing files
# and the Darling shards' results when a shard fails (nightly.yml). A pull request controls what is inside them, so the size is capped
# before a download and again while reading.
XUNIT_ARTIFACT = re.compile(r"^(?:ci-test-results-\d+|pinned-hours-results|lite-tests-timing-nightly-\d+|darling-pg-failure-\d+)$")
MAX_ARTIFACT_BYTES = 25 * 1024 * 1024
MAX_MEMBER_BYTES = 60 * 1024 * 1024
# The most XML one artifact's zip may hold in total (the sizes its headers declare for the members that are read), so many members that
# are each under MAX_MEMBER_BYTES cannot add up. An artifact over it is skipped.
MAX_ZIP_XML_BYTES = 200 * 1024 * 1024
# The runs endpoint answers at most this many results for one filtered query: later pages come back empty, which reads as the end.
MAX_QUERY_RESULTS = 1000
PUSH_TRIES = 5
# The sweep reads the rate limit before its first call and then every RATE_CHECK_EVERY calls, and stops when the REST calls left are under
# max(RATE_RESERVE_MIN, limit // RATE_RESERVE_DIVISOR): the rest of the quota belongs to the other workflows (#11106).
RATE_CHECK_EVERY = 25
RATE_RESERVE_MIN = 200
RATE_RESERVE_DIVISOR = 5
# What one run can add to a sweep: a log line longer than MAX_LOG_LINE_CHARS and a test tag longer than MAX_TAG_CHARS are not read, a
# record's lists keep MAX_LIST_ENTRIES entries and its names MAX_NAME_CHARS characters (a record where a cap applied carries
# "truncated": true, as it is when an over-long tag or an over-long line that ends in `[FAIL]` was not read), and a line over
# MAX_LINE_BYTES is written with its lists cut to their first entries (#12249).
MAX_LOG_LINE_CHARS = 4000
MAX_TAG_CHARS = 4000
MAX_LIST_ENTRIES = 2000
MAX_NAME_CHARS = 200
MAX_LINE_BYTES = 1000000
# What a sweep reads and writes in total (#12257): per run, the failed jobs whose logs are read and the result artifacts downloaded; per
# log, the bytes read; per day file, its bytes and the bytes of the lines of fork runs in it (a record that would take its file past
# either is written as a key-only line, and one whose key-only line would pass the higher "hard" size is left out, #12250); and the
# seconds a sweep may take, one `gh` call may take and one `git` call may take.
MAX_FAILED_LOGS_PER_RUN = 20
MAX_RESULT_ARTIFACTS_PER_RUN = 40
MAX_LOG_BYTES = 8 * 1024 * 1024
MAX_DAY_FILE_BYTES = 50 * 1024 * 1024
MAX_FORK_DAY_BYTES = 10 * 1024 * 1024
MAX_DAY_FILE_HARD_BYTES = 60 * 1024 * 1024
MAX_FORK_DAY_HARD_BYTES = 12 * 1024 * 1024
MAX_SWEEP_SECONDS = 12 * 60
MAX_CALL_SECONDS = 180
MAX_GIT_SECONDS = 120
# The seconds a `git` call that ran past MAX_GIT_SECONDS is given to end after it is asked to stop, before it is killed (#12250).
GIT_STOP_SECONDS = 5

_ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
# A job log line is `<UTC time stamp> <text>`, and the shard scripts add a `[darling 6-main] ` tag in front of the runner's own line. That
# line is 4 spaces, the test's display name and `[FAIL]`. Its output and stack trace are indented 6, so a `[FAIL]` a test prints itself
# is not a result line (ci-select.py _result_name reads a result line the same way, but splits a log with splitlines(), #12250).
_LOG_STAMP = re.compile(r"^\S+Z (?:\[[^\]]+\] )?")
_TEST_TAG = re.compile(r"<test\s[^<>]{0,%d}>" % MAX_TAG_CHARS)
_TEST_START = re.compile(r"<test\s")
_ATTR_RESULT = re.compile(r'\sresult="([^"]*)"')
_ATTR_TYPE = re.compile(r'\stype="([^"]*)"')
# The shard scripts name each timing file `...-a<run attempt>.xml`.
_ATTEMPT_SUFFIX = re.compile(r"-a(\d+)\.xml$")


class OutOfBudget(Exception):
    """The sweep has to stop reading: its API call budget is spent, its deadline (MAX_SWEEP_SECONDS) has passed, one `gh` call ran past
    the per-call limit (MAX_CALL_SECONDS, or the time left to the deadline when that is less), the token's hourly quota reserve is
    reached, or the API's rate limit answered. `time_stop` is True only when the sweep's own deadline has passed (the deadline itself,
    or a `gh` call stopped at or after it) and False for the others, a call that hit its own limit with time left to the sweep
    included, which is the CallTooLong subclass (#12250, #12290)."""

    def __init__(self, *args, time_stop=False):
        super().__init__(*args)
        self.time_stop = time_stop


class CallTooLong(OutOfBudget):
    """One `gh` call ran past its own limit (MAX_CALL_SECONDS) while the sweep's deadline was still ahead. It ends that call only: the
    run being read gets no line from this sweep, a later sweep reads it again, and the sweep goes on with the next run (#12290)."""


class GitTimeout(RuntimeError):
    """One `git` call ran past MAX_GIT_SECONDS and was stopped (#12250)."""


class ArtifactTooLarge(Exception):
    """An artifact's XML files hold more than MAX_ZIP_XML_BYTES in total, so none of it is read."""


def split_test_name(raw):
    """(class, method) of a runner display name `Ns.Class.Method` or `Ns.Class.Method(arg, arg)` (a theory case's arguments are left
    off, and may hold dots). A name with no dot has no class."""
    name = raw.split("(", 1)[0].strip()
    cls, dot, method = name.rpartition(".")
    return (cls, method) if dot else ("", name)


def failed_tests_of_log(text, dropped=None):
    """The failed tests of one job's log, as a sorted list of (class, method). A line longer than MAX_LOG_LINE_CHARS is not read, and
    when `[FAIL]` is in its last 64 characters, after colour codes and trailing white space are removed (it could have been a result
    line), its length is added to the list `dropped` when one is given. A result line is 4 spaces, a name that starts with a non-space,
    white space and `[FAIL]`. Lines end at "\\n" only, and one trailing "\\r" is dropped (#12257, #12250)."""
    out = set()
    for line in text.split("\n"):
        if line.endswith("\r"):
            line = line[:-1]
        if len(line) > MAX_LOG_LINE_CHARS:
            if dropped is not None and "[FAIL]" in _ANSI.sub("", line[-(MAX_LOG_LINE_CHARS + 64):]).rstrip()[-64:]:
                dropped.append(len(line))
            continue
        s = _LOG_STAMP.sub("", _ANSI.sub("", line).lstrip("﻿"), count=1).rstrip()
        if not (s.endswith("[FAIL]") and s.startswith("    ") and len(s) > 4 and not s[4].isspace()):
            continue
        body = s[4:-6]
        name = body.rstrip()
        if name and len(name) < len(body):
            out.add(split_test_name(name))
    return sorted(out)


def classes_of_xunit(text, dropped=None):
    """The classes with a test that passed or failed in one xunit XML file's text (a skipped or not-run test did not run). The number
    of `<test` tags that are not read (over MAX_TAG_CHARS) is added to the list `dropped` when one is given."""
    out, read = set(), 0
    for m in _TEST_TAG.finditer(text):
        read += 1
        tag = m.group(0)
        r = _ATTR_RESULT.search(tag)
        t = _ATTR_TYPE.search(tag)
        if r and t and r.group(1) in ("Pass", "Fail") and t.group(1):
            out.add(t.group(1))
    if dropped is not None:
        unread = sum(1 for _ in _TEST_START.finditer(text)) - read
        if unread > 0:
            dropped.append(unread)
    return out


def _of_attempt(name, attempt):
    """True when the file `name` belongs to run attempt `attempt`: its name ends `-a<attempt>.xml`, or it carries no attempt, or no
    attempt is asked for."""
    m = _ATTEMPT_SUFFIX.search(name)
    return attempt is None or m is None or int(m.group(1)) == attempt


def classes_of_artifact_zip(data, attempt=None, dropped=None, oversize=None):
    """The classes whose tests ran, from the XML files inside one result artifact's zip bytes (timing files: `*timing*.xml`, and with
    `attempt` only the files of that run attempt, see _of_attempt; `dropped` is passed to classes_of_xunit). A file over
    MAX_MEMBER_BYTES is not read, and the number of those is added to the list `oversize` when one is given (#12250). A file counts as read only
    when it holds `</assembly>`: one cut off by a runner that died mid-write is left out, so it cannot read as a run where every test
    was skipped. None when the zip holds no such file to read. Raises ArtifactTooLarge when the files to read hold more than
    MAX_ZIP_XML_BYTES (the artifact is skipped). Raises BadZipFile when a file to read is stored with a method other than stored or
    deflated, and any warning the zip module gives is raised as an error, so the artifact is skipped."""
    out, read = set(), False
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        with zipfile.ZipFile(io.BytesIO(data)) as z:
            named = [i for i in z.infolist() if "timing" in i.filename.rsplit("/", 1)[-1] and i.filename.endswith(".xml")
                     and _of_attempt(i.filename, attempt)]
            members = [i for i in named if i.file_size <= MAX_MEMBER_BYTES]
            if oversize is not None and len(members) < len(named):
                oversize.append(len(named) - len(members))
            if any(i.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED) for i in members):
                raise zipfile.BadZipFile("a file uses a compression method that is not read")
            if sum(i.file_size for i in members) > MAX_ZIP_XML_BYTES:
                print("skipping an artifact: its XML files hold more than %d bytes" % MAX_ZIP_XML_BYTES)
                raise ArtifactTooLarge()
            for info in members:
                with z.open(info) as f:
                    text = f.read(MAX_MEMBER_BYTES + 1).decode("utf-8", "replace")
                if "</assembly>" in text:
                    out |= classes_of_xunit(text, dropped)
                    read = True
    return out if read else None


class Api:
    """`gh api` with a call budget and a time limit. A 404 or 410 (an expired log or artifact) answers None. A call that starts at or
    after `deadline` (a reading of `clock`, default time.monotonic) and one `gh` call that runs past call_seconds() raise OutOfBudget;
    `time_stop` is set when the deadline has passed by then (#12257, #12250, #12290)."""

    def __init__(self, budget, deadline=None, clock=time.monotonic):
        self.budget = budget
        self.deadline = deadline
        self.clock = clock
        self.calls = 0
        # A job log carries ANSI colour codes, and a newer gh refuses to output a response with escape sequences unless it is
        # passed this flag (#11106). The output is captured, and failed_tests_of_log strips the codes. An older gh has no such
        # check and does not know the flag, so raw drops it at the first "unknown flag" answer.
        self.flags = ["--allow-escape-sequences"]

    def left(self):
        return self.budget - self.calls

    def call_seconds(self):
        """The seconds one `gh` call may run: MAX_CALL_SECONDS, or the time left to the deadline when that is less, and at least 1 (also
        after the deadline, where `raw` stops first) (#12250)."""
        if self.deadline is None:
            return MAX_CALL_SECONDS
        return min(MAX_CALL_SECONDS, max(1, self.deadline - self.clock()))

    def check_reserve(self):
        """Raise OutOfBudget when the token's hourly quota is nearly gone. In Actions every workflow in the repository shares the
        GITHUB_TOKEN's 1,000 REST calls an hour, and a sweep may spend --budget of them, so two or three busy merges in an hour could
        leave the other workflows' `gh` calls with none (#11106). `gh api rate_limit` costs nothing against the quota and does not
        count toward self.calls. A read that fails or runs past call_seconds() changes nothing: the sweep carries on with its own
        budget."""
        try:
            p = subprocess.run(["gh", "api", "rate_limit"], capture_output=True, timeout=self.call_seconds())
        except subprocess.TimeoutExpired:
            return
        if p.returncode != 0:
            return
        try:
            core = json.loads(p.stdout)["resources"]["core"]
            remaining, limit = int(core["remaining"]), int(core["limit"])
        except (ValueError, KeyError, TypeError):
            return
        reserve = max(RATE_RESERVE_MIN, limit // RATE_RESERVE_DIVISOR)
        if remaining < reserve:
            raise OutOfBudget("%d REST calls are left of %d, and %d are kept for the other workflows" % (remaining, limit, reserve))

    def _out_of_time(self):
        if self.deadline is not None and self.clock() >= self.deadline:
            raise OutOfBudget("the sweep's time is spent", time_stop=True)

    def _too_long(self, seconds):
        """The error for one `gh` call that ran past `seconds`: the sweep's own time (an OutOfBudget with `time_stop`) when the deadline has
        passed by then, else a CallTooLong, a call stopped at its per-call limit with time left to the sweep (#12290)."""
        text = "a gh call ran longer than %s seconds" % seconds
        if self.deadline is not None and self.clock() >= self.deadline:
            return OutOfBudget(text, time_stop=True)
        return CallTooLong(text)

    def _gh(self, path, limit):
        """(exit code, stdout, stderr) of one `gh api` call. With a `limit` no more than limit + 1 bytes of the response are held: when
        that many come back the process is stopped, which is not an error, and the caller sees the extra byte. A call that runs past
        call_seconds() is stopped and raises OutOfBudget (#12257, #12250)."""
        cmd = ["gh", "api", path] + self.flags
        seconds = self.call_seconds()
        if limit is None:
            try:
                p = subprocess.run(cmd, capture_output=True, timeout=seconds)
            except subprocess.TimeoutExpired:
                raise self._too_long(seconds) from None
            return p.returncode, p.stdout, p.stderr
        stopped = threading.Event()
        with tempfile.TemporaryFile() as err, subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=err) as p:
            def stop():
                if p.poll() is None:
                    stopped.set()
                    p.kill()

            timer = threading.Timer(seconds, stop)
            timer.daemon = True
            timer.start()
            try:
                data = p.stdout.read(limit + 1)
            finally:
                timer.cancel()
                timer.join()
            if stopped.is_set():
                p.wait()
                raise self._too_long(seconds)
            if len(data) > limit:
                p.kill()
                p.wait()
                return 0, data, b""
            code = p.wait()
            err.seek(0)
            return code, data, err.read(1 << 20)

    def raw(self, path, limit=None):
        """The response bytes of `gh api path`, or None for a 404 or 410. With a `limit` the response is read to limit + 1 bytes."""
        if self.calls >= self.budget:
            raise OutOfBudget("the call budget is spent")
        self._out_of_time()
        if self.calls % RATE_CHECK_EVERY == 0:
            self.check_reserve()
            self._out_of_time()
        self.calls += 1
        for attempt in range(3):
            if attempt:
                self._out_of_time()
            code, out, err = self._gh(path, limit)
            if code == 0:
                return out
            err = err.decode("utf-8", "replace")
            if self.flags and "unknown flag: --allow-escape-sequences" in err:
                self.flags = []
                continue
            if "rate limit" in err.lower():
                raise OutOfBudget("GitHub's rate limit answered")
            if "404" in err or "410" in err or "Not Found" in err or "expired" in err.lower():
                return None
            time.sleep(2 * (attempt + 1))
        raise RuntimeError("gh api failed for " + path.split("?")[0] + ": " + " ".join(err.split())[:200])

    def json(self, path):
        data = self.raw(path)
        return None if data is None else json.loads(data)


def run_key(rec):
    return (rec.get("kind", "run"), int(rec["run_id"]), int(rec["attempt"]))


# A day file runs/<YYYY-MM-DD>.jsonl, or a month file runs/<YYYY-MM>.jsonl written before there were day files (#12232).
_RUN_FILE = re.compile(r"[0-9]{4}-[0-9]{2}(-[0-9]{2})?\.jsonl")
_DAY = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_MONTH = re.compile(r"[0-9]{4}-[0-9]{2}")


def window_names(first_day, last_day):
    """The names of the files that can hold the record of a run created from the UTC day `first_day` to `last_day` (dates, both
    included): the day file of each day, and the month file of each month those days fall in (#12235)."""
    names, day = set(), first_day
    while day <= last_day:
        names.add(day.strftime("%Y-%m-%d") + ".jsonl")
        names.add(day.strftime("%Y-%m") + ".jsonl")
        day += timedelta(days=1)
    return sorted(names)


def runs_dir(data_dir):
    """data_dir/runs, or None when the branch has none. Raises when the entry is a link or not a folder."""
    d = os.path.join(data_dir, "runs")
    if not os.path.lexists(d):
        return None
    if os.path.islink(d) or not os.path.isdir(d):
        raise RuntimeError("%s is not a folder" % d)
    return d


def run_files(data_dir, names=None):
    """The day files and month files under runs/, by name, or only those of `names` that exist. Any other entry, and a link or a folder
    named like one, is left alone."""
    d = runs_dir(data_dir)
    if d is None:
        return []
    paths = [os.path.join(d, f) for f in (os.listdir(d) if names is None else names) if _RUN_FILE.fullmatch(f)]
    return sorted(p for p in paths if os.path.isfile(p) and not os.path.islink(p))


def recorded_keys(data_dir, first_day=None, last_day=None, fork_sizes=None):
    """The keys on the branch. With a window (the UTC days `first_day` to `last_day`, dates) only the files that can hold a run
    created in it are read, so the cost does not grow with the age of the branch (#12235). Without one, every file under runs/. A
    key-only line (see key_only) has its keys. When a dict is given as `fork_sizes`, it gets each file read, by path, with the bytes of
    its lines that carry "fork": true, so the file is read once (#12250)."""
    keys = set()
    for fp in run_files(data_dir, None if first_day is None else window_names(first_day, last_day)):
        forks = 0
        with open(fp, "rb") as f:
            for raw in f:
                if raw.strip():
                    rec = json.loads(raw)
                    keys.add(run_key(rec))
                    if rec.get("fork") is True:
                        forks += len(raw)
        if fork_sizes is not None:
            fork_sizes[fp] = forks
    return keys


def record_day(rec):
    """The UTC day a record's run was created (a date), from created_at. Raises ValueError naming the run when there is none."""
    day = str(rec.get("created_at"))[:10]
    try:
        if _DAY.fullmatch(day):
            return date.fromisoformat(day)
    except ValueError:
        pass
    raise ValueError("run %s has no creation date: %r" % (rec.get("run_id"), rec.get("created_at")))


def record_line(rec):
    """The line written for a record. A name is capped in characters and MAX_LINE_BYTES is in serialized bytes, so a record of capped
    names can pass it. A line over it is written with "truncated": true and its lists cut to their first entries: the longest of
    `failed`, `failed_jobs` and `classes_ran` is halved (a list of one becomes empty, a null list stays null) until the line fits, and a
    printed line names the run. Raises RuntimeError naming the run when it is still over with every list empty (#12249)."""
    line = json.dumps(rec, separators=(",", ":")) + "\n"
    if len(line.encode("utf-8")) <= MAX_LINE_BYTES:
        return line
    rec = dict(rec, truncated=True)
    while len(line.encode("utf-8")) > MAX_LINE_BYTES:
        keys = [k for k in ("failed", "failed_jobs", "classes_ran") if rec.get(k)]
        if not keys:
            raise RuntimeError("run %s is over %d bytes with its lists emptied, nothing is written" % (rec.get("run_id"), MAX_LINE_BYTES))
        longest = max(keys, key=lambda k: len(rec[k]))
        rec[longest] = rec[longest][:len(rec[longest]) // 2]
        line = json.dumps(rec, separators=(",", ":")) + "\n"
    print("run %s is over %d bytes, written with its lists cut" % (rec.get("run_id"), MAX_LINE_BYTES))
    return line


def key_only(rec):
    """The key-only line of a record: `kind` (when the record has one), `run_id`, `attempt`, `created_at`, "truncated": true and, for a
    fork run, "fork": true. A reader takes every other key as empty (#12250)."""
    small = {"kind": rec["kind"]} if "kind" in rec else {}
    small.update(run_id=rec["run_id"], attempt=rec["attempt"], created_at=rec["created_at"], truncated=True)
    if rec.get("fork") is True:
        small["fork"] = True
    return small


def append_lines(data_dir, recs, allowed=None, wrote=None, said=None):
    """Append the records the branch lacks to the file of the day they were created, runs/<YYYY-MM-DD>.jsonl. A day stays far under
    GitHub's 100 MB file limit, which a month file reached (#12232). A month file already on the branch is read and never written.
    The records already on the branch are looked up in the files of the days the records span (#12235). A record whose created_at
    does not start with a date, whose day file is a link or not a regular file, or whose line is over MAX_LINE_BYTES with its lists
    empty (see record_line, which cuts the lists first) raises before anything is written. When `allowed` (file names) is given, a
    record whose day file is not among them is left out with a printed line, for a later sweep. A record whose line would take its day
    file (its size on disk plus the lines queued for it) over MAX_DAY_FILE_BYTES, or a record with a true `fork` whose line would take
    the bytes of the fork lines of its day file (those on disk, read with the keys, plus those queued) over MAX_FORK_DAY_BYTES, is
    written as a key-only line (see `key_only`), so its key still lands (a fork record keeps `fork`, so the fork share still counts it),
    and a printed line names the run (#12257). A record whose key-only line would take the day file over MAX_DAY_FILE_HARD_BYTES, or the
    fork lines over MAX_FORK_DAY_HARD_BYTES, is left out: it is not on the branch, so a later sweep reads the run again while its day
    is in the window, and the line naming it is printed once per run in the set `said` (one per call when none is given) (#12250).
    Returns how many were written, and adds the paths of the files written (relative to data_dir) to the list `wrote` when one is
    given."""
    days = [record_day(rec) for rec in recs]
    names = [day.strftime("%Y-%m-%d") + ".jsonl" for day in days]
    inside = []
    for rec, day, name in zip(recs, days, names):
        if allowed is not None and name not in allowed:
            print("run %s was created outside the days this sweep covers, left for a later sweep" % rec.get("run_id"))
        else:
            inside.append((rec, day, name))
    if not inside:
        return 0
    said = set() if said is None else said
    on_disk = {}
    have = recorded_keys(data_dir, min(day for _, day, _ in inside), max(day for _, day, _ in inside), on_disk)
    todo, sizes, forks = [], {}, {}
    for rec, _day, name in inside:
        if run_key(rec) in have:
            continue
        fp = os.path.join(data_dir, "runs", name)
        if os.path.lexists(fp) and (os.path.islink(fp) or not os.path.isfile(fp)):
            raise RuntimeError("%s is not a regular file" % fp)
        line = record_line(rec)
        size = sizes.get(fp)
        if size is None:
            size = os.path.getsize(fp) if os.path.lexists(fp) else 0
        fork = rec.get("fork") is True
        if fork and fp not in forks:
            forks[fp] = on_disk.get(fp, 0)
        n = len(line.encode("utf-8"))
        day_full = size + n > MAX_DAY_FILE_BYTES
        if day_full or (fork and forks[fp] + n > MAX_FORK_DAY_BYTES):
            line = record_line(key_only(rec))
            n = len(line.encode("utf-8"))
            if size + n > MAX_DAY_FILE_HARD_BYTES or (fork and forks[fp] + n > MAX_FORK_DAY_HARD_BYTES):
                if rec.get("run_id") not in said:
                    said.add(rec.get("run_id"))
                    print("run %s is left out, even its key-only line would pass a size limit of its day file, a later sweep reads it again"
                          % rec.get("run_id"))
                continue
            if day_full:
                print("run %s is written as a key-only line, its day file would pass %d bytes" % (rec.get("run_id"), MAX_DAY_FILE_BYTES))
            else:
                print("run %s is written as a key-only line, the lines of fork runs would pass %d bytes of its day file"
                      % (rec.get("run_id"), MAX_FORK_DAY_BYTES))
        have.add(run_key(rec))
        sizes[fp] = size + n
        if fork:
            forks[fp] += n
        todo.append((fp, name, line))
    for fp, _name, line in todo:
        os.makedirs(os.path.dirname(fp), exist_ok=True)
        with open(fp, "a", encoding="utf-8", newline="\n") as f:
            f.write(line)
    if wrote is not None:
        wrote.extend(sorted({"runs/" + name for _fp, name, _line in todo}))
    return len(todo)


def stop_git(proc, posix):
    """Ends the `git` process `proc` that ran past its time and returns once git itself has ended, reading no pipe. With `posix` git leads
    its own process group: the group gets SIGTERM (so git can remove its lock files), and SIGKILL when git has ended or GIT_STOP_SECONDS
    have passed, so a helper git started does not outlive the call. Without it (Windows) the process is terminated, and killed when it
    has not ended GIT_STOP_SECONDS later (#12250)."""
    if posix:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=GIT_STOP_SECONDS)
        except subprocess.TimeoutExpired:
            pass
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    else:
        proc.terminate()
        try:
            proc.wait(timeout=GIT_STOP_SECONDS)
        except subprocess.TimeoutExpired:
            proc.kill()
    proc.wait()


def git(data_dir, *args, check=True, env=None):
    """One `git` call in `data_dir`. A call that runs past MAX_GIT_SECONDS is asked to stop and then killed (see stop_git: on POSIX the
    whole process group, on Windows only the process, which ends without a chance to clean up) and raises GitTimeout. No pipe is read
    after the timeout, so a process git started that keeps the pipes open cannot make the call last longer (#12250)."""
    e = dict(os.environ)
    e.update(env or {})
    cmd = ["git", "-C", data_dir, "-c", "user.name=github-actions[bot]",
           "-c", "user.email=41898282+github-actions[bot]@users.noreply.github.com", *args]
    posix = os.name == "posix"
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace", env=e,
                          start_new_session=posix) as proc:
        try:
            out, err = proc.communicate(timeout=MAX_GIT_SECONDS)
        except subprocess.TimeoutExpired:
            stop_git(proc, posix)
            if not posix:
                # On Windows a thread of `communicate` still reads each pipe, and closing a pipe waits for that read, which lasts as long
                # as a helper of git holds the other end. The threads keep the pipes until the helper ends.
                proc.stdout = proc.stderr = None
            raise GitTimeout("git " + " ".join(args[:2]) + " ran longer than %d seconds" % MAX_GIT_SECONDS) from None
    p = subprocess.CompletedProcess(cmd, proc.returncode, out, err)
    if check and p.returncode != 0:
        raise RuntimeError("git " + " ".join(args[:2]) + " failed: " + " ".join((p.stderr or p.stdout).split())[:300])
    return p


def auth_env(remote):
    """The token goes to git as an environment-supplied header for github.com only, never on a command line or in .git/config."""
    tok = os.environ.get("GH_TOKEN", "")
    if not tok or not remote.startswith("https://github.com/"):
        return {}
    b64 = base64.b64encode(("x-access-token:" + tok).encode()).decode()
    return {"GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "http.https://github.com/.extraheader",
            "GIT_CONFIG_VALUE_0": "AUTHORIZATION: basic " + b64}


README = """# CI data

One JSON line per finished PR CI or Nightly Build run and attempt, in `runs/<YYYY-MM-DD>.jsonl` (by the day of the run's creation), written
by `.github/workflows/ci-record.yml` (#11106). Runs from before day files are in `runs/<YYYY-MM>.jsonl`, one file for the month (a month
file would pass GitHub's 100 MB file limit, #12232): those files are only read now. A month holds its month file, if it has one, and its
day files. Read it with `git fetch origin ci-data` and `git show origin/ci-data:runs/<file>`, or
`python .github/scripts/ci-record.py read --month <YYYY-MM>`, which prints every file of the month. Fields are described in
`.github/scripts/ci-record.py`. A line with `"truncated": true` had a name cut to its first characters, an over-long tag or an over-long
log line that ends in `[FAIL]` left unread, a failed job's log left unread or read only to its first bytes, or a list cut: its lists hold
the first entries of the full list (`failed` only when every failed job's log was read whole), and a list can be shorter than the cap of 2000 entries when the size limit
cut it. A line written when the day file or its share for fork runs was full holds only `kind`, `run_id`, `attempt`, `created_at`,
`truncated` and, for a fork run, `fork`. A record left out at a day file's hard size has no line until a later sweep writes it. A classes
line written when the sweep's time ran out inside its run's reads has `truncated` and counts the artifacts not read in
`skipped_artifacts`. A line with
`"logs": "partial"` has some failed job's log that expired, was not read, or was read only to its first bytes. This branch holds data
only and is written by CI alone.
"""


def write_readme(data_dir):
    """Write README.md when its bytes are not the current README. Returns False, and leaves it, when README.md is a link or not a
    regular file (it is then not staged)."""
    fp = os.path.join(data_dir, "README.md")
    if os.path.lexists(fp):
        if os.path.islink(fp) or not os.path.isfile(fp):
            print("README.md is not a regular file, left as it is")
            return False
        with open(fp, "rb") as f:
            if f.read() == README.encode("utf-8"):
                return True
    with open(fp, "wb") as f:
        f.write(README.encode("utf-8"))
    return True


def sync(data_dir, remote, window=None):
    """Make data_dir hold the tip of ci-data, or a new orphan branch holding only a README when the remote has none. Returns True when
    the remote had the branch. With a window (the UTC days a sweep covers, see window_names) the fetch leaves out file contents and the
    checkout holds README.md, the day files of the window and the month files of the window's months (a month file from before day
    files is still read while the window touches its month), and nothing else (#12235). The commit still builds on the fetched tip, so
    the files left out stay in the tree as they are."""
    env = auth_env(remote)
    if not os.path.isdir(os.path.join(data_dir, ".git")):
        os.makedirs(data_dir, exist_ok=True)
        git(data_dir, "init", "-q")
        git(data_dir, "symbolic-ref", "HEAD", "refs/heads/" + BRANCH)
        git(data_dir, "remote", "add", "origin", remote)
    # File contents are read and written as stored. The info folder is made here for the attributes and the sparse patterns.
    os.makedirs(os.path.join(data_dir, ".git", "info"), exist_ok=True)
    with open(os.path.join(data_dir, ".git", "info", "attributes"), "w", encoding="utf-8", newline="\n") as f:
        f.write("* -filter -ident -text -working-tree-encoding\n")
    have = git(data_dir, "ls-remote", "--exit-code", "--heads", "origin", BRANCH, check=False, env=env)
    if have.returncode == 0:
        if window is None:
            git(data_dir, "fetch", "-q", "--depth", "1", "origin", BRANCH, env=env)
            patterns = ["/*"]
        else:
            git(data_dir, "fetch", "-q", "--depth", "1", "--filter=blob:none", "origin", BRANCH, env=env)
            patterns = ["/%s" % p for p in ["README.md"] + ["runs/" + n for n in window_names(*window)]]
        # The patterns are not cone patterns. Without a window they select everything, so the checkout is full whatever an earlier
        # call in this folder set, and sparse checkout is then switched off (#12250).
        with open(os.path.join(data_dir, ".git", "info", "sparse-checkout"), "w", encoding="utf-8", newline="\n") as f:
            f.write("".join("%s\n" % p for p in patterns))
        git(data_dir, "config", "core.sparseCheckoutCone", "false")
        git(data_dir, "config", "core.sparseCheckout", "true")
        git(data_dir, "checkout", "-q", "-B", BRANCH, "FETCH_HEAD", env=env)
        if window is None:
            git(data_dir, "config", "core.sparseCheckout", "false")
        return True
    if have.returncode != 2:
        raise RuntimeError("git ls-remote failed: " + " ".join(have.stderr.split())[:300])
    if git(data_dir, "rev-parse", "-q", "--verify", "HEAD", check=False).returncode != 0:
        with open(os.path.join(data_dir, "README.md"), "w", encoding="utf-8", newline="\n") as f:
            f.write(README)
        git(data_dir, "add", "README.md")
        git(data_dir, "commit", "-q", "-m", "Start the ci-data branch (#11106)")
    return False


# The lock files a stopped git call can leave at the top of `.git`; every `*.lock` file under `.git/refs/` is one too (#12290).
GIT_LOCK_NAMES = ("index.lock", "shallow.lock", "HEAD.lock", "ORIG_HEAD.lock", "config.lock", "packed-refs.lock")


def remove_git_locks(data_dir):
    """Remove the lock files a stopped git call left in data_dir's `.git`: the GIT_LOCK_NAMES at its top and every `*.lock` file under
    `refs/` (links are not followed). Only a regular file is removed: a link or a folder with such a name stays (#12290)."""
    git_dir = os.path.join(data_dir, ".git")
    found = [os.path.join(git_dir, name) for name in GIT_LOCK_NAMES]
    refs = os.path.join(git_dir, "refs")
    if not os.path.islink(refs):
        for top, _dirs, files in os.walk(refs):
            found += [os.path.join(top, name) for name in files if name.endswith(".lock")]
    for path in found:
        if os.path.isfile(path) and not os.path.islink(path):
            try:
                os.remove(path)
            except FileNotFoundError:
                pass


def restart(data_dir, remote, window):
    """Make data_dir a clean checkout of the branch tip: remove the lock files a stopped git call left (remove_git_locks), drop every
    uncommitted change and every untracked file under runs/ (the day files of a try that stopped after writing its lines and before
    committing them) before and after the sync, so the checkout of a moved tip is not held up by them and the lines are written again
    (#12250). The sweep is the only git user of data_dir."""
    remove_git_locks(data_dir)
    if os.path.isdir(os.path.join(data_dir, ".git")) and git(data_dir, "rev-parse", "-q", "--verify", "HEAD", check=False).returncode == 0:
        git(data_dir, "reset", "-q", "--hard")
        git(data_dir, "clean", "-q", "-f", "-d", "--", "runs/")
    target = "HEAD"
    if not sync(data_dir, remote, window):
        # The remote has no branch: it never had one, or it was removed during the sweep. The checkout goes back to the first commit of
        # its history (a new branch's README commit, or the tip the sweep fetched), so the lines of a push that failed are written again
        # on it and the push creates the branch with them.
        target = git(data_dir, "rev-list", "--max-parents=0", "HEAD").stdout.split()[-1]
    git(data_dir, "reset", "-q", "--hard", target)
    git(data_dir, "clean", "-q", "-f", "-d", "--", "runs/")


def publish(data_dir, remote, recs, tries=PUSH_TRIES, before_push=None, window=None, resync=False, said=None):
    """Append recs, commit and push. A push that loses a race (another sweep pushed first) fetches the new tip (with the same window as
    the first fetch, see sync), appends again on top of it (skipping what the other sweep recorded) and pushes again. With `resync` the
    first try starts from the remote's tip too: an earlier publish of the sweep did not return, and its lines sit in a local commit
    that is dropped, or in files that were never committed, so they are appended and sent again (#12257, #12250: see `restart`). A
    `git` call that runs past MAX_GIT_SECONDS counts as a failed try, like a failed push, and so does a `restart` that fails (#12290).
    The sweep's deadline does not cut a publish: it runs after the reads stop, under the job's own timeout. `said` is passed to
    append_lines. The README is rewritten when its text is not the current one. Only the files the sweep wrote, and README.md, are
    staged. ci-data is the only ref touched. Returns the lines written."""
    env = auth_env(remote)
    allowed = None if window is None else window_names(*window)
    why, step = "", "push to %s" % BRANCH
    for attempt in range(tries):
        if attempt or resync:
            try:
                restart(data_dir, remote, window)
            except (RuntimeError, OSError) as e:
                # A reset that fails (a git call, or a lock file that cannot be removed) is a failed try, like a failed push. The final
                # error names the step that failed last, so a push is not blamed when none ran (#12290).
                step, why = "restart of the %s checkout" % BRANCH, " ".join(str(e).split())[:300]
                continue
        step = "push to %s" % BRANCH
        try:
            files = []
            written = append_lines(data_dir, recs, allowed, files, said)
            if written == 0:
                return 0
            git(data_dir, "add", "-f", "--", *files, *(["README.md"] if write_readme(data_dir) else []))
            ids = sorted(r["run_id"] for r in recs)
            git(data_dir, "commit", "-q", "-m", "Record %d runs (%d to %d)" % (written, ids[0], ids[-1]))
            if before_push:
                before_push(attempt)
            p = git(data_dir, "push", "-q", "origin", "HEAD:refs/heads/" + BRANCH, check=False, env=env)
        except GitTimeout as e:
            step, why = "publish to %s" % BRANCH, str(e)
            continue
        if p.returncode == 0:
            return written
        why = " ".join(p.stderr.split())[:300]
    # The tries can fail at different steps, so the count is of tries and the step is the last one's (#12319).
    raise RuntimeError("publish failed on all %d tries, the last at the %s: %s" % (tries, step, why))


def bound_record(rec, unread=False):
    """Keep a record's names to MAX_NAME_CHARS characters and each list to its first MAX_LIST_ENTRIES distinct cut entries. A sorted list
    is walked in order, an entry a cut made equal to an earlier one is dropped, and the walk stops at the entry after the last one kept.
    A list with a cut name is sorted again, so it stays in order. The record is marked "truncated": true when a cap applied or when
    `unread` says an over-long input was not read. A record under every cap comes back as it was. A null list stays null (#12249)."""
    cut, cuts = [unread], [0]

    def name(v):
        if isinstance(v, str) and len(v) > MAX_NAME_CHARS:
            cut[0] = True
            cuts[0] += 1
            return v[:MAX_NAME_CHARS]
        return v

    def bounded(items, fix, key):
        seen, out, over, before = set(), [], False, cuts[0]
        for item in items:
            item = fix(item)
            if key(item) not in seen:
                seen.add(key(item))
                out.append(item)
                if len(out) > MAX_LIST_ENTRIES:
                    out.pop()
                    over = True
                    break
        if over or len(out) < len(items):
            cut[0] = True
        if cuts[0] != before:
            out.sort(key=key)
        return out

    for key in ("workflow", "branch"):
        if key in rec:
            rec[key] = name(rec[key])
    for key in ("failed_jobs", "classes_ran"):
        if rec.get(key) is not None:
            rec[key] = bounded(rec[key], name, lambda n: n)
    if rec.get("failed") is not None:
        rec["failed"] = bounded(rec["failed"], lambda f: {"class": name(f["class"]), "method": name(f["method"])}, lambda f: (f["class"], f["method"]))
    if cut[0]:
        rec["truncated"] = True
    return rec


def is_fork(run, repo):
    """True when the run's head repository is not `repo` or is missing."""
    return not run.get("head_repository") or run["head_repository"].get("full_name") != repo


def fold_failed(kept, found):
    """Add the failed tests `found` ((class, method) pairs) to `kept`, which maps each test with its names cut to MAX_NAME_CHARS to the
    smallest test cut to it, and keep the MAX_LIST_ENTRIES + 1 whose smallest test comes first in sorted order: the entries bound_record
    keeps from the whole sorted list of tests, so the set stays bounded between logs. Returns True when a name was cut (#12257)."""
    cut = False
    for t in found:
        c = (t[0][:MAX_NAME_CHARS], t[1][:MAX_NAME_CHARS])
        cut = cut or c != t
        if c not in kept or t < kept[c]:
            kept[c] = t
    if len(kept) > MAX_LIST_ENTRIES + 1:
        for c, _t in sorted(kept.items(), key=lambda kv: kv[1])[MAX_LIST_ENTRIES + 1:]:
            del kept[c]
    return cut


def attempt_record(api, repo, run, attempt, latest, pr_cache):
    """One run attempt's line. `run` is the run's metadata for that attempt."""
    rid = run["id"]
    dropped, short, cut = [], False, False
    rec = {
        "run_id": rid, "attempt": attempt, "workflow": run.get("name"), "event": run.get("event"),
        "branch": run.get("head_branch"), "head_sha": run.get("head_sha"), "pr": None,
        "fork": is_fork(run, repo),
        "conclusion": run.get("conclusion"), "created_at": run["created_at"], "finished_at": run.get("updated_at"),
        "failed_jobs": [], "failed": [], "logs": "none",
    }
    prs = run.get("pull_requests") or []
    if prs:
        rec["pr"] = prs[0].get("number")
    elif run.get("event") == "pull_request":
        # The run's own pull_requests list is empty for these runs, so ask which pull request holds the head commit (once per commit).
        sha = run.get("head_sha")
        if sha not in pr_cache:
            found = api.json("repos/%s/commits/%s/pulls?per_page=10" % (repo, sha)) or []
            pr_cache[sha] = next((p["number"] for p in found if (p.get("head") or {}).get("sha") == sha), None)
        rec["pr"] = pr_cache[sha]
    if run.get("conclusion") != "success":
        jobs, page = [], 1
        while True:
            got = api.json("repos/%s/actions/runs/%d/attempts/%d/jobs?per_page=100&page=%d" % (repo, rid, attempt, page))
            if not got or not got.get("jobs"):
                break
            jobs += got["jobs"]
            if len(jobs) >= got.get("total_count", 0):
                break
            page += 1
        bad = sorted((j for j in jobs if j.get("conclusion") == "failure"), key=lambda j: (j["name"], j["id"]))
        rec["failed_jobs"] = sorted({j["name"] for j in bad})
        short = len(bad) > MAX_FAILED_LOGS_PER_RUN
        if bad:
            kept, expired, whole = {}, 0, 0
            # The logs of the first MAX_FAILED_LOGS_PER_RUN failed jobs are read, each to its first MAX_LOG_BYTES bytes, and the failed
            # tests stay bounded between logs (#12257).
            for j in bad[:MAX_FAILED_LOGS_PER_RUN]:
                text = api.raw("repos/%s/actions/jobs/%d/logs" % (repo, j["id"]), limit=MAX_LOG_BYTES)
                if text is None:
                    expired += 1
                    continue
                if len(text) > MAX_LOG_BYTES:
                    text = text[:text.rfind(b"\n", 0, MAX_LOG_BYTES) + 1]
                    short = True
                else:
                    whole += 1
                cut = fold_failed(kept, failed_tests_of_log(text.decode("utf-8", "replace"), dropped)) or cut
            rec["failed"] = [{"class": c, "method": m} for c, m in sorted(kept.values())]
            # `partial`: some failed job's log expired, was not read or was cut, so `failed` may lack tests that failed in it.
            rec["logs"] = "expired" if expired == len(bad) else "ok" if whole == len(bad) else "partial"
    return bound_record(rec, bool(dropped) or short or cut)


def classes_record(api, repo, run, ended=None):
    """The classes line of a run's latest attempt, or None when the budget cannot cover every download. Artifacts belong to a run
    and a re-run overwrites them, so only the latest attempt can be read. The first MAX_RESULT_ARTIFACTS_PER_RUN of them, in order of
    name and id, are downloaded (#12257). `skipped_artifacts` counts the unexpired result artifacts left unread for size (over
    MAX_ARTIFACT_BYTES, or XML over MAX_ZIP_XML_BYTES) or for that limit, those with a file over MAX_MEMBER_BYTES (the other files of
    such an artifact are read), those that cannot be read, and the artifacts not yet read when the sweep's time ends inside the run.
    That partial line is written only when the sweep's own deadline has passed (an OutOfBudget with `time_stop`: not the quota reserve,
    not a rate-limit answer and not one download that hit its per-call limit with time left to the sweep), after at least one download
    of the run, and the caller gave a list `ended` (the error is appended to it), which
    the caller does for the first run of a group, the run that had the time left to the pass. Its `classes_ran` lacks the classes of the
    unread artifacts, so the line has "truncated": true. In every other case OutOfBudget is raised and nothing is written for the run,
    so a later sweep reads it again (#12250). A download that hit its per-call limit raises CallTooLong, which cmd_record's
    record_classes answers by going on with the next run (#12290). The line of a fork run carries "fork": true."""
    attempt = int(run["run_attempt"])
    arts = api.json("repos/%s/actions/runs/%d/artifacts?per_page=100" % (repo, run["id"])) or {}
    named = [a for a in arts.get("artifacts", []) if XUNIT_ARTIFACT.match(a["name"]) and not a.get("expired")]
    fits = sorted((a for a in named if a.get("size_in_bytes", 0) <= MAX_ARTIFACT_BYTES), key=lambda a: (a["name"], a["id"]))
    want = fits[:MAX_RESULT_ARTIFACTS_PER_RUN]
    skipped = len(named) - len(want)
    if len(want) > api.left():
        return None
    classes, read, dropped, cut, partial = set(), False, [], False, False
    for i, a in enumerate(want):
        try:
            data = api.raw("repos/%s/actions/artifacts/%d/zip" % (repo, a["id"]))
        except OutOfBudget as e:
            if i == 0 or ended is None or not e.time_stop:
                raise
            # The sweep's time ends inside the first run of its group: what was read is the line, marked truncated, and the artifacts not
            # read are counted as skipped (#12250). The caller gets the reason in `ended`.
            skipped += len(want) - i
            partial = True
            ended.append(e)
            break
        member_over = []
        try:
            got = None if data is None else classes_of_artifact_zip(data, attempt, dropped, member_over)
        except ArtifactTooLarge:
            skipped += 1
            continue
        except Exception as e:
            # The try holds only the read of the zip: the API call above and its budget errors are outside it. An artifact that cannot
            # be read, whatever the error, is skipped and counted like one that is too large. The line names the error's type only.
            print("run %s: an artifact that cannot be read is skipped (%s)" % (run["id"], type(e).__name__))
            skipped += 1
            continue
        if member_over:
            # A file over MAX_MEMBER_BYTES is left unread, so the artifact counts once as skipped (#12250).
            skipped += 1
        if got is not None:
            classes |= got
            read = True
            # The set stays bounded between artifacts: names are cut and only the smallest MAX_LIST_ENTRIES + 1 are kept (#12257).
            if any(len(n) > MAX_NAME_CHARS for n in classes):
                classes = {n[:MAX_NAME_CHARS] for n in classes}
                cut = True
            if len(classes) > MAX_LIST_ENTRIES + 1:
                classes = set(heapq.nsmallest(MAX_LIST_ENTRIES + 1, classes))
    # [] is XML read with no passed or failed test in it (all skipped), null is no XML read at all.
    rec = {"kind": "classes", "run_id": run["id"], "attempt": attempt, "created_at": run["created_at"],
           "classes_ran": sorted(classes) if read else None, "skipped_artifacts": skipped}
    if is_fork(run, repo):
        rec["fork"] = True
    return bound_record(rec, bool(dropped) or cut or partial)


def _stamp(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def _runs_in_range(api, repo, wf, lo, hi, out):
    """Add to `out` the completed runs of `wf` created from `lo` to `hi` (both datetimes, both ends included). The runs endpoint answers
    at most MAX_QUERY_RESULTS results for a filtered query (later pages are empty), so a range whose total_count is over that is split
    in halves until each is under it (#11106). A range of one second is read as far as the endpoint goes."""
    base = "repos/%s/actions/workflows/%s/runs?status=completed&created=%s..%s&per_page=100" % (repo, wf, _stamp(lo), _stamp(hi))
    page, seen = 1, 0
    while True:
        got = api.json("%s&page=%d" % (base, page)) or {}
        if page == 1 and got.get("total_count", 0) > MAX_QUERY_RESULTS and hi > lo:
            mid = lo + (hi - lo) // 2
            _runs_in_range(api, repo, wf, lo, mid, out)
            _runs_in_range(api, repo, wf, mid + timedelta(seconds=1), hi, out)
            return
        runs = got.get("workflow_runs", [])
        out += [r for r in runs if r.get("event") not in SKIP_EVENTS]
        seen += len(runs)
        if len(runs) < 100 or seen >= got.get("total_count", 0):
            return
        page += 1


def list_runs(api, repo, first_day, last_day):
    """Every completed run of the recorded workflows created from the UTC day `first_day` to `last_day` (dates), the scheduled
    re-dispatches left out. One query per day and workflow, so a window of several busy days does not hit the endpoint's cap (#11106)."""
    out = []
    for wf in WORKFLOWS:
        day = first_day
        while day <= last_day:
            lo = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
            _runs_in_range(api, repo, wf, lo, lo + timedelta(days=1, seconds=-1), out)
            day += timedelta(days=1)
    return out


def candidates(runs, have, repo=None):
    """Every attempt of `runs` the branch lacks, as (run, attempt, latest attempt): the runs of `repo` itself first and then the runs of
    forks, each group oldest first, so a sweep that stops early has recorded the repository's own runs first (#12250). With no `repo`
    every run is one group."""
    out = []
    for run in runs:
        latest = int(run["run_attempt"])
        for a in range(1, latest + 1):
            if ("run", run["id"], a) not in have:
                out.append((run, a, latest))
    out.sort(key=lambda t: (repo is not None and is_fork(t[0], repo), t[0]["created_at"], t[0]["id"], t[1]))
    return out


def classes_order(runs, repo):
    """`runs` for the classes pass: the runs of `repo` itself first and then the runs of forks, each group newest first (#12250)."""
    newest = sorted(runs, key=lambda r: (r["created_at"], r["id"]), reverse=True)
    return sorted(newest, key=lambda r: is_fork(r, repo))


def warn_left(what, run_id):
    """A workflow warning for a run left for a later sweep because a call ran past its limit, so a run left again and again shows in the
    job summary (#12319). The line holds fixed text and the run's number: nothing from the run's own text reaches the command."""
    print("::warning::CI record: %s of run %d is left for a later sweep, a call ran past its limit" % (what, int(run_id)))


def cmd_record(args):
    clock = time.monotonic
    api = Api(args.budget, clock() + MAX_SWEEP_SECONDS, clock)
    remote = args.remote or "https://github.com/%s.git" % args.repo
    today = datetime.now(timezone.utc).date()
    first_day = today - timedelta(days=args.days)
    # The files read and checked out are those of the days the sweep lists (a run is recorded under its UTC creation day) and the month
    # files of their months.
    window = (first_day, today)
    exists = sync(args.data_dir, remote, window)
    have = recorded_keys(args.data_dir, *window)
    since = first_day.strftime("%Y-%m-%d")
    recs, pr_cache = [], {}
    failed, sent, wrote, resync, said = None, 0, 0, False, set()

    def record_attempts(group):
        for run, attempt, latest in group:
            rid = run["id"]
            try:
                if attempt != latest:
                    # An earlier attempt's own metadata (the list holds only the latest). Its record is filed under the creation day the
                    # listing gave for the run, so a later sweep that lists the run finds the record in the file it reads (#12250).
                    listed_at = run["created_at"]
                    run = api.json("repos/%s/actions/runs/%d/attempts/%d" % (args.repo, run["id"], attempt))
                    if run is None or run.get("status") != "completed":
                        continue
                    run["created_at"] = listed_at
                recs.append(attempt_record(api, args.repo, run, attempt, latest, pr_cache))
            except CallTooLong as e:
                # A call ran past its own limit with time left to the sweep: this attempt gets no record now, a later sweep reads it
                # again, and the sweep goes on with the next one (#12290).
                print("leaving attempt %d of run %s for a later sweep: %s" % (attempt, rid, e))
                warn_left("attempt %d" % attempt, rid)

    def record_classes(group):
        # A run is not skipped for its age: most artifacts expire after 7 days, but `darling-pg-failure-N` sets no retention-days, so an
        # older run can still hold one. classes_record skips each artifact by its own `expired` flag, and a run whose artifacts have all
        # expired costs one list call. Only the first run read through gets a list for a stop inside its reads, and a run left for a call
        # that ran past its own limit is not read through: it gets no line now, a later sweep reads it again, and the next run is the
        # first (#12250, #12290).
        first = True
        for run in group:
            if run.get("conclusion") not in ("success", "failure"):
                continue
            if ("classes", run["id"], int(run["run_attempt"])) in have:
                continue
            ended = [] if first else None
            try:
                rec = classes_record(api, args.repo, run, ended)
            except CallTooLong as e:
                print("leaving the classes of run %s for a later sweep: %s" % (run["id"], e))
                warn_left("the classes", run["id"])
                continue
            first = False
            if rec is not None:
                recs.append(rec)
            if ended:
                raise ended[0]

    try:
        runs = list_runs(api, args.repo, first_day, today)
        todo = candidates(runs, have, args.repo)
        print("branch %s, %d runs and attempts to record since %s" % ("exists" if exists else "is new", len(todo), since))
        # The repository's own runs go through both passes before the runs of forks: their attempt records, the first publish, their
        # classes lines, then the fork runs' attempt records and classes lines, then the last publish (#12250).
        classes = classes_order(runs, args.repo)
        record_attempts([t for t in todo if not is_fork(t[0], args.repo)])
        if recs and not args.dry_run:
            # The attempt records land before the slower classes pass (#12257). A publish that fails leaves `sent` alone and its lines in a
            # local commit, so the last publish starts from the remote's tip and sends them with the rest.
            resync = True
            wrote += publish(args.data_dir, remote, recs, window=window, said=said)
            resync = False
            sent = len(recs)
        record_classes([r for r in classes if not is_fork(r, args.repo)])
        record_attempts([t for t in todo if is_fork(t[0], args.repo)])
        record_classes([r for r in classes if is_fork(r, args.repo)])
    except OutOfBudget as e:
        print("stopping early: %s" % e)
    except RuntimeError as e:
        # A call that keeps failing still publishes the records read before it, so the API calls they cost are not lost and the
        # next sweep starts after them (#11106: one unreadable log threw away a whole sweep). The job still fails, to be seen.
        failed = e
        print("stopping early: %s" % e)
    print("%d records, %d API calls" % (len(recs), api.calls))
    if args.dry_run:
        for r in recs[:12]:
            print(json.dumps(r, separators=(",", ":"))[:300])
        return 1 if failed else 0
    if recs[sent:]:
        wrote += publish(args.data_dir, remote, recs[sent:], window=window, resync=resync, said=said)
    if recs:
        print("wrote %d lines" % wrote)
    return 1 if failed else 0


def month_paths(names, month):
    """The paths of `names` that hold `month`: runs/<month>.jsonl first when the branch has it, then every runs/<month>-<DD>.jsonl in
    name order (#12232)."""
    pat = re.compile(r"runs/%s(-[0-9]{2})?\.jsonl" % re.escape(month))
    hits = [n for n in names if pat.fullmatch(n)]
    return sorted(hits, key=lambda n: (n != "runs/%s.jsonl" % month, n))


def cmd_read(args):
    month = args.month or datetime.now(timezone.utc).strftime("%Y-%m")
    if not _MONTH.fullmatch(month):
        print("--month is YYYY-MM", file=sys.stderr)
        return 2
    if args.remote.startswith("-"):
        print("--remote is the name of a remote", file=sys.stderr)
        return 2
    try:
        return read_month(args, month)
    except GitTimeout as e:
        print(str(e), file=sys.stderr)
        return 1


def read_month(args, month):
    """The body of cmd_read. Each `git` call takes MAX_GIT_SECONDS, like the calls of a sweep (#12250)."""
    env = auth_env(args.remote)
    ref = "refs/remotes/%s/%s" % (args.remote, BRANCH)

    def run_git(*argv, **kw):
        try:
            return subprocess.run(["git", *argv], timeout=MAX_GIT_SECONDS, **kw)
        except subprocess.TimeoutExpired:
            raise GitTimeout("git %s ran longer than %d seconds" % (" ".join(argv[:2]), MAX_GIT_SECONDS)) from None

    run_git("fetch", "-q", args.remote, BRANCH + ":" + ref, check=True, env={**os.environ, **env})
    ls = run_git("ls-tree", "--full-tree", ref, "runs/", capture_output=True, text=True, encoding="utf-8")
    if ls.returncode != 0:
        print("git ls-tree %s failed: %s" % (ref, ls.stderr.strip()[:200]), file=sys.stderr)
        return 1
    # Each line is `<mode> <type> <object>\t<path>`: a regular file is type blob with mode 100644, or 100755 with the executable bit.
    entries = [line.partition("\t") for line in ls.stdout.splitlines()]
    files = [path for info, _, path in entries if info.split()[:2] in (["100644", "blob"], ["100755", "blob"])]
    paths = month_paths(files, month)
    if not paths:
        print("no runs/%s.jsonl and no day file of that month on %s" % (month, ref), file=sys.stderr)
        return 1
    for path in paths:
        p = run_git("show", "%s:%s" % (ref, path), capture_output=True, text=True, encoding="utf-8")
        if p.returncode != 0:
            print("git show %s:%s failed: %s" % (ref, path, p.stderr.strip()[:200]), file=sys.stderr)
            return 1
        sys.stdout.write(p.stdout)
    return 0


def main(argv):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("record")
    r.add_argument("--repo", required=True)
    r.add_argument("--days", type=int, default=2)
    r.add_argument("--budget", type=int, default=500)
    r.add_argument("--data-dir", default="ci-data-checkout")
    r.add_argument("--remote", default="")
    r.add_argument("--dry-run", action="store_true")
    r.set_defaults(fn=cmd_record)
    d = sub.add_parser("read")
    d.add_argument("--month", default="")
    d.add_argument("--remote", default="origin", help="the name of a remote of this clone")
    d.set_defaults(fn=cmd_read)
    args = ap.parse_args(argv)
    if args.cmd == "record" and not re.fullmatch(r"[\w.-]+/[\w.-]+", args.repo):
        ap.error("--repo is not OWNER/NAME")
    if args.cmd == "record" and not 1 <= args.days <= 14:
        ap.error("--days is 1 to 14")
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
