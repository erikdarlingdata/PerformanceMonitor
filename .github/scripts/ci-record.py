#!/usr/bin/env python3
"""Record each finished PR CI and Nightly Build run's test results on the `ci-data` branch (#11106).

Anyone who wants the history of which tests failed, and which classes ran, used to read it through the API: list the runs, list each
failed run's jobs, read each failed job's log. Measuring which tests catch real defects (#11104) took about 7,500 calls that way and ran
the account's 5,000 an hour allowance out twice. This script reads each run once, inside CI, and appends one JSON line per run and
attempt to `runs/<YYYY-MM>.jsonl` on an orphan branch, so a reader gets the whole history with `git fetch` and makes no API call.

  python -I .github/scripts/ci-record.py record --repo OWNER/NAME [--days 2] [--budget 500] [--dry-run]
  python -I .github/scripts/ci-record.py read [--month YYYY-MM] [--remote origin]     # prints the month's lines (git fetch + git show)

`record` is a sweep, not an event handler: it lists the completed runs of the last --days days, skips every run and attempt already on
the branch, reads the rest oldest first, and publishes one commit. Nothing from the triggering event is read, so it does not matter
which event started it, and two sweeps that overlap record each run once (the key is run id plus attempt, checked again after every
push race). A sweep stops reading at --budget API calls, or when the token's hourly quota is nearly gone (see Api.check_reserve), and
publishes what it has, and the next sweep starts at the oldest run left.

A line holds: run_id, attempt, workflow, event, branch, head_sha, pr (the pull request number, or null), fork, conclusion, created_at,
finished_at, failed_jobs (the names of the jobs that ended in failure), failed (each failed test's class and method, from the `[FAIL]`
lines of those jobs' logs) and logs ("ok", "expired", or "none" when no job failed).

Reading a run's xunit XML costs one list call and up to 16 downloads, so it is a second pass that runs only on the calls left after
every run is recorded, newest runs first (the artifacts expire after 7 days). Its result is a separate line for the same run and attempt,
`{"kind":"classes","run_id":..,"attempt":..,"created_at":..,"classes_ran":[..]}`: the distinct classes whose tests passed or failed in the
run's xunit XML, or null when the run uploaded none that can still be read. A reader joins it to the run's line on run_id and attempt.
A run line has no "kind". A run whose classes line is missing was not reached yet, or its artifacts expired first.

What it reads is data and never code: the run's metadata, its jobs, the failed jobs' log text (matched with a regex) and the xunit XML
inside the run's result artifacts (matched with a regex, size-capped, never handed to an XML parser, and never extracted to disk).
It writes only to `ci-data`. The caller checks out no pull request code."""
import argparse
import base64
import io
import json
import os
import re
import subprocess
import sys
import time
import zipfile
from datetime import datetime, timedelta, timezone

BRANCH = "ci-data"
# The workflows recorded, by file. A run of the `schedule` event only re-dispatches the real run, so it holds no results.
WORKFLOWS = ("pr.yml", "nightly.yml")
SKIP_EVENTS = ("schedule",)
# The artifacts that hold xunit XML: PR CI's per-leg results and Nightly's Lite timing files. A pull request controls what is inside
# them, so the size is capped before a download and again while reading.
XUNIT_ARTIFACT = re.compile(r"^(?:ci-test-results-\d+|lite-tests-timing-nightly-\d+)$")
MAX_ARTIFACT_BYTES = 25 * 1024 * 1024
MAX_MEMBER_BYTES = 60 * 1024 * 1024
# The artifacts expire after 7 days (retention-days in pr.yml and nightly.yml), so the classes pass looks no further back than this.
ARTIFACT_DAYS = 6
PUSH_TRIES = 5
# The sweep reads the rate limit before its first call and then every RATE_CHECK_EVERY calls, and stops when the REST calls left are under
# max(RATE_RESERVE_MIN, limit // RATE_RESERVE_DIVISOR): the rest of the quota belongs to the other workflows (#11106).
RATE_CHECK_EVERY = 25
RATE_RESERVE_MIN = 200
RATE_RESERVE_DIVISOR = 5

_ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
# A job log line is `<UTC time stamp> <text>`, and the shard scripts add a `[darling 6-main] ` tag in front of the runner's own line. That
# line is 4 spaces, the test's display name and `[FAIL]`. Its output and stack trace are indented 6, so a `[FAIL]` a test prints itself
# is not a result line (see ci-select.py _FAIL_LINE).
_LOG_STAMP = re.compile(r"^\S+Z (?:\[[^\]]+\] )?")
_FAIL_LINE = re.compile(r"^ {4}(?P<name>\S.*?)\s+\[FAIL\]\s*$")
_TEST_TAG = re.compile(r"<test\s[^>]*>")
_ATTR_RESULT = re.compile(r'\sresult="([^"]*)"')
_ATTR_TYPE = re.compile(r'\stype="([^"]*)"')


class OutOfBudget(Exception):
    """The sweep's API call budget is spent, or the API's rate limit answered."""


def split_test_name(raw):
    """(class, method) of a runner display name `Ns.Class.Method` or `Ns.Class.Method(arg, arg)` (a theory case's arguments are left
    off, and may hold dots). A name with no dot has no class."""
    name = raw.split("(", 1)[0].strip()
    cls, dot, method = name.rpartition(".")
    return (cls, method) if dot else ("", name)


def failed_tests_of_log(text):
    """The failed tests of one job's log, as a sorted list of (class, method)."""
    out = set()
    for line in text.splitlines():
        line = _LOG_STAMP.sub("", _ANSI.sub("", line).lstrip("﻿"), count=1)
        m = _FAIL_LINE.match(line)
        if m:
            out.add(split_test_name(m.group("name")))
    return sorted(out)


def classes_of_xunit(text):
    """The classes with a test that passed or failed in one xunit XML file's text (a skipped or not-run test did not run)."""
    out = set()
    for tag in _TEST_TAG.findall(text):
        r = _ATTR_RESULT.search(tag)
        t = _ATTR_TYPE.search(tag)
        if r and t and r.group(1) in ("Pass", "Fail") and t.group(1):
            out.add(t.group(1))
    return out


def classes_of_artifact_zip(data):
    """The classes whose tests ran, from the XML files inside one result artifact's zip bytes (timing files: `*timing*.xml`)."""
    out = set()
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        for info in z.infolist():
            base = info.filename.rsplit("/", 1)[-1]
            if "timing" not in base or not base.endswith(".xml") or info.file_size > MAX_MEMBER_BYTES:
                continue
            with z.open(info) as f:
                out |= classes_of_xunit(f.read(MAX_MEMBER_BYTES + 1).decode("utf-8", "replace"))
    return out


class Api:
    """`gh api` with a call budget. A 404 or 410 (an expired log or artifact) answers None."""

    def __init__(self, budget):
        self.budget = budget
        self.calls = 0

    def left(self):
        return self.budget - self.calls

    def check_reserve(self):
        """Raise OutOfBudget when the token's hourly quota is nearly gone. In Actions every workflow in the repository shares the
        GITHUB_TOKEN's 1,000 REST calls an hour, and a sweep may spend --budget of them, so two or three busy merges in an hour could
        leave the other workflows' `gh` calls with none (#11106). `gh api rate_limit` costs nothing against the quota and does not
        count toward self.calls. A read that fails changes nothing: the sweep carries on with its own budget."""
        p = subprocess.run(["gh", "api", "rate_limit"], capture_output=True)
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

    def raw(self, path):
        if self.calls >= self.budget:
            raise OutOfBudget("the call budget is spent")
        if self.calls % RATE_CHECK_EVERY == 0:
            self.check_reserve()
        self.calls += 1
        for attempt in range(3):
            p = subprocess.run(["gh", "api", path], capture_output=True)
            if p.returncode == 0:
                return p.stdout
            err = p.stderr.decode("utf-8", "replace")
            if "rate limit" in err.lower():
                raise OutOfBudget("GitHub's rate limit answered")
            if "404" in err or "410" in err or "Not Found" in err or "expired" in err.lower():
                return None
            time.sleep(2 * (attempt + 1))
        raise RuntimeError("gh api failed for " + path.split("?")[0] + ": " + err.strip()[:200])

    def json(self, path):
        data = self.raw(path)
        return None if data is None else json.loads(data)


def run_key(rec):
    return (rec.get("kind", "run"), int(rec["run_id"]), int(rec["attempt"]))


def month_files(data_dir):
    d = os.path.join(data_dir, "runs")
    return sorted(os.path.join(d, f) for f in os.listdir(d)) if os.path.isdir(d) else []


def recorded_keys(data_dir):
    keys = set()
    for fp in month_files(data_dir):
        with open(fp, encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    keys.add(run_key(json.loads(line)))
    return keys


def append_lines(data_dir, recs):
    """Append the records the branch lacks to their months' files. Returns how many were written."""
    have = recorded_keys(data_dir)
    n = 0
    for rec in recs:
        if run_key(rec) in have:
            continue
        have.add(run_key(rec))
        fp = os.path.join(data_dir, "runs", rec["created_at"][:7] + ".jsonl")
        os.makedirs(os.path.dirname(fp), exist_ok=True)
        with open(fp, "a", encoding="utf-8", newline="\n") as f:
            f.write(json.dumps(rec, separators=(",", ":")) + "\n")
        n += 1
    return n


def git(data_dir, *args, check=True, env=None):
    e = dict(os.environ)
    e.update(env or {})
    p = subprocess.run(["git", "-C", data_dir, "-c", "user.name=github-actions[bot]",
                        "-c", "user.email=41898282+github-actions[bot]@users.noreply.github.com", *args],
                       capture_output=True, text=True, encoding="utf-8", errors="replace", env=e)
    if check and p.returncode != 0:
        raise RuntimeError("git " + " ".join(args[:2]) + " failed: " + (p.stderr or p.stdout).strip()[:300])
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

One JSON line per finished PR CI or Nightly Build run and attempt, in `runs/<YYYY-MM>.jsonl` (by the run's creation month), written by
`.github/workflows/ci-record.yml` (#11106). Read it with `git fetch origin ci-data` and `git show origin/ci-data:runs/<YYYY-MM>.jsonl`, or
`python .github/scripts/ci-record.py read --month <YYYY-MM>`. Fields are described in `.github/scripts/ci-record.py`. This branch holds
data only and is written by CI alone.
"""


def sync(data_dir, remote):
    """Make data_dir hold the tip of ci-data, or a new orphan branch holding only a README when the remote has none. Returns True when
    the remote had the branch."""
    env = auth_env(remote)
    if not os.path.isdir(os.path.join(data_dir, ".git")):
        os.makedirs(data_dir, exist_ok=True)
        git(data_dir, "init", "-q")
        git(data_dir, "symbolic-ref", "HEAD", "refs/heads/" + BRANCH)
        git(data_dir, "remote", "add", "origin", remote)
    have = git(data_dir, "ls-remote", "--exit-code", "--heads", "origin", BRANCH, check=False, env=env)
    if have.returncode == 0:
        git(data_dir, "fetch", "-q", "--depth", "1", "origin", BRANCH, env=env)
        git(data_dir, "checkout", "-q", "-B", BRANCH, "FETCH_HEAD")
        return True
    if have.returncode != 2:
        raise RuntimeError("git ls-remote failed: " + have.stderr.strip()[:300])
    if git(data_dir, "rev-parse", "-q", "--verify", "HEAD", check=False).returncode != 0:
        with open(os.path.join(data_dir, "README.md"), "w", encoding="utf-8", newline="\n") as f:
            f.write(README)
        git(data_dir, "add", "README.md")
        git(data_dir, "commit", "-q", "-m", "Start the ci-data branch (#11106)")
    return False


def publish(data_dir, remote, recs, tries=PUSH_TRIES, before_push=None):
    """Append recs, commit and push. A push that loses a race (another sweep pushed first) fetches the new tip, appends again on top of
    it (skipping what the other sweep recorded) and pushes again. ci-data is the only ref touched. Returns the lines written."""
    env = auth_env(remote)
    for attempt in range(tries):
        if attempt:
            sync(data_dir, remote)
        written = append_lines(data_dir, recs)
        if written == 0:
            return 0
        git(data_dir, "add", "runs")
        ids = sorted(r["run_id"] for r in recs)
        git(data_dir, "commit", "-q", "-m", "Record %d runs (%d to %d)" % (written, ids[0], ids[-1]))
        if before_push:
            before_push(attempt)
        p = git(data_dir, "push", "-q", "origin", "HEAD:refs/heads/" + BRANCH, check=False, env=env)
        if p.returncode == 0:
            return written
    raise RuntimeError("push to %s failed %d times: %s" % (BRANCH, tries, p.stderr.strip()[:300]))


def attempt_record(api, repo, run, attempt, latest, pr_cache):
    """One run attempt's line. `run` is the run's metadata for that attempt."""
    rid = run["id"]
    rec = {
        "run_id": rid, "attempt": attempt, "workflow": run.get("name"), "event": run.get("event"),
        "branch": run.get("head_branch"), "head_sha": run.get("head_sha"), "pr": None,
        "fork": bool(run.get("head_repository")) and run["head_repository"].get("full_name") != repo,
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
        bad = [j for j in jobs if j.get("conclusion") == "failure"]
        rec["failed_jobs"] = sorted({j["name"] for j in bad})
        if bad:
            tests, expired = set(), False
            for j in bad:
                text = api.raw("repos/%s/actions/jobs/%d/logs" % (repo, j["id"]))
                if text is None:
                    expired = True
                else:
                    tests |= set(failed_tests_of_log(text.decode("utf-8", "replace")))
            rec["failed"] = [{"class": c, "method": m} for c, m in sorted(tests)]
            rec["logs"] = "expired" if expired and not tests else "ok"
    return rec


def classes_record(api, repo, run):
    """The classes line of a run's latest attempt, or None when the budget cannot cover every download. Artifacts belong to a run
    and a re-run overwrites them, so only the latest attempt can be read."""
    arts = api.json("repos/%s/actions/runs/%d/artifacts?per_page=100" % (repo, run["id"])) or {}
    want = [a for a in arts.get("artifacts", []) if XUNIT_ARTIFACT.match(a["name"]) and not a.get("expired")
            and a.get("size_in_bytes", 0) <= MAX_ARTIFACT_BYTES]
    if len(want) > api.left():
        return None
    classes = set()
    for a in want:
        data = api.raw("repos/%s/actions/artifacts/%d/zip" % (repo, a["id"]))
        if data is not None:
            classes |= classes_of_artifact_zip(data)
    return {"kind": "classes", "run_id": run["id"], "attempt": int(run["run_attempt"]), "created_at": run["created_at"],
            "classes_ran": sorted(classes) if classes else None}


def list_runs(api, repo, since):
    """Every completed run of the recorded workflows created since `since` (a date), the scheduled re-dispatches left out."""
    out = []
    for wf in WORKFLOWS:
        page = 1
        while True:
            got = api.json("repos/%s/actions/workflows/%s/runs?status=completed&created=%%3E%%3D%s&per_page=100&page=%d"
                           % (repo, wf, since, page))
            runs = (got or {}).get("workflow_runs", [])
            out += [r for r in runs if r.get("event") not in SKIP_EVENTS]
            if len(runs) < 100:
                break
            page += 1
    return out


def candidates(runs, have):
    """Every attempt of `runs` the branch lacks, oldest first, as (run, attempt, latest attempt)."""
    out = []
    for run in runs:
        latest = int(run["run_attempt"])
        for a in range(1, latest + 1):
            if ("run", run["id"], a) not in have:
                out.append((run, a, latest))
    out.sort(key=lambda t: (t[0]["created_at"], t[0]["id"], t[1]))
    return out


def cmd_record(args):
    api = Api(args.budget)
    remote = args.remote or "https://github.com/%s.git" % args.repo
    exists = sync(args.data_dir, remote)
    have = recorded_keys(args.data_dir)
    since = (datetime.now(timezone.utc) - timedelta(days=args.days)).strftime("%Y-%m-%d")
    recs, pr_cache = [], {}
    try:
        runs = list_runs(api, args.repo, since)
        todo = candidates(runs, have)
        print("branch %s, %d runs and attempts to record since %s" % ("exists" if exists else "is new", len(todo), since))
        for run, attempt, latest in todo:
            if attempt != latest:
                # An earlier attempt's own metadata (the list holds only the latest).
                run = api.json("repos/%s/actions/runs/%d/attempts/%d" % (args.repo, run["id"], attempt))
                if run is None or run.get("status") != "completed":
                    continue
            recs.append(attempt_record(api, args.repo, run, attempt, latest, pr_cache))
        # The classes pass: what is left of the budget, newest runs first.
        cutoff = (datetime.now(timezone.utc) - timedelta(days=ARTIFACT_DAYS)).strftime("%Y-%m-%dT%H:%M:%SZ")
        for run in sorted(runs, key=lambda r: (r["created_at"], r["id"]), reverse=True):
            if run["created_at"] < cutoff or run.get("conclusion") not in ("success", "failure"):
                continue
            if ("classes", run["id"], int(run["run_attempt"])) in have:
                continue
            rec = classes_record(api, args.repo, run)
            if rec is not None:
                recs.append(rec)
    except OutOfBudget as e:
        print("stopping early: %s" % e)
    print("%d records, %d API calls" % (len(recs), api.calls))
    if args.dry_run:
        for r in recs[:12]:
            print(json.dumps(r, separators=(",", ":"))[:300])
        return 0
    if recs:
        print("wrote %d lines" % publish(args.data_dir, remote, recs))
    return 0


def cmd_read(args):
    month = args.month or datetime.now(timezone.utc).strftime("%Y-%m")
    env = auth_env(args.remote)
    subprocess.run(["git", "fetch", "-q", args.remote, BRANCH + ":refs/remotes/%s/%s" % (args.remote, BRANCH)], check=True, env={**os.environ, **env})
    p = subprocess.run(["git", "show", "%s/%s:runs/%s.jsonl" % (args.remote, BRANCH, month)], capture_output=True, text=True, encoding="utf-8")
    if p.returncode != 0:
        print("no runs/%s.jsonl on %s/%s" % (month, args.remote, BRANCH), file=sys.stderr)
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
    d.add_argument("--remote", default="origin")
    d.set_defaults(fn=cmd_read)
    args = ap.parse_args(argv)
    if args.cmd == "record" and not re.fullmatch(r"[\w.-]+/[\w.-]+", args.repo):
        ap.error("--repo is not OWNER/NAME")
    if args.cmd == "record" and not 1 <= args.days <= 14:
        ap.error("--days is 1 to 14")
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
