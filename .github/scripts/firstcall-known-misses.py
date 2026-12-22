#!/usr/bin/env python3
"""Fail a first-call budget job on any miss that is not on the known-misses list (#11715).

The three nightly first-call jobs (lite-first-call-budget, darling-first-call-budget, darling-first-call-budget-viewer) each write a
JSON report of one row per timed read. A row misses when it is over the 2 s bar (or crashed or timed out) the first time AND again on the harness's one re-time (a single row can spike on a
shared runner, a slow read misses both times). This script reads that report
and .github/firstcall-known-misses.json, which names for each known miss the job, the tool (or the exact row label) and either the open issue
that tracks it or, for a slow read the owner accepted for good, an `accepted` reason (#11985), and:

  - fails (exit 1, one ::error line per row) on a miss no entry with an OPEN issue (or an `accepted` reason) covers, when the miss is also over the 6 s fail line
    (--fail-ms) on both timings, or crashed, timed out or errored. The 2 s line is the products' slow-read log line, which flags what to
    look at, not a requirement every read must meet (Erik, 12-16). A read between 2 and 6 s gets a ::notice and does not fail the job:
    work on reads already under 6 s has diminishing returns (Erik, 12-15);
  - prints a ::notice, and does not fail, for an entry whose row no longer misses ("remove it from the list") and for an entry whose
    issue is closed ("remove it, or the row fails the job");
  - counts an issue as open when GitHub does not answer (a ::warning), so a GitHub outage never fails the job.

An entry covers a row when the entry's `tool` is the row's Tool (every label of the tool: the 24 h and 7 d forms and the web page rows
that call it) or the entry's `label` is the row's Label. Run: python firstcall-known-misses.py --job <job> --report <report.json>
"""
import argparse
import json
import os
import shutil
import subprocess
import sys

DEFAULT_LIST = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "firstcall-known-misses.json")


def fail(message):
    print(f"::error title=First-call known misses::{message}")
    sys.exit(1)


def load_entries(path, job):
    """The entries of one job. A malformed list is a defect in the list, so it stops the job."""
    try:
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
    except (OSError, ValueError) as ex:
        fail(f"cannot read the known-misses list {path}: {ex}")
    entries = []
    for i, e in enumerate(data.get("entries", [])):
        if not isinstance(e, dict) or not e.get("job") or not e.get("note") or bool(e.get("tool")) == bool(e.get("label")):
            fail(f"entry {i} of {path} needs job, note, and exactly one of tool or label")
        # An entry names an open issue (`issue`, a number) or is accepted for good (`accepted`, the reason), never both and never neither (#11985).
        has_issue, has_accepted = "issue" in e, "accepted" in e
        if has_issue == has_accepted or (has_issue and not isinstance(e["issue"], int)) \
                or (has_accepted and not (isinstance(e["accepted"], str) and e["accepted"].strip())):
            fail(f"entry {i} of {path} needs exactly one of issue (a number) or accepted (the reason, a non-empty string)")
        if e["job"] == job:
            entries.append(e)
    return entries


def missed_once(row, budget_ms):
    """The Lite harness's own rule for one timing: not a live row, and over the bar, timed out, crashed or errored."""
    ms = row.get("ms", row.get("Ms"))
    return not row.get("Live") and ((ms or 0) > budget_ms or row.get("Status") in ("timeout", "crashed") or row.get("Error") is not None)


def broke(status, error):
    """A timing that did not answer: crashed, timed out, threw, or carried an error. It fails at any time, under the fail line too."""
    return status in ("timeout", "crashed", "exception") or error is not None


def normalize(row, budget_ms, fail_ms):
    """A row as (label, tool, ms, status, miss, retry_ms, fails). The Darling reports carry `miss`, `Label` and `ms`, and `retry_ms` and
    `retry_status` when the harness re-timed the row (#11715): `miss` is already the verdict of both times. The Lite report carries none of
    them (Tool, Ms, and a nested Retry row when it re-timed the row), so its miss is the harness's own rule on the first time and, when there
    is one, on the re-time too. `fails` is a miss that is also over the fail line, or broke, on the first time and on the re-time."""
    tool = row.get("Tool")
    label = row.get("Label") or tool
    ms = row.get("ms", row.get("Ms"))
    retry = row.get("Retry")
    retry_ms = row.get("retry_ms", retry.get("Ms") if isinstance(retry, dict) else None)
    if "miss" in row:
        miss = bool(row["miss"])
    else:
        miss = missed_once(row, budget_ms) and (not isinstance(retry, dict) or missed_once(retry, budget_ms))
    retry_status = row.get("retry_status", retry.get("Status") if isinstance(retry, dict) else None)
    retry_error = retry.get("Error") if isinstance(retry, dict) else None
    first_fails = broke(row.get("Status"), row.get("Error")) or (ms or 0) > fail_ms
    retimed = retry_ms is not None or retry_status is not None
    retry_fails = broke(retry_status, retry_error) or (retry_ms or 0) > fail_ms
    fails = miss and first_fails and (not retimed or retry_fails)
    return label, tool, ms, row.get("Status"), miss, retry_ms, fails


def issue_is_open(repo, number):
    """True unless GitHub says the issue is closed. An error counts as open (never fail the job because GitHub did not answer)."""
    try:
        done = subprocess.run([shutil.which("gh") or "gh", "api", f"repos/{repo}/issues/{number}", "--jq", ".state"],
                              capture_output=True, text=True, timeout=60)
        state = done.stdout.strip().lower()
        if done.returncode == 0 and state in ("open", "closed"):
            return state == "open"
        reason = (done.stderr.strip() or f"answered {state!r}")[:200]
    except (OSError, subprocess.SubprocessError) as ex:
        reason = str(ex)[:200]
    print(f"::warning title=First-call known misses::could not read issue #{number} ({reason}), so it counts as open")
    return True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--job", required=True)
    ap.add_argument("--report", required=True)
    ap.add_argument("--list", default=DEFAULT_LIST)
    ap.add_argument("--fail-ms", type=float, default=6000)
    ap.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", "erikdarlingdata/PerformanceMonitor"))
    args = ap.parse_args()

    try:
        with open(args.report, encoding="utf-8") as fh:
            report = json.load(fh)
    except (OSError, ValueError) as ex:
        fail(f"{args.job}: cannot read the report {args.report}: {ex}")
    budget = report.get("budget_ms", 2000)
    rows = [normalize(r, budget, args.fail_ms) for r in report.get("rows", [])]
    entries = load_entries(args.list, args.job)

    # An accepted entry has no issue to look up and covers its misses for good (#11985).
    open_state = {n: issue_is_open(args.repo, n) for n in sorted({e["issue"] for e in entries if "issue" in e})}

    def live(entry):
        return "accepted" in entry or open_state[entry["issue"]]

    def covers(entry, label, tool):
        return entry.get("tool") == tool if entry.get("tool") else entry.get("label") == label

    bad = 0
    for label, tool, ms, status, miss, retry_ms, fails in rows:
        if not miss:
            continue
        hit = [e for e in entries if covers(e, label, tool)]
        if any(live(e) for e in hit):
            continue
        shown = f"{ms:.0f} ms" if isinstance(ms, (int, float)) else "no time"
        if isinstance(retry_ms, (int, float)):
            shown += f" and {retry_ms:.0f} ms on the re-time"
        if not fails:
            print(f"::notice title=First-call miss under the fail line::{args.job}: {label} took {shown}, over the {budget:.0f} ms slow-read line and under the {args.fail_ms:.0f} ms fail line")
            continue
        if hit:
            why = f"its entry names #{hit[0]['issue']}, which is closed: fix the read, or reopen or replace the issue and update the entry"
        else:
            why = "no entry in .github/firstcall-known-misses.json covers it: fix the read, or file an issue and add an entry"
        print(f"::error title=First-call miss not on the known list::{args.job}: {label} took {shown} (status {status}), {why}")
        bad += 1

    # "No longer misses" is a claim about the full seed: a quick run at a small scale (the job's own check) misses less for every read.
    # A tool the run did not time (PM_FIRSTCALL_ONLY) has no row, so `mine` is empty and it says nothing either.
    full_scale = report.get("scale", 1) >= 1
    for e in entries:
        mine = [r for r in rows if covers(e, r[0], r[1])]
        name = e.get("tool") or e.get("label")
        if "accepted" not in e and not open_state[e["issue"]]:
            print(f"::notice title=First-call known misses::{args.job}: {name} is listed against #{e['issue']}, which is closed. Remove the entry from .github/firstcall-known-misses.json")
        elif mine and full_scale and not any(r[4] for r in mine):
            tied = f"#{e['issue']}" if "issue" in e else "accepted"
            print(f"::notice title=First-call known misses::{args.job}: {name} no longer misses. Remove its entry ({tied}) from .github/firstcall-known-misses.json")

    missed = sum(1 for r in rows if r[4])
    reported = report.get("misses")
    if isinstance(reported, int) and reported != missed:
        print(f"::warning title=First-call known misses::{args.job}: the report counts {reported} misses and this check found {missed}")
    over = sum(1 for r in rows if r[6])
    print(f"{args.job}: {len(rows)} rows, {missed} misses over the {budget:.0f} ms slow-read line, {over} over the {args.fail_ms:.0f} ms fail line, {bad} failing (not covered by an open known miss)")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
