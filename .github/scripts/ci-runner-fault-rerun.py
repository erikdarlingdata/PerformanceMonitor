#!/usr/bin/env python3
"""Re-run a finished CI run's failed jobs once, on new runners, when the failure was the runner's fault and nothing else (#10399).

A hosted Windows runner sometimes dies under a job: a step ends with `exit code -1073741502` (0xC0000142, STATUS_DLL_INIT_FAILED),
and every later process on that runner fails the same way, so a retry on the same runner faults again and a retry inside the job
saves nothing. Re-running the failed jobs gets new runners.

This script decides, from the GitHub API only, and re-runs only when ALL of these hold:
  - the run is a run of .github/workflows/pr.yml, judged by the run's `path` and not its display name, which a `run-name:` would
    change (a re-run of a `Nightly Build` run could never publish, because nightly.yml's publish job refuses every attempt but the
    first, so a faulted nightly needs a fresh dispatch);
  - the run is not from a fork (`head_repository` differs from the repository): a re-run started with GITHUB_TOKEN may not fire the
    `workflow_run` completed event that fork-ci-result.yml relays a fork PR's result from, so a passing second attempt could leave
    the stale failure status;
  - the run concluded `failure` and is attempt 1 (one re-run per run, never a second);
  - the newest `CI result` commit status at the run's head sha is not success (#11015: a success means the verdict job forgave every
    failed leg, and a re-run would repeat a passing result. The verdict job's own conclusion cannot say it: a same-repository run's
    verdict job succeeds whether it wrote success or failure);
  - no newer run of the same workflow exists for the same head branch and head repository (a newer push replaced this run);
  - at least one job failed (the `CI verdict` job, which fails only because another job did, is not counted), and every failed
    job's log has a step that ended with exit code -1073741502 and no step that ended with any other exit code;
  - no failed job's log has a `[FAIL]` test line (a test failed: a re-run could only hide it);
  - no other job was cancelled (a job that hit its timeout-minutes is recorded as cancelled, and a re-run could hide the hang), and
    no failed job's log says it exceeded the maximum execution time or that a step timed out (a step that hits its timeout-minutes
    logs `has timed out after N minutes`, ends with no exit-code line and fails its job, so it could sit beside a faulted step);
  - no newer run appeared while the logs were read (checked again right before the re-run).
Otherwise it prints why it did nothing and exits 0, except that a re-run GitHub refuses (a 403, a rejected token) exits 1. A log is read as text to be matched, never evaluated or executed.

Usage: python -I .github/scripts/ci-runner-fault-rerun.py --event "$GITHUB_EVENT_PATH" [--dry-run]
Reads GITHUB_REPOSITORY, GITHUB_STEP_SUMMARY and GH_TOKEN from the environment. The run id comes from the event payload: a
workflow_run event's run, or a workflow_dispatch input checked against ^[0-9]+$. --dry-run (or any dispatch input dry_run
other than exactly false) decides and reports but does not re-run.
Checks: python -I .github/scripts/tests/ci-runner-fault-rerun-test.py
"""
import argparse
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass

FAULT_EXIT_CODE = "-1073741502"
# The runner's own line for a step that ended with a non-zero exit code. Anchored to the runner's `##[error]` marker and used
# with match, so a step that prints the same words to its own output is not read as a step end.
EXIT_CODE_LINE = re.compile(r"^(?:\S+Z\s+)?##\[error\]Process completed with exit code (-?\d+)\.?\s*$")
# The only workflow whose failed jobs are re-run here, by the run's `path`. The display name is not used: a `run-name:` in pr.yml
# would change it and refuse every run with nothing red.
RERUN_WORKFLOW_PATH = ".github/workflows/pr.yml"
# A job log line is `<UTC time stamp> <text>`, and the shard scripts add a `[darling 6-main] ` tag in front of the runner's own line.
LOG_STAMP = re.compile(r"^\S+Z (?:\[[^\]]+\] )?")
ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
RUN_ID_RE = re.compile(r"^[0-9]+$")
REPO_RE = re.compile(r"^[^/\s]+/[^/\s]+$")
# The job that reports the run's verdict. It fails whenever another job did, so its own log never holds the fault.
VERDICT_JOB = "CI verdict"
# The commit status the verdict job writes (pr.yml). #11015: a same-repository run's verdict job exits 0 whether it wrote success
# or failure, so the job's conclusion says nothing here: the status at the run's head sha is what says the run was forgiven.
CI_RESULT_CONTEXT = "CI result"
# Jobs that count as failed. GitHub records a job that hit its timeout-minutes as `cancelled`, not `timed_out`, so a cancelled job
# beside a faulted one may be a hang: rerun-failed-jobs would re-run both, and a pass on attempt 2 would hide the hang. Any
# cancelled job (the verdict job aside) therefore blocks the re-run, and so does a log that says the job exceeded its time.
FAILED_CONCLUSIONS = frozenset({"failure", "timed_out"})
TIMEOUT_TEXT = "exceeded the maximum execution time"
# The runner's line when a step hits its timeout-minutes (actions/runner StepsRunner.cs: "The action '<step>' has timed out after
# <N> minutes."). The step ends with no exit-code line and the job concludes `failure`, so TIMEOUT_TEXT and the cancelled check miss it.
STEP_TIMEOUT_TEXT = "has timed out after"


class FetchError(Exception):
    """A GitHub read or write that did not answer."""


@dataclass(frozen=True)
class Decision:
    rerun: bool
    reason: str


def no(reason: str) -> Decision:
    return Decision(rerun=False, reason=reason)


def _gh(cmd: "list[str]", what: str) -> str:
    """Run gh with an argument list (no shell) and return its stdout."""
    try:
        done = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", check=False, timeout=120)
    except (OSError, subprocess.SubprocessError) as exc:
        raise FetchError(f"{what}: gh could not be run ({exc})") from exc
    if done.returncode != 0:
        raise FetchError(f"{what}: gh api exited {done.returncode}: {done.stderr.strip()[:300]}")
    return done.stdout


def gh_fetch(path: str, params: "dict[str, str] | None" = None, paginate: bool = False):
    """GET through gh api and return the parsed JSON. With paginate, the answer is the list of pages."""
    cmd = ["gh", "api", "-X", "GET", path]
    if paginate:
        cmd += ["--paginate", "--slurp"]
    for key, value in (params or {}).items():
        cmd += ["-f", f"{key}={value}"]
    out = _gh(cmd, path)
    try:
        return json.loads(out)
    except ValueError as exc:
        raise FetchError(f"{path}: the answer is not JSON ({exc})") from exc


def gh_log(repo: str, job_id: int) -> str:
    """The text of one job's log (gh follows the redirect to the log download)."""
    path = f"repos/{repo}/actions/jobs/{job_id}/logs"
    return _gh(["gh", "api", path], path)


def gh_rerun_failed(repo: str, run_id: int) -> None:
    path = f"repos/{repo}/actions/runs/{run_id}/rerun-failed-jobs"
    _gh(["gh", "api", "-X", "POST", path], path)


def log_lines(text: str) -> "list[str]":
    """The log's lines without the byte-order mark the job log starts with and without terminal colour codes. Lines end at "\\n" only
    and one trailing "\\r" is dropped, as in ci-record.py, so a form feed or U+2028 inside a line does not split it (#12250)."""
    lines = text.split("\n")
    if lines[-1] == "":
        lines.pop()
    return [ANSI.sub("", line[:-1] if line.endswith("\r") else line).lstrip("﻿") for line in lines]


def exit_codes_of(lines: "list[str]") -> "list[str]":
    return [m.group(1) for m in map(EXIT_CODE_LINE.match, lines) if m]


def result_name(line: str) -> "str | None":
    """The test name of a result line, or None: an optional time stamp (and shard tag), 4 spaces, a name that starts with a non-space,
    white space and `[FAIL]`. A string check, the rule ci-record.py failed_tests_of_log reads a result line by, so a carriage return
    in the stamp or the indent makes the line no result line here too (#12290)."""
    s = LOG_STAMP.sub("", line, count=1).rstrip()
    if not (s.endswith("[FAIL]") and s.startswith("    ") and len(s) > 4 and not s[4].isspace()):
        return None
    body = s[4:-6]
    name = body.rstrip()
    return name if name and len(name) < len(body) else None


def failing_tests_of(lines: "list[str]") -> "list[str]":
    return [name for name in map(result_name, lines) if name is not None]


def pages_of(answer, key: str) -> "list[dict]":
    """The `key` entries of a paginated answer: a list of pages, or one page."""
    out: "list[dict]" = []
    for page in answer if isinstance(answer, list) else [answer]:
        if isinstance(page, dict):
            out.extend(page.get(key) or [])
    return out


def newer_run(repo: str, run: dict, fetch) -> "int | None":
    """The id of the newest run of the same workflow, head branch and head repository with a higher id than this run, or None.
    Newest first, so one page of 100 holds any run newer than this one unless 100 runs of this branch started since."""
    head_repo = (run.get("head_repository") or {}).get("full_name")
    answer = fetch(f"repos/{repo}/actions/workflows/{run.get('workflow_id')}/runs",
                   {"branch": str(run.get("head_branch") or ""), "per_page": "100"})
    newer = [int(r["id"]) for r in pages_of(answer, "workflow_runs")
             if int(r.get("id") or 0) > int(run["id"]) and (r.get("head_repository") or {}).get("full_name") == head_repo]
    return max(newer) if newer else None


def ci_result_state(repo: str, run: dict, fetch) -> "str | None":
    """The state of the newest `CI result` commit status at the run's head sha, or None when there is none. The statuses list is
    newest first, so one page of 100 holds the newest `CI result` unless 100 statuses of other contexts came after it."""
    sha = str(run.get("head_sha") or "")
    if not sha:
        return None
    answer = fetch(f"repos/{repo}/commits/{sha}/statuses", {"per_page": "100"})
    for status in answer if isinstance(answer, list) else []:
        if isinstance(status, dict) and status.get("context") == CI_RESULT_CONTEXT:
            return status.get("state")
    return None


def decide(repo: str, run_id: int, fetch, fetch_log) -> Decision:
    run = fetch(f"repos/{repo}/actions/runs/{run_id}")
    # A run's path can carry an `@ref` suffix (a run started from a reusable workflow), so compare the part before it.
    path = str(run.get("path") or "").split("@")[0]
    if path != RERUN_WORKFLOW_PATH:
        return no(f"it is a run of {run.get('path')!r}, and only {RERUN_WORKFLOW_PATH!r} runs are re-run (a re-run cannot publish a "
                  f"nightly, so a faulted nightly needs a fresh dispatch)")
    head_repo = (run.get("head_repository") or {}).get("full_name")
    base_repo = (run.get("repository") or {}).get("full_name") or repo
    if head_repo != base_repo:
        return no(f"fork rule: it is a run from {head_repo!r}, not {base_repo!r}, and a re-run may not fire the workflow_run event "
                  f"that relays a fork PR's result, so a passing second attempt could leave a stale failure status")
    if run.get("conclusion") != "failure":
        return no(f"it concluded {run.get('conclusion')!r}, not 'failure'")
    attempt = run.get("run_attempt")
    if attempt != 1:
        return no(f"it is attempt {attempt}, and a run is re-run once")
    newer = newer_run(repo, run, fetch)
    if newer is not None:
        return no(f"run {newer} of the same workflow on the same branch and head repository is newer, so a new push replaced it")

    jobs = pages_of(fetch(f"repos/{repo}/actions/runs/{run_id}/jobs", {"per_page": "100"}, paginate=True), "jobs")
    # #11000: the verdict job forgives a leg whose tests passed and only a cleanup step failed (#10970), so the run is red and its
    # `CI result` is green. A re-run of it repeats work that already passed. #11015: read that status, not the verdict job's
    # conclusion: a same-repository run's verdict job succeeds whether `CI result` is success or failure, so a job check skipped
    # every run of this script's kind. A failed or missing status keeps the rules below.
    if ci_result_state(repo, run, fetch) == "success":
        return no(f"its {CI_RESULT_CONTEXT!r} status at {str(run.get('head_sha'))[:9]} is success, so any failed leg was forgiven and a "
                  f"re-run would repeat a passing result")
    failed = [j for j in jobs if j.get("conclusion") in FAILED_CONCLUSIONS]
    judged = [j for j in failed if j.get("name") != VERDICT_JOB]
    if not judged:
        return no("it has no failed job besides the verdict job, so there is nothing to re-run")
    cancelled = [j.get("name") for j in jobs if j.get("conclusion") == "cancelled" and j.get("name") != VERDICT_JOB]
    if cancelled:
        return no(f"job {cancelled[0]!r} was cancelled, which is also how a job that hit its timeout ends, so a re-run could hide a hang")

    for job in judged:
        name, job_id = job.get("name"), job.get("id")
        if not isinstance(job_id, int):
            return no(f"failed job {name!r} has no numeric id")
        lines = log_lines(fetch_log(repo, job_id))
        if any(TIMEOUT_TEXT in line for line in lines):
            return no(f"job {name!r} {TIMEOUT_TEXT}, so this is not only a runner fault")
        if any(STEP_TIMEOUT_TEXT in line for line in lines):
            return no(f"job {name!r} has a step that timed out (its log says {STEP_TIMEOUT_TEXT!r}), so this is not only a runner fault")
        tests = failing_tests_of(lines)
        if tests:
            return no(f"job {name!r} failed a test ({tests[0]}), so this is not a runner fault")
        codes = exit_codes_of(lines)
        other = sorted({c for c in codes if c != FAULT_EXIT_CODE})
        if other:
            return no(f"job {name!r} has a step that ended with exit code {other[0]}, so this is not only a runner fault")
        if FAULT_EXIT_CODE not in codes:
            return no(f"job {name!r} failed and its log has no step that ended with exit code {FAULT_EXIT_CODE}")
    # The log reads take time. A push in that gap starts a newer run, and the re-run joins the same concurrency group, where it
    # could cancel the newer run. Look again right before the caller re-runs.
    newer = newer_run(repo, run, fetch)
    if newer is not None:
        return no(f"run {newer} of the same workflow on the same branch and head repository started while the logs were read, so a new push replaced it")
    names = ", ".join(repr(j.get("name")) for j in judged)
    return Decision(rerun=True, reason=f"every failed job ({names}) ended a step with exit code {FAULT_EXIT_CODE} and has no failed test")


def run_id_of(event: dict) -> "int | None":
    """The run to judge: the workflow_run event's run id, or the dispatch input when it is all digits."""
    raw = (event.get("workflow_run") or {}).get("id")
    if raw is None:
        raw = (event.get("inputs") or {}).get("run_id")
    text = str(raw).strip() if raw is not None else ""
    return int(text) if RUN_ID_RE.match(text) else None


def dry_run_of(event: dict) -> bool:
    """A dispatch is a dry run unless its dry_run input is exactly false. A workflow_run event has no such input and is live."""
    if event.get("workflow_run"):
        return False
    return str((event.get("inputs") or {}).get("dry_run", "")).lower() != "false"


def summarize(path: str, line: str) -> None:
    if path:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")


def main(argv: "list[str] | None" = None, fetch=gh_fetch, fetch_log=gh_log, rerun=gh_rerun_failed) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--event", required=True, help="the event payload file (GITHUB_EVENT_PATH)")
    ap.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", ""))
    ap.add_argument("--summary", default=os.environ.get("GITHUB_STEP_SUMMARY", ""))
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)

    with open(args.event, encoding="utf-8") as fh:
        event = json.load(fh)
    run_id = run_id_of(event)
    if run_id is None or not REPO_RE.match(args.repo):
        line = "Runner fault re-run: nothing done: the event names no numeric run id, or the repository is not owner/name."
        print(line)
        summarize(args.summary, line)
        return 0
    code = 0
    try:
        decision = decide(args.repo, run_id, fetch, fetch_log)
    except FetchError as exc:
        # A read that fails closes the decision: no re-run, and a warning (the run is already red for its own reason).
        line = f"Runner fault re-run: nothing done for run {run_id}: a GitHub call failed ({exc})."
        print(f"::warning title=Runner fault re-run did not finish::{line}")
    else:
        if decision.rerun and not (args.dry_run or dry_run_of(event)):
            try:
                rerun(args.repo, run_id)
                line = f"Runner fault re-run: re-ran the failed jobs of run {run_id}: {decision.reason}."
            except FetchError as exc:
                # The decision was to re-run and the write was refused (a 403, a rejected token): fail loud, so the safety net
                # cannot go dead with nothing red.
                code = 1
                line = f"Runner fault re-run: the re-run of run {run_id} was refused ({exc})."
                print(f"::error title=Runner fault re-run failed::{line}")
        elif decision.rerun:
            line = f"Runner fault re-run: dry run, would re-run the failed jobs of run {run_id}: {decision.reason}."
        else:
            line = f"Runner fault re-run: nothing done for run {run_id}: {decision.reason}."
    print(line)
    summarize(args.summary, line)
    return code


if __name__ == "__main__":
    sys.exit(main())
