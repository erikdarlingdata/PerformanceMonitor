#!/usr/bin/env python3
"""Checks for ci-runner-fault-rerun.py (#10399). Run: python -I .github/scripts/tests/ci-runner-fault-rerun-test.py

Every GitHub read (the run, its newer runs, its jobs, a job's log) and the one write (the re-run) goes through a stub, so no check
talks to GitHub. The two real runner-fault logs are lines copied verbatim from the failed job of run 46923247353 (the test step's
own pwsh died, then `start-test-pg.ps1 -Mode Stop` died, then hashFiles could not run) and of run 47211334069 (the step before
`start-test-pg.ps1 -Mode Stop` died). The stub records every call, so a check can also say which reads a decision must not make."""
import contextlib
import importlib.util
import io
import json
import os
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
script = os.path.join(here, "..", "ci-runner-fault-rerun.py")
failures = []

if not os.path.exists(script):
    print("ci-runner-fault-rerun.py: the script does not exist, so none of the checks below can pass")
    sys.exit(1)

spec = importlib.util.spec_from_file_location("rr", script)
rr = importlib.util.module_from_spec(spec)
sys.modules["rr"] = rr
spec.loader.exec_module(rr)


def check(name, actual, expected):
    if actual != expected:
        failures.append(f"{name}: expected {expected!r}, got {actual!r}")


# Run 46923247353, job 143615046555 ("Test leg 11/16"): lines 1, 349-351, 355-357, 363 and 379 of the job log.
FAULT_LOG_46923247353 = "\n".join([
    "\ufeff2026-12-02T16:22:57.2048975Z Current runner version: '2.338.2'",
    "2026-12-02T16:23:34.7044883Z env:",
    "2026-12-02T16:23:34.7045112Z   CI_RESULT_SHA: 19cf1616088ae3b3da25e11cb67721f4f4cc730f",
    "2026-12-02T16:23:34.7045367Z   LEG: 11",
    "2026-12-02T16:23:34.7046089Z ##[endgroup]",
    "2026-12-02T16:23:34.7302747Z ##[error]Process completed with exit code -1073741502.",
    "2026-12-02T16:23:34.7486767Z ##[group]Run ./.github/scripts/start-test-pg.ps1 -Mode Stop",
    "2026-12-02T16:23:34.7562236Z env:",
    "2026-12-02T16:23:34.7562779Z   CI_RESULT_SHA: 19cf1616088ae3b3da25e11cb67721f4f4cc730f",
    "2026-12-02T16:23:34.7689608Z ##[error]Process completed with exit code -1073741502.",
    "2026-12-02T16:23:34.8097487Z ##[error]The template is not valid. System.InvalidOperationException: "
    "hashFiles('TestResults/crash-dumps/**') failed. Fail to hash files under directory 'D:\\a\\PerformanceMonitor\\PerformanceMonitor'",
]) + "\n"

# Run 47211334069, job 144632764624 ("Test leg 2/12"): lines 1, 347, 350, 351, 355, 356 and 372 of the job log. Line 351 keeps
# the terminal colour codes the runner writes around a command.
FAULT_LOG_47211334069 = "\n".join([
    "\ufeff2026-12-03T21:58:18.9739600Z Current runner version: '2.338.2'",
    "2026-12-03T21:59:13.7358252Z env:",
    "2026-12-03T21:59:13.7727106Z ##[group]Run ./.github/scripts/start-test-pg.ps1 -Mode Stop",
    "2026-12-03T21:59:13.7727970Z \x1b[36;1m./.github/scripts/start-test-pg.ps1 -Mode Stop\x1b[0m",
    "2026-12-03T21:59:13.7798149Z ##[endgroup]",
    "2026-12-03T21:59:13.7967049Z ##[error]Process completed with exit code -1073741502.",
    "2026-12-03T21:59:13.8478383Z ##[error]The template is not valid. System.InvalidOperationException: "
    "hashFiles('TestResults/crash-dumps/**') failed. Fail to hash files under directory 'D:\\a\\PerformanceMonitor\\PerformanceMonitor'",
]) + "\n"

# The runner's line for a failed test (the shape ci-verdict-issues-test.py also uses).
FAIL_TEST_LINE = "2026-12-02T16:20:11.1234567Z     Darling.Tests.SomeClass.SomeMethod [FAIL]\n"
OTHER_EXIT_LINE = "2026-12-02T16:23:34.7302747Z ##[error]Process completed with exit code 1.\n"

REPO = "owner/repo"
HEAD_REPO = "owner/repo"
RUN_ID = 500
WORKFLOW_ID = 77


HEAD_SHA = "c" * 40


def run_object(run_id=RUN_ID, conclusion="failure", attempt=1, branch="fix/x", head_repo=HEAD_REPO, name="PR CI", path=".github/workflows/pr.yml"):
    # The REST workflow run object: `path` is the workflow file, `name` the display name, `repository` the base repository.
    return {"id": run_id, "name": name, "path": path, "conclusion": conclusion, "run_attempt": attempt, "head_branch": branch,
            "workflow_id": WORKFLOW_ID, "head_sha": HEAD_SHA, "head_repository": {"full_name": head_repo}, "repository": {"full_name": REPO}}


def job(job_id, name, conclusion="failure"):
    return {"id": job_id, "name": name, "conclusion": conclusion}


def status(state, context="CI result"):
    return {"context": context, "state": state}


class Stub:
    """fetch, fetch_log and rerun, answering from the arguments and recording every call. A paginated jobs read answers as gh
    --paginate --slurp does: a list of pages."""

    def __init__(self, run=None, jobs=None, logs=None, newer=None, log_error=None, newer_later=None, job_pages=None,
                 statuses=None):
        self.run = run or run_object()
        # #11015: a same-repository run's verdict job succeeds even when it writes a failed `CI result` (pr.yml exits 0 for both
        # states and only a fork's run exits 1), so the default run is shaped like one: a failed leg, a succeeded verdict job and a
        # red `CI result` status. The statuses list answers newest first, as the API does.
        self.jobs = jobs if jobs is not None else [job(1, "Test leg 11/16"), job(9, "CI verdict", "success")]
        self.statuses = statuses if statuses is not None else [status("failure")]
        self.logs = logs if logs is not None else {1: FAULT_LOG_46923247353}
        self.newer = newer or []
        # What the second and later reads of the workflow's runs answer (a push that landed after the first read).
        self.newer_later = newer_later
        self.job_pages = job_pages
        self.run_reads = 0
        self.log_error = log_error
        self.calls = []
        self.reruns = []

    def fetch(self, path, params=None, paginate=False):
        self.calls.append((path, dict(params or {}), paginate))
        if path == f"repos/{REPO}/actions/runs/{RUN_ID}":
            return self.run
        if path == f"repos/{REPO}/actions/workflows/{WORKFLOW_ID}/runs":
            self.run_reads += 1
            listing = self.newer_later if self.newer_later is not None and self.run_reads > 1 else self.newer
            # Like the API's `branch` filter: only the runs of the branch asked for (an entry with no head_branch is on fix/x).
            return {"workflow_runs": [r for r in listing if r.get("head_branch", "fix/x") == (params or {}).get("branch")]}
        if path == f"repos/{REPO}/commits/{HEAD_SHA}/statuses":
            return self.statuses
        if path == f"repos/{REPO}/actions/runs/{RUN_ID}/jobs":
            assert paginate, "the jobs read must paginate"
            if self.job_pages is not None:
                return [{"total_count": len(self.jobs), "jobs": page} for page in self.job_pages]
            return [{"total_count": len(self.jobs), "jobs": self.jobs}]
        raise rr.FetchError(f"unexpected read {path}")

    def fetch_log(self, repo, job_id):
        self.calls.append((f"log:{job_id}", {}, False))
        if self.log_error:
            raise rr.FetchError(self.log_error)
        return self.logs[job_id]

    def rerun(self, repo, run_id):
        self.reruns.append((repo, run_id))

    def decide(self):
        return rr.decide(REPO, RUN_ID, self.fetch, self.fetch_log)

    def read_logs(self):
        return [c[0] for c in self.calls if c[0].startswith("log:")]


# ---- the two real runs re-run ----
for label, text in (("run 46923247353 (the test step and Stop PostgreSQL died)", FAULT_LOG_46923247353),
                    ("run 47211334069 (the step before Stop PostgreSQL died)", FAULT_LOG_47211334069)):
    s = Stub(logs={1: text})
    d = s.decide()
    check(f"{label}: re-runs", d.rerun, True)
    check(f"{label}: the reason names the exit code", rr.FAULT_EXIT_CODE in d.reason, True)

# ---- the verdict job fails with the others and is not judged (a fork's run, or any run whose verdict job fails) ----
s = Stub(jobs=[job(1, "Test leg 11/16"), job(9, "CI verdict")], logs={1: FAULT_LOG_46923247353})
check("a failed CI verdict job beside a faulted leg: re-runs", s.decide().rerun, True)
check("a failed CI verdict job: its own log is never read", s.read_logs(), ["log:1"])
s = Stub(jobs=[job(9, "CI verdict")], logs={})
check("only the CI verdict job failed: no re-run", s.decide().rerun, False)
check("only the CI verdict job failed: no log read", s.read_logs(), [])

# ---- #11015: the run's `CI result` status decides whether the failed legs were forgiven, never the verdict job's conclusion ----
# A same-repository run: the verdict job succeeded (it exits 0 for both states) and the status is red, so a runner fault re-runs.
s = Stub(jobs=[job(1, "Test leg 11/16"), job(9, "CI verdict", "success")], statuses=[status("failure")], logs={1: FAULT_LOG_46923247353})
check("a faulted leg, a succeeded CI verdict job and a red CI result: re-runs", s.decide().rerun, True)
# A cleanup-only fault: the verdict job forgave it, `CI result` is green, and a re-run would repeat a passing result.
s = Stub(jobs=[job(1, "Test leg 11/16"), job(9, "CI verdict", "success")], statuses=[status("success")], logs={1: FAULT_LOG_46923247353})
d = s.decide()
check("a faulted leg and a green CI result: no re-run", d.rerun, False)
check("a green CI result: the reason names the status", "CI result" in d.reason, True)
check("a green CI result: no log read", s.read_logs(), [])
s = Stub(jobs=[job(1, "Test leg 11/16"), job(9, "CI verdict")], statuses=[status("success")])
check("a green CI result beside a failed verdict job: no re-run", s.decide().rerun, False)
# Missing, pending or error states keep the rules from before #11005.
for label, listed in (("no statuses", []), ("only another context green", [status("success", "CI full suite")]),
                      ("pending", [status("pending")]), ("error", [status("error")])):
    s = Stub(statuses=listed, logs={1: FAULT_LOG_46923247353})
    check(f"{label}: re-runs", s.decide().rerun, True)
# The newest `CI result` wins (the list is newest first): a red run after a green one re-runs, a green one after a red does not.
s = Stub(statuses=[status("failure"), status("success")], logs={1: FAULT_LOG_46923247353})
check("a red CI result newer than a green one: re-runs", s.decide().rerun, True)
s = Stub(statuses=[status("success", "CI full suite"), status("success"), status("failure")], logs={1: FAULT_LOG_46923247353})
check("a green CI result newer than a red one: no re-run", s.decide().rerun, False)
# The status is read at the run's head sha.
s = Stub()
s.decide()
check("the statuses are read at the run's head sha", [c[0] for c in s.calls if "statuses" in c[0]], [f"repos/{REPO}/commits/{HEAD_SHA}/statuses"])
# A status read that fails closes the decision like any other read (main reports it and does not re-run).
class StatusReadFails(Stub):
    def fetch(self, path, params=None, paginate=False):
        if "/statuses" in path:
            raise rr.FetchError("boom")
        return super().fetch(path, params, paginate)
try:
    StatusReadFails().decide()
    status_read = "decided"
except rr.FetchError:
    status_read = "FetchError"
check("a status read that fails raises FetchError", status_read, "FetchError")

# ---- two failed jobs: every one must be a fault ----
s = Stub(jobs=[job(1, "Test leg 11/16"), job(2, "Test leg 2/12")], logs={1: FAULT_LOG_46923247353, 2: FAULT_LOG_47211334069})
check("two faulted legs: re-runs", s.decide().rerun, True)
s = Stub(jobs=[job(1, "Test leg 11/16"), job(2, "Test leg 2/12")],
         logs={1: FAULT_LOG_46923247353, 2: "2026-12-02T16:00:00.0000000Z ##[group]Run build\n"})
d = s.decide()
check("a faulted leg and a failed leg with no fault line: no re-run", d.rerun, False)
check("a failed leg with no fault line: the reason names the job", "Test leg 2/12" in d.reason, True)
s = Stub(jobs=[job(1, "Test leg 11/16"), job(2, "Test leg 2/12", "timed_out")],
         logs={1: FAULT_LOG_46923247353, 2: "2026-12-02T16:00:00.0000000Z ##[group]Run build\n"})
check("a timed-out leg beside a faulted leg: no re-run", s.decide().rerun, False)
s = Stub(jobs=[job(1, "Test leg 11/16"), job(3, "Build", "success"), job(4, "Lint", "skipped")], logs={1: FAULT_LOG_46923247353})
check("passed and skipped jobs are not judged: re-runs", s.decide().rerun, True)
check("passed and skipped jobs: only the failed job's log is read", s.read_logs(), ["log:1"])
# GitHub records a job that hit its timeout-minutes as `cancelled`, so a hang beside a faulted leg shows only as `cancelled`.
# rerun-failed-jobs would re-run both, and a pass on attempt 2 would hide the hang.
s = Stub(jobs=[job(1, "Test leg 11/16"), job(2, "Test leg 2/12", "cancelled")], logs={1: FAULT_LOG_46923247353})
d = s.decide()
check("a faulted leg beside a cancelled leg (the shape of a timeout): no re-run", d.rerun, False)
check("a cancelled leg: the reason names the job", "Test leg 2/12" in d.reason and "cancelled" in d.reason, True)
s = Stub(jobs=[job(1, "Test leg 11/16"), job(2, "Test leg 2/12", "cancelled"), job(9, "CI verdict", "cancelled")], logs={1: FAULT_LOG_46923247353})
check("a cancelled leg and a cancelled verdict job: no re-run", s.decide().rerun, False)
s = Stub(jobs=[job(1, "Test leg 11/16"), job(9, "CI verdict", "cancelled")], logs={1: FAULT_LOG_46923247353})
check("only the verdict job cancelled beside a faulted leg: re-runs", s.decide().rerun, True)
s = Stub(logs={1: FAULT_LOG_46923247353 + "2026-12-02T16:30:00.0000000Z ##[error]The job running on runner X has exceeded the maximum execution time of 60 minutes.\n"})
d = s.decide()
check("a faulted job whose log says it exceeded the maximum execution time: no re-run", d.rerun, False)
check("an exceeded execution time: the reason says so", "exceeded the maximum execution time" in d.reason, True)

# A step that hits its timeout-minutes logs the runner's "has timed out after N minutes" line (actions/runner StepsRunner.cs), has
# no exit-code line, and its job concludes `failure`. Beside a faulted step of the same job it must not be re-run.
STEP_TIMEOUT_LINE = "2026-12-02T16:30:00.0000000Z ##[error]The action 'Run the live tests' has timed out after 30 minutes.\n"
s = Stub(logs={1: FAULT_LOG_46923247353 + STEP_TIMEOUT_LINE})
d = s.decide()
check("a faulted job with a step that timed out: no re-run", d.rerun, False)
check("a step timeout: the reason says a step timed out", "step that timed out" in d.reason, True)
s = Stub(jobs=[job(1, "Test leg 11/16"), job(2, "Test leg 2/12")], logs={1: FAULT_LOG_46923247353, 2: FAULT_LOG_47211334069 + STEP_TIMEOUT_LINE})
check("a step timeout in the second failed job: no re-run", s.decide().rerun, False)

# ---- a fault next to a failed test, or another exit code, does not re-run ----
s = Stub(logs={1: FAULT_LOG_46923247353 + FAIL_TEST_LINE})
d = s.decide()
check("a fault and a [FAIL] line: no re-run", d.rerun, False)
check("a fault and a [FAIL] line: the reason says a test failed", "failed a test" in d.reason, True)
s = Stub(logs={1: FAIL_TEST_LINE + FAULT_LOG_47211334069})
check("a [FAIL] line before the fault: no re-run", s.decide().rerun, False)
s = Stub(logs={1: FAULT_LOG_46923247353 + "    Some.Test(arg: 1) [FAIL]\n"})
check("a [FAIL] line with no timestamp and a theory case: no re-run", s.decide().rerun, False)
s = Stub(logs={1: OTHER_EXIT_LINE})
check("another exit code alone: no re-run", s.decide().rerun, False)
s = Stub(logs={1: FAULT_LOG_46923247353 + OTHER_EXIT_LINE})
d = s.decide()
check("a fault and another exit code: no re-run", d.rerun, False)
check("a fault and another exit code: the reason names the code", "exit code 1" in d.reason, True)
s = Stub(logs={1: "2026-12-02T16:00:00.0000000Z ##[error]Process completed with exit code -1073741501.\n"})
check("a different negative exit code: no re-run", s.decide().rerun, False)
s = Stub(logs={1: "2026-12-02T16:00:00.0000000Z the text exit code -1073741502 in a message, not a step end\n"})
check("the exit code outside the runner's step-end line: no re-run", s.decide().rerun, False)

# A step's own output can print the runner's words. Only the runner's `##[error]` line is a step end.
PRINTED_FAULT_LINE = "2026-12-02T16:00:00.0000000Z Process completed with exit code -1073741502\n"
s = Stub(logs={1: PRINTED_FAULT_LINE})
check("the fault code printed by a step, with no ##[error] marker: no re-run", s.decide().rerun, False)
check("the fault code printed by a step: not counted as an exit code", rr.exit_codes_of(rr.log_lines(PRINTED_FAULT_LINE)), [])
check("the fault code printed after text on a ##[error] line: not counted",
      rr.exit_codes_of(["2026-12-02T16:00:00.0000000Z ##[error]see: Process completed with exit code -1073741502"]), [])
s = Stub(logs={1: "##[error]Process completed with exit code -1073741502.\n"})
check("a bare ##[error] fault line without a timestamp is counted", s.decide().rerun, True)

# ---- only a pr.yml run is re-run (nightly.yml's publish job refuses every attempt but the first), judged by the run's path ----
NIGHTLY = dict(name="Nightly Build", path=".github/workflows/nightly.yml")
s = Stub(run=run_object(**NIGHTLY))
d = s.decide()
check("a nightly.yml run with a runner fault: no re-run", d.rerun, False)
check("a nightly.yml run: the reason names the workflow file", "nightly.yml" in d.reason, True)
check("a nightly.yml run: nothing else is read", [c[0] for c in s.calls], [f"repos/{REPO}/actions/runs/{RUN_ID}"])
s = Stub(run=run_object(path=None))
check("a run with no workflow path: no re-run", s.decide().rerun, False)
# A future `run-name:` in pr.yml changes the display name, not the path. The run is still a pr.yml run.
s = Stub(run=run_object(name="Fix the thing (#123)"))
check("a pr.yml run with a custom display name: re-runs", s.decide().rerun, True)
s = Stub(run=run_object(name="PR CI", path=".github/workflows/other.yml"))
d = s.decide()
check("another workflow's path with the display name PR CI: no re-run", d.rerun, False)
check("another workflow's path: the reason names the path", "other.yml" in d.reason, True)
s = Stub(run=run_object(path=".github/workflows/pr.yml@refs/pull/9/merge"))
check("a pr.yml path with an @ref suffix: re-runs", s.decide().rerun, True)

# ---- a fork's run is not re-run: a re-run started with GITHUB_TOKEN may not fire workflow_run, which relays a fork PR's result ----
s = Stub(run=run_object(head_repo="someone/fork"))
d = s.decide()
check("a run from a fork with a runner fault: no re-run", d.rerun, False)
check("a run from a fork: the reason names the fork rule and the fork", "fork rule" in d.reason and "someone/fork" in d.reason, True)
check("a run from a fork: no job or log is read", [c[0] for c in s.calls if "/jobs" in c[0] or c[0].startswith("log:")], [])
s = Stub(run=run_object(head_repo=REPO))
check("a same-repository run is not refused by the fork rule", "fork rule" in s.decide().reason, False)
s = Stub()
check("a same-repository run: re-runs", s.decide().rerun, True)

# ---- the run's own facts ----
s = Stub(run=run_object(attempt=2))
d = s.decide()
check("run_attempt 2: no re-run", d.rerun, False)
check("run_attempt 2: nothing else is read", [c[0] for c in s.calls], [f"repos/{REPO}/actions/runs/{RUN_ID}"])
s = Stub(run=run_object(conclusion="success"))
check("a run that succeeded: no re-run", s.decide().rerun, False)
s = Stub(run=run_object(conclusion="cancelled"))
check("a run that was cancelled: no re-run", s.decide().rerun, False)
s = Stub(jobs=[job(1, "Test leg 11/16", "success")], logs={})
check("a failed run with no failed job: no re-run", s.decide().rerun, False)

# ---- a newer run replaced it ----
s = Stub(newer=[{"id": RUN_ID + 1, "head_repository": {"full_name": HEAD_REPO}}])
d = s.decide()
check("a newer run on the same branch and head repository: no re-run", d.rerun, False)
check("a newer run: the reason names it", str(RUN_ID + 1) in d.reason, True)
check("a newer run: no log is read", s.read_logs(), [])
s = Stub(newer=[{"id": RUN_ID + 1, "head_repository": {"full_name": "someone/fork"}}])
check("a newer run from another head repository (same branch name): re-runs", s.decide().rerun, True)
s = Stub(newer=[{"id": RUN_ID - 1, "head_repository": {"full_name": HEAD_REPO}}, {"id": RUN_ID, "head_repository": {"full_name": HEAD_REPO}}])
check("an older run and the run itself: re-runs", s.decide().rerun, True)
s = Stub(run=run_object(branch="fix/odd name&x=1"))
s.decide()
newer_reads = [c for c in s.calls if c[0].endswith("/runs") and "workflows" in c[0]]
check("the newer-run read passes the branch as a parameter", newer_reads[0][1].get("branch"), "fix/odd name&x=1")

# A push in the gap while the logs are read: the runs listing is read again right before the decision, and a run that appeared
# in between means no re-run (the re-run would join the newer run's concurrency group and could cancel it).
newer_entry = {"id": RUN_ID + 1, "head_repository": {"full_name": HEAD_REPO}}
s = Stub(newer=[], newer_later=[newer_entry])
d = s.decide()
check("a newer run that appears after the first read: no re-run", d.rerun, False)
check("a newer run that appears after the first read: the reason names it", str(RUN_ID + 1) in d.reason, True)
check("a newer run that appears after the first read: the logs were read before the second look", s.read_logs(), ["log:1"])
s = Stub()
s.decide()
check("a re-run decision reads the runs listing twice", s.run_reads, 2)
s = Stub(newer=[{"id": RUN_ID + 1, "head_branch": "other/branch", "head_repository": {"full_name": HEAD_REPO}}])
check("a newer run on another branch is not a replacement: re-runs", s.decide().rerun, True)
s = Stub(newer=[{"id": RUN_ID + 1, "head_branch": "fix/x", "head_repository": {"full_name": HEAD_REPO}}])
check("a newer run on the same branch is a replacement: no re-run", s.decide().rerun, False)

# ---- pages: a listing that gh --paginate --slurp returns as several pages ----
check("pages_of: a list of pages is joined in order", [j["id"] for j in rr.pages_of([{"jobs": [{"id": 1}]}, {"jobs": [{"id": 2}, {"id": 3}]}], "jobs")], [1, 2, 3])
check("pages_of: one page that is not in a list", [j["id"] for j in rr.pages_of({"jobs": [{"id": 1}]}, "jobs")], [1])
check("pages_of: a page with no such key, or a page that is not an object, adds nothing", rr.pages_of([{"total_count": 0}, "x", None, {"jobs": None}], "jobs"), [])
s = Stub(jobs=[job(1, "Test leg 11/16"), job(2, "Test leg 2/12", "success"), job(3, "Test leg 3/12", "failure")],
         job_pages=[[job(1, "Test leg 11/16"), job(2, "Test leg 2/12", "success")], [job(3, "Test leg 3/12", "failure")]],
         logs={1: FAULT_LOG_46923247353, 3: "2026-12-02T16:00:00.0000000Z ##[group]Run build\n"})
d = s.decide()
check("a failed job on the second page of the jobs listing is judged: no re-run", d.rerun, False)
check("a failed job on the second page: the reason names it", "Test leg 3/12" in d.reason, True)
s = Stub(jobs=[], job_pages=[[job(1, "Test leg 11/16")], [job(2, "Test leg 2/12")]], logs={1: FAULT_LOG_46923247353, 2: FAULT_LOG_47211334069})
check("both pages of the jobs listing are judged: re-runs", s.decide().rerun, True)
check("both pages: both logs are read", s.read_logs(), ["log:1", "log:2"])

# ---- a read that fails closes the decision ----
s = Stub(log_error="gh api exited 1: HTTP 404")


def decide_or_error(stub):
    try:
        return stub.decide().rerun
    except rr.FetchError:
        return "FetchError"


check("a log that cannot be read raises FetchError (main reports and does not re-run)", decide_or_error(s), "FetchError")

# ---- the log parser ----
lines = rr.log_lines(FAULT_LOG_46923247353)
check("log_lines: the byte-order mark is gone", lines[0].startswith("2026-12-02"), True)
check("log_lines: the exit codes", rr.exit_codes_of(lines), ["-1073741502", "-1073741502"])
check("log_lines: no failed test in a fault log", rr.failing_tests_of(lines), [])
check("log_lines: colour codes are stripped", "\x1b" in "".join(rr.log_lines(FAULT_LOG_47211334069)), False)
check("failing_tests_of: the test name without the timestamp", rr.failing_tests_of(rr.log_lines(FAIL_TEST_LINE)),
      ["Darling.Tests.SomeClass.SomeMethod"])
# Lines end at "\n" only and one trailing "\r" is dropped, as in ci-record.py (#12250).
check("log_lines: a form feed or U+2028 inside a line does not split it, and a CRLF log reads as before",
      (rr.log_lines("one\x0ctwo\u2028three\nfour\r\nfive\r\n"), rr.log_lines("a\r\nb\r\n"), rr.log_lines("")), (["one\x0ctwo\u2028three", "four", "five"], ["a", "b"], []))
check("failing_tests_of: a test name that holds U+2028 is one name",
      rr.failing_tests_of(rr.log_lines("2026-12-02T16:20:11.1234567Z     Ns.Class.Method(value: \"a\u2028b\") [FAIL]\r\n")), ['Ns.Class.Method(value: "a\u2028b")'])
# A carriage return inside a result line is read as ci-record.py reads it (#12290): inside a name it is part of the name, and in the time
# stamp or the indent it makes the line no result line.
CR_TS = "2026-12-02T16:20:11.1234567Z"
check("failing_tests_of: a carriage return inside a name is part of the name, and one before the marker or twice at the end is not",
      rr.failing_tests_of(rr.log_lines(f"{CR_TS}     Ns.Cls.Me\rth [FAIL]\n{CR_TS}     Ns.Cls.Meth \r[FAIL]\n{CR_TS}     Ns.Cls.Other [FAIL]\r\r\n")),
      ["Ns.Cls.Me\rth", "Ns.Cls.Meth", "Ns.Cls.Other"])
check("failing_tests_of: a carriage return after the time stamp, in the indent, in the time stamp, first in the line, or at the start of the name makes the line no result line",
      rr.failing_tests_of(rr.log_lines(f"{CR_TS}\r    Ns.Cls.A [FAIL]\n{CR_TS}  \r  Ns.Cls.B [FAIL]\n2026-12-02T16:20:1\r1.1234567Z     Ns.Cls.C [FAIL]\n"
                                       f"\r    Ns.Cls.D [FAIL]\n{CR_TS}     \rNs.Cls.E [FAIL]\n{CR_TS}       printed\r    Ns.Cls.F [FAIL]\n")), [])


# ---- main(): the event, the dry run, the summary, the write ----
def event_file(directory, payload):
    path = os.path.join(directory, "event.json")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh)
    return path


def run_main(stub, payload, extra=None):
    with tempfile.TemporaryDirectory() as tmp:
        summary = os.path.join(tmp, "summary.md")
        argv = ["--event", event_file(tmp, payload), "--repo", REPO, "--summary", summary] + (extra or [])
        with contextlib.redirect_stdout(io.StringIO()):
            code = rr.main(argv, fetch=stub.fetch, fetch_log=stub.fetch_log, rerun=stub.rerun)
        text = open(summary, encoding="utf-8").read() if os.path.exists(summary) else ""
    return code, text


WORKFLOW_RUN_EVENT = {"workflow_run": {"id": RUN_ID, "conclusion": "failure", "run_attempt": 1}}

s = Stub()
code, summary = run_main(s, WORKFLOW_RUN_EVENT)
check("main: a runner fault re-runs the run's failed jobs, once", s.reruns, [(REPO, RUN_ID)])
check("main: exits 0", code, 0)
check("main: the summary says it re-ran", "re-ran the failed jobs of run 500" in summary, True)

s = Stub(logs={1: FAULT_LOG_46923247353 + FAIL_TEST_LINE})
code, summary = run_main(s, WORKFLOW_RUN_EVENT)
check("main: a failed test is not re-run", s.reruns, [])
check("main: a decision not to re-run exits 0", code, 0)
check("main: the summary says why nothing was done", "nothing done for run 500" in summary and "failed a test" in summary, True)

s = Stub(run=run_object(attempt=2))
code, summary = run_main(s, WORKFLOW_RUN_EVENT)
check("main: attempt 2 is not re-run", s.reruns, [])

s = Stub(newer=[{"id": RUN_ID + 5, "head_repository": {"full_name": HEAD_REPO}}])
code, summary = run_main(s, WORKFLOW_RUN_EVENT)
check("main: a replaced run is not re-run", s.reruns, [])
check("main: the summary names the newer run", str(RUN_ID + 5) in summary, True)

s = Stub()
code, summary = run_main(s, WORKFLOW_RUN_EVENT, ["--dry-run"])
check("main: --dry-run does not re-run", s.reruns, [])
check("main: --dry-run says what it would do", "would re-run" in summary, True)

DISPATCH = {"inputs": {"run_id": "500", "dry_run": True}}
# A dispatch re-runs only when dry_run is exactly false: anything else (a missing input, a typo, a string) is a dry run.
for label, inputs in (("missing", {"run_id": "500"}), ("'yes'", {"run_id": "500", "dry_run": "yes"}), ("empty", {"run_id": "500", "dry_run": ""}),
                      ("'True'", {"run_id": "500", "dry_run": "True"}), ("null", {"run_id": "500", "dry_run": None})):
    s = Stub()
    code, summary = run_main(s, {"inputs": inputs})
    check(f"main: a dispatch with dry_run {label} does not re-run", s.reruns, [])
    check(f"main: a dispatch with dry_run {label} says it is a dry run", "would re-run" in summary, True)
s = Stub()
code, summary = run_main(s, {"inputs": {"run_id": "500", "dry_run": "false"}})
check("main: a dispatch with dry_run the string 'false' re-runs", s.reruns, [(REPO, RUN_ID)])
s = Stub()
code, summary = run_main(s, DISPATCH)
check("main: a dispatch with dry_run on does not re-run", s.reruns, [])
check("main: a dispatch with dry_run on says what it would do", "would re-run" in summary, True)
s = Stub()
code, summary = run_main(s, {"inputs": {"run_id": "500", "dry_run": False}})
check("main: a dispatch with dry_run off re-runs", s.reruns, [(REPO, RUN_ID)])

s = Stub(run=run_object(**NIGHTLY))
code, summary = run_main(s, {"inputs": {"run_id": "500", "dry_run": False}})
check("main: a dispatch with a nightly run id does not re-run and exits 0", (s.reruns, code), ([], 0))
check("main: a dispatch with a nightly run id says why", "nothing done for run 500" in summary and "nightly.yml" in summary, True)
s = Stub(run=run_object(head_repo="someone/fork"))
code, summary = run_main(s, WORKFLOW_RUN_EVENT)
check("main: a fork run is not re-run and exits 0", (s.reruns, code), ([], 0))
check("main: a fork run's summary names the fork rule", "fork rule" in summary, True)
s = Stub(run=run_object(**NIGHTLY))
code, summary = run_main(s, {"workflow_run": {"id": RUN_ID, "conclusion": "failure", "run_attempt": 1}})
check("main: a nightly workflow_run event does not re-run", s.reruns, [])

# The re-run call itself is refused (a 403, a rejected token): the job must go red, unlike a failed read.
def refusing_rerun(repo, run_id):
    raise rr.FetchError("gh api exited 1: HTTP 403")


s = Stub()
with tempfile.TemporaryDirectory() as tmp:
    summary_path = os.path.join(tmp, "summary.md")
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        code = rr.main(["--event", event_file(tmp, WORKFLOW_RUN_EVENT), "--repo", REPO, "--summary", summary_path],
                       fetch=s.fetch, fetch_log=s.fetch_log, rerun=refusing_rerun)
    summary = open(summary_path, encoding="utf-8").read()
check("main: a refused re-run exits 1", code, 1)
check("main: a refused re-run is an error annotation", "::error" in buffer.getvalue(), True)
check("main: a refused re-run is in the summary", "was refused" in summary and "HTTP 403" in summary, True)

for bad in ("500; echo x", "50 0", "", "abc", "-5", "5e2"):
    s = Stub()
    code, summary = run_main(s, {"inputs": {"run_id": bad, "dry_run": False}})
    check(f"main: dispatch run id {bad!r} is refused before any call", (s.calls, s.reruns, code), ([], [], 0))
    check(f"main: dispatch run id {bad!r} writes a summary line", "nothing done" in summary, True)

s = Stub(log_error="gh api exited 1: HTTP 500")
code, summary = run_main(s, WORKFLOW_RUN_EVENT)
check("main: a failed read does not re-run and exits 0", (s.reruns, code), ([], 0))
check("main: a failed read is in the summary", "a GitHub call failed" in summary, True)

if failures:
    print(f"{len(failures)} check(s) failed:")
    print("\n".join(failures))
    sys.exit(1)
print("ci-runner-fault-rerun-test.py: all checks passed")
