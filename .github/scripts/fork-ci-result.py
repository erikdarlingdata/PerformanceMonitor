#!/usr/bin/env python3
"""fork-ci-result.py: decides whether the `CI result` commit status is written for a finished PR CI run of a fork pull request,
and with what state (#8188). Run by fork-ci-result.yml, in this repository's context, when a PR CI run completes or when a
maintainer dispatches it with a run id.

A pull request from a fork runs PR CI with a read-only token, so its CI verdict job cannot write `CI result`, the status the dev
branch rule requires, and the pull request stays blocked however green its checks are. This script reads the facts the verdict
needs from the GitHub API, never from anything the run produced: the run's `CI verdict` job conclusion, the open pull requests
whose head is the run's head commit, the files those pull requests change, whether a newer PR CI run exists for that head, the
pull request's reviews, and each approving reviewer's permission on this repository. It writes its decision to $GITHUB_OUTPUT;
the workflow's one write step reads it. The script itself never writes to GitHub.

The design limit, stated once: a fork's run builds and runs the fork's own tests, so its verdict is the fork's own by construction,
whatever the run executed. The relay therefore vouches for two things only: that the fork's own run concluded success, and that a
maintainer approved that exact commit. It does not vouch for the tests being honest. The guard list below keeps a fork from
rewriting what the verdict job or the build means; the approval keeps an unreviewed push from merging on its own green.

The decision, in order; the first rule that answers wins:
  1. the run is not a pull_request run of pr.yml, or its head repository is this repository: nothing to do, such a run writes
     its own status;
  2. the run's head commit is not a commit sha, the run names no head repository, or the run has not completed: nothing to do;
  3. the run has no `CI verdict` job, or that job was skipped or has no conclusion: nothing to do, the run itself would have
     written no status either (the plan asked for no work);
  4. no open pull request from that head repository and branch has the run's head commit as its head: the head moved, and the
     run for the new head writes the status;
  5. such a pull request changes a file its run executes, or reads to decide what runs (NOT_RELAYED_PREFIXES, NOT_RELAYED_NAMES
     and NOT_RELAYED_EXTENSIONS below), under the file's new name or, for a rename, its old one: the run executed the pull
     request's own copies, so its verdict says only what those copies chose to say, and this script does not vouch for it
     (merged by hand). The files list the API gives stops at FILES_LIST_MAX entries, so a pull request that reports more changed
     files than the list holds, or whose list reached that limit, is too large to relay and is merged by hand as well;
  6. a newer PR CI pull_request run exists for the same head repository, branch and head commit: it writes the status (the
     same rule the verdict job applies before it posts a failure);
  7. the `CI verdict` job's conclusion or the run's own conclusion is anything but success: failure. One exception (#11000): a run
     that concluded `failure` with a succeeded verdict job counts as passed when ci-forgive-cleanup-legs.sh, the script the
     verdict job runs, exits 0 for it (every failed test leg passed its tests and failed only in cleanup steps);
  8. a user with write, maintain or admin permission on this repository has an APPROVED review on that exact head commit, and
     that is the user's latest non-comment review of the commit: success. Otherwise pending, with a description that says a
     maintainer's approval of this commit is needed; after approving, a maintainer dispatches fork-ci-result.yml with the run id.
     A reviewer whose permission read answers 404 or 403 (a bot, or a login the token may not ask about) is no maintainer.

A read that fails raises FetchError: main() reports it and exits 1 with write=false, so nothing is written on a guess. The one
exception is the permission read's 404 or 403 above, which counts that review as no approval and lets the decision go on.

Usage: python -I .github/scripts/fork-ci-result.py --event "$GITHUB_EVENT_PATH" --github-output "$GITHUB_OUTPUT"
Checks: python -I .github/scripts/tests/fork-ci-result-test.py
"""
import argparse
import json
import os
import re
import subprocess
import sys
import time
from dataclasses import dataclass

VERDICT_JOB = "CI verdict"
PR_WORKFLOW = "pr.yml"
PR_WORKFLOW_PATH = ".github/workflows/" + PR_WORKFLOW
SHA_RE = re.compile(r"^[0-9a-fA-F]{40}$")
RUN_ID_RE = re.compile(r"^[0-9]{1,20}$")
FORGIVE_TRIES = 3  # #11023: forgive checks per decision
FORGIVE_WAIT_SECONDS = 5
# #11032: the relay job has timeout-minutes: 5 (fork-ci-result.yml). FORGIVE_TRIES runs of this long plus the waits between them
# (3 * 75 + 2 * 5 = 235 s) leave about a minute of the 300 s for the API reads and the status write. At the old 120 s the three
# tries and the waits (370 s) could outlast the job, which was then cancelled with no message to re-run it.
FORGIVE_RUN_TIMEOUT_SECONDS = 75
DESCRIPTION_MAX = 140  # a commit status description holds 140 characters
# The permissions that make a reviewer a maintainer: the collaborator permission endpoint's legacy `permission` (admin, write,
# read, none) and its `role_name` (admin, maintain, write, triage, read, or a custom role).
MAINTAINER_PERMISSIONS = frozenset({"admin", "write"})
MAINTAINER_ROLES = frozenset({"admin", "maintain", "write"})
# The files a PR CI run executes, or reads to decide what runs. A pull_request run takes the pull request's own copies, so a fork
# that changes one of these controls what its `CI verdict` job concludes or what the build does, and its run is not relayed. One
# list, read by _is_not_relayed: a prefix guards a tree; a name or an extension is guarded anywhere in the tree (the build
# auto-imports Directory.Build.props, Directory.Build.targets and Directory.Packages.props from every folder on the way up to a
# project, and the locked restore reads every packages.lock.json). Every comparison ignores case: the Windows legs check out
# onto a case-insensitive file system, where Darling/Tools/x.ps1 lands on Darling/tools/x.ps1.
NOT_RELAYED_PREFIXES = (
    ".github/",        # the workflows, the CI scripts and their tests, the path filters, the quarantine list and the CI history
    "Darling/tools/",  # fetch-pg-runtime.ps1 and fetch-pg-target.ps1, which the build and the test legs run
)
NOT_RELAYED_NAMES = (
    "global.json",              # the SDK version the build installs
    "nuget.config",             # the feeds the restore reads
    "packages.lock.json",       # the transitive closure the locked restore pins
    "xunit.runner.json",        # test host settings the runner reads from the test project's folder, which decide what runs
    "directory.build.props",    # auto-imported by every build (the extensions below cover these three too; named for the reader)
    "directory.build.targets",
    "directory.packages.props",
)
NOT_RELAYED_EXTENSIONS = (
    ".csproj",       # a project file decides what is built and which tests exist
    ".props",        # MSBuild imports
    ".targets",
    ".rsp",          # response files the compiler and MSBuild read
    ".runsettings",  # test host settings
)
_NOT_RELAYED_PREFIXES_LOWER = tuple(prefix.lower() for prefix in NOT_RELAYED_PREFIXES)
# The pulls files endpoint lists at most this many files, whatever the page size. A list this long may have been cut short, so a
# guarded file could sit past its end, and the pull request is not relayed.
FILES_LIST_MAX = 3000


HTTP_STATUS_RE = re.compile(r"\(HTTP (\d{3})\)")
# The permission read alone treats these as "not a collaborator": a bot's login is no collaborator (404), and a login the token
# may not ask about answers 403. Such a review counts for nothing; every other error on any read fails closed.
NOT_A_COLLABORATOR_STATUSES = frozenset({403, 404})


class FetchError(Exception):
    """A GitHub API read that did not answer. status is the HTTP status when gh's message named one, else None."""

    def __init__(self, message: str, status: "int | None" = None):
        super().__init__(message)
        self.status = status


def http_status_of(stderr: str) -> "int | None":
    """The HTTP status in a gh error message such as `gh: Not Found (HTTP 404)`, or None when it names none."""
    found = HTTP_STATUS_RE.search(stderr or "")
    return int(found.group(1)) if found else None


@dataclass(frozen=True)
class Decision:
    write: bool
    state: str = ""  # success | failure | pending
    description: str = ""
    sha: str = ""
    run_id: str = ""
    reason: str = ""
    fail: bool = False  # #11023: no status is written, but the relay job must fail so the gap shows


def skip(reason: str) -> Decision:
    return Decision(write=False, reason=reason)


def gh_api_command(path: str, params: "dict[str, str] | None", paginate: bool) -> "list[str]":
    """The argument list of a read-only `gh api` call: GET, every parameter as its own `-f key=value` argument (gh URL-encodes
    it), --paginate when asked. A list, so no value is ever read by a shell."""
    cmd = ["gh", "api", "-X", "GET", path]
    if paginate:
        cmd += ["--paginate", "--slurp"]
    for key, value in (params or {}).items():
        cmd += ["-f", f"{key}={value}"]
    return cmd


def gh_fetch(path: str, params: "dict[str, str] | None" = None, paginate: bool = False):
    """GET through gh api and return the parsed JSON. With paginate, the pages are one flat list."""
    try:
        done = subprocess.run(gh_api_command(path, params, paginate), capture_output=True, text=True, check=False)
    except OSError as exc:
        raise FetchError(f"{path}: gh could not be started ({exc})") from exc
    if done.returncode != 0:
        raise FetchError(f"{path}: gh api exited {done.returncode}: {done.stderr.strip()[:300]}", status=http_status_of(done.stderr))
    try:
        data = json.loads(done.stdout)
    except ValueError as exc:
        raise FetchError(f"{path}: the answer is not JSON ({exc})") from exc
    if paginate:
        flat = []
        for page in data if isinstance(data, list) else [data]:
            flat.extend(page if isinstance(page, list) else [page])
        return flat
    return data


def _verdict_conclusion(repo: str, run_id, attempt, fetch) -> "str | None":
    # #11015: the jobs of ONE attempt, the same attempt the forgive script reads, so a slow relay never pairs one attempt's verdict
    # with another attempt's legs.
    jobs = (fetch(f"repos/{repo}/actions/runs/{run_id}/attempts/{attempt}/jobs", {"per_page": "100"}) or {}).get("jobs") or []
    for job in jobs:
        if job.get("name") == VERDICT_JOB:
            return job.get("conclusion")
    return None


def _pulls_at_head(repo: str, owner: str, branch: str, head_repo: str, sha: str, fetch) -> "list[int]":
    pulls = fetch(f"repos/{repo}/pulls", {"state": "open", "head": f"{owner}:{branch}", "per_page": "100"}, paginate=True) or []
    out = []
    for pr in pulls:
        head = pr.get("head") or {}
        if (head.get("sha") or "").lower() == sha.lower() and (head.get("repo") or {}).get("full_name") == head_repo:
            out.append(pr.get("number"))
    return out


def _is_not_relayed(path: str) -> bool:
    """True for a path the run executes or reads to decide what runs: a guarded tree by prefix, a guarded name or extension
    anywhere in the tree, each compared without regard to case."""
    lower = path.lower()
    if lower.startswith(_NOT_RELAYED_PREFIXES_LOWER):
        return True
    base = os.path.basename(lower)
    return base in NOT_RELAYED_NAMES or os.path.splitext(base)[1] in NOT_RELAYED_EXTENSIONS


def _not_relayed_reason(repo: str, number, fetch) -> "str | None":
    """Why the pull request's run is not relayed, or None. The pull request object's changed_files count is read first, then the
    files list: a list shorter than the count, or one that reached FILES_LIST_MAX, may be missing a guarded file, and a pull
    request that reports no count cannot be known to be listed in full, so each of those fails closed. Otherwise the first entry
    the run executes or reads to decide what runs, under its name (filename: an added, modified or removed file, with or without
    a patch) or its old name (previous_filename: a rename or a copy, where the old path is the one that leaves the build)."""
    count = (fetch(f"repos/{repo}/pulls/{number}") or {}).get("changed_files")
    files = fetch(f"repos/{repo}/pulls/{number}/files", {"per_page": "100"}, paginate=True) or []
    if not isinstance(count, int):
        return (f"pull request #{number} reports no changed-file count, so its files list cannot be known to be complete; the run is "
                "not relayed and the pull request is merged by hand")
    if count > len(files) or len(files) >= FILES_LIST_MAX:
        return (f"pull request #{number} changes {count} files and the files list holds {len(files)} (the API lists at most "
                f"{FILES_LIST_MAX}), so a file its run executes could be unlisted; the pull request is too large to relay and is "
                "merged by hand")
    for entry in files:
        for name in (entry.get("filename"), entry.get("previous_filename")):
            if name and _is_not_relayed(name):
                return (f"pull request #{number} changes {name}, a file its run executes or reads to decide what runs, so the run's "
                        "verdict is the pull request's own and is not relayed; such a pull request is merged by hand")
    return None


def _newer_run(repo: str, branch: str, head_repo: str, sha: str, run_id, fetch) -> "int | None":
    """The newest pr.yml pull_request run of this head repository, branch and head commit with a higher id, or None. Filtered by
    head_sha and paginated, so a crowd of runs under the same branch name from other forks cannot push the real one off the page."""
    runs = fetch(f"repos/{repo}/actions/workflows/{PR_WORKFLOW}/runs",
                 {"event": "pull_request", "branch": branch, "head_sha": sha, "per_page": "100"}, paginate=True) or []
    # paginated, the answer is one object per page; a single object is one page
    entries = []
    for page in (runs if isinstance(runs, list) else [runs]):
        entries.extend((page.get("workflow_runs") or []) if isinstance(page, dict) else [])
    newer = [int(r["id"]) for r in entries
             if int(r.get("id") or 0) > int(run_id) and (r.get("head_repository") or {}).get("full_name") == head_repo]
    return max(newer) if newer else None


def _maintainer_approved(repo: str, number, sha: str, fetch) -> "str | None":
    """The login of a maintainer whose latest non-comment review of this exact commit is APPROVED, or None. A COMMENTED or
    PENDING review changes nothing; CHANGES_REQUESTED or DISMISSED after an approval withdraws it. Reviews of other commits do
    not count either way: a push after an approval needs a new approval. The permission is read only for approving reviewers; a
    reviewer the read answers 404 or 403 for (a bot, or a login the token may not ask about) is no maintainer and the decision
    goes on, while any other error fails closed as every read does."""
    reviews = fetch(f"repos/{repo}/pulls/{number}/reviews", {"per_page": "100"}, paginate=True) or []
    latest: "dict[str, tuple[str, str]]" = {}
    for review in reviews:
        if (review.get("commit_id") or "").lower() != sha.lower():
            continue
        state = (review.get("state") or "").upper()
        if state in ("COMMENTED", "PENDING"):
            continue
        login = (review.get("user") or {}).get("login")
        if not login:
            continue
        stamp = review.get("submitted_at") or ""
        if login not in latest or stamp >= latest[login][0]:
            latest[login] = (stamp, state)
    for login, (_, state) in latest.items():
        if state != "APPROVED":
            continue
        try:
            permission = fetch(f"repos/{repo}/collaborators/{login}/permission") or {}
        except FetchError as exc:
            if exc.status in NOT_A_COLLABORATOR_STATUSES:
                continue
            raise
        if (permission.get("permission") or "") in MAINTAINER_PERMISSIONS or (permission.get("role_name") or "") in MAINTAINER_ROLES:
            return login
    return None


def _run_of(event: dict, repo: str, fetch) -> "tuple[dict | None, str]":
    """The run to decide for: the workflow_run payload, or on a dispatch the run named by the run_id input, read from the API.
    The second value is the reason when there is none."""
    run = event.get("workflow_run")
    if run is not None:
        return run, ""
    run_id = str((event.get("inputs") or {}).get("run_id") or "")
    if not run_id:
        return None, "the event carries neither a workflow run nor a run_id input"
    if not RUN_ID_RE.match(run_id):
        return None, "the run_id input is not a run id"
    return fetch(f"repos/{repo}/actions/runs/{run_id}") or {}, ""


def forgives_failed_legs(repo: str, run_id: str, attempt) -> "bool | None":
    """#11000: True when ci-forgive-cleanup-legs.sh, which pr.yml's verdict job runs on the same jobs, exits 0 for this run
    attempt: every failed test leg passed its tests and failed only in cleanup steps. The script reads the jobs API itself, with
    the token already in GH_TOKEN. Exit 1 is "checked, not forgiven": False.
    #11015: None is "could not check" (the script exited 2 or anything but 0 and 1, or could not run), and the caller writes no
    status then, so a transient API error cannot put a failure over a run that was already green."""
    script_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ci-forgive-cleanup-legs.sh")
    env = dict(os.environ, GITHUB_REPOSITORY=repo, GITHUB_RUN_ID=run_id, GITHUB_RUN_ATTEMPT=str(attempt))
    try:
        code = subprocess.run(["bash", script_path], env=env, timeout=FORGIVE_RUN_TIMEOUT_SECONDS).returncode
    except (OSError, subprocess.SubprocessError):
        return None
    return {0: True, 1: False}.get(code)


def decide(event: dict, fetch, forgive=forgives_failed_legs, sleep=time.sleep) -> Decision:
    """The decision for one event payload (workflow_run, or workflow_dispatch with a run_id input). fetch(path, params=None,
    paginate=False) answers a GitHub API GET with parsed JSON or raises FetchError; the rules that need no fact of GitHub's
    run first and read nothing. forgive(repo, run_id, attempt) answers whether the run's failed legs are forgiven (#11000).
    sleep(seconds) is the wait between forgive checks (#11023), injectable so a check does not wait.

    #11023: the attempt check inside _decide runs near the start, and the reads and the forgive script after it take time. A relay
    of attempt 1 that stalls until attempt 2 has finished and posted would write its result over attempt 2's. So the run's current
    attempt is read once more here, after every rule has answered, and a decision that would write a status or fail the job is
    dropped when the attempt moved. #11032: the same holds for a dispatch, whose run was read from the API at the start: the
    attempt of that read is the one compared, so a re-run that started after it and posted first is not overwritten."""
    repo = (event.get("repository") or {}).get("full_name") or ""
    run, why = _run_of(event, repo, fetch)
    if run is None:
        return skip(why)
    decision = _decide(event, repo, run, fetch, forgive, sleep)
    if not (decision.write or decision.fail):
        return decision
    attempt = run.get("run_attempt")
    current = (fetch(f"repos/{repo}/actions/runs/{run.get('id')}") or {}).get("run_attempt")
    if current != attempt:
        return skip(f"the event is for attempt {attempt}, but the run moved to attempt {current} while this relay ran, "
                    "and the later attempt's event relays its result")
    return decision


def _decide(event: dict, repo: str, run: dict, fetch, forgive, sleep) -> Decision:
    run_event = run.get("event")
    if run_event != "pull_request":
        return skip(f"the run is a {run_event} run, not a pull request run")
    if (run.get("path") or "") != PR_WORKFLOW_PATH:
        return skip(f"the run is of {run.get('path')}, not of {PR_WORKFLOW_PATH}")
    head_repository = run.get("head_repository") or {}
    head_repo = head_repository.get("full_name")
    if not head_repo:
        return skip("the run names no head repository")
    if head_repo == repo:
        return skip("the pull request is from this repository, so its own run writes CI result")
    sha = run.get("head_sha") or ""
    if not SHA_RE.match(sha):
        return skip("the run's head commit is not a commit sha")
    run_conclusion = run.get("conclusion")
    if not run_conclusion:
        return skip("the run has not completed")
    owner = (head_repository.get("owner") or {}).get("login") or head_repo.split("/")[0]
    branch = run.get("head_branch") or ""
    run_id = str(run.get("id"))

    # #11015: one attempt for the verdict read and the forgive script. A workflow_run event carries the attempt that completed, and
    # a re-run since then makes the run's current attempt a later one, whose own event relays its result, so a relay of the older
    # attempt writes nothing. (A dispatch's run was just read from the API, so its attempt is the current one.)
    attempt = run.get("run_attempt")
    if attempt is None:
        return skip("the run names no run attempt")
    if event.get("workflow_run") is not None:
        current = (fetch(f"repos/{repo}/actions/runs/{run_id}") or {}).get("run_attempt")
        if current != attempt:
            return skip(f"the event is for attempt {attempt}, but the run is on attempt {current}, and the later attempt's event relays its result")

    conclusion = _verdict_conclusion(repo, run_id, attempt, fetch)
    if conclusion in (None, "skipped"):
        return skip(f"the run has no {VERDICT_JOB} conclusion (the job is missing, skipped or unfinished), so it writes no status")

    numbers = _pulls_at_head(repo, owner, branch, head_repo, sha, fetch)
    if not numbers:
        return skip(f"no open pull request from {head_repo}:{branch} has {sha[:9]} as its head, so the head moved or the pull request closed")

    for number in numbers:
        why = _not_relayed_reason(repo, number, fetch)
        if why:
            return skip(why)

    newer = _newer_run(repo, branch, head_repo, sha, run_id, fetch)
    if newer is not None:
        return skip(f"a newer PR CI run ({newer}) exists for {head_repo}:{branch} at {sha[:9]}, and it writes CI result")

    if conclusion != "success":
        return Decision(write=True, state="failure", description=f"CI failed: {VERDICT_JOB} {conclusion}"[:DESCRIPTION_MAX], sha=sha,
                        run_id=run_id, reason=f"{VERDICT_JOB} concluded {conclusion}")
    # #11000: pr.yml's verdict job counts the matrix as passed when every failed leg passed its tests and failed only in cleanup
    # steps (#10970). The run still concludes failure then, so the same script decides it here, and a run it does not forgive
    # keeps the failure.
    if run_conclusion == "failure":
        # #11023: a jobs API error is usually one bad answer, so ask up to FORGIVE_TRIES times, FORGIVE_WAIT_SECONDS apart.
        forgiven = None
        for tried in range(FORGIVE_TRIES):
            if tried:
                sleep(FORGIVE_WAIT_SECONDS)
            forgiven = forgive(repo, run_id, attempt)
            if forgiven is not None:
                break
        if forgiven is None:
            # #11015: the check could not run (a jobs API error), so nothing is known: a repeat relay of a run that was already
            # green must not write a failure over it. #11023: on a first relay that leaves the pull request with no status at
            # all, so the job fails and says to run it again.
            return Decision(write=False, fail=True, run_id=run_id,
                            reason=f"the failed legs could not be checked after {FORGIVE_TRIES} tries "
                                   "(ci-forgive-cleanup-legs.sh did not answer), so no status is written: "
                                   "re-run the \"PR CI fork result\" job for this run")
        if forgiven:
            run_conclusion = "success"
    if run_conclusion != "success":
        return Decision(write=True, state="failure", description=f"CI failed: the run concluded {run_conclusion}"[:DESCRIPTION_MAX],
                        sha=sha, run_id=run_id, reason=f"the run concluded {run_conclusion} although {VERDICT_JOB} succeeded")

    for number in numbers:
        approver = _maintainer_approved(repo, number, sha, fetch)
        if approver:
            return Decision(write=True, state="success", description="CI passed", sha=sha, run_id=run_id,
                            reason=f"{VERDICT_JOB} succeeded and {approver} approved {sha[:9]} on pull request #{number}")
    return Decision(write=True, state="pending", sha=sha, run_id=run_id,
                    description="CI passed. A maintainer's approval of this commit is needed; then dispatch PR CI fork result with the run id.",
                    reason=f"{VERDICT_JOB} succeeded, but no maintainer has approved {sha[:9]} on the pull request")


def write_output(decision: Decision, path: str) -> None:
    """The `key=value` lines the workflow's write step reads: write, state, description, sha, run_id, reason. The description and
    the reason are this script's own text and hold no line breaks."""
    lines = {
        "write": "true" if decision.write else "false",
        "state": decision.state,
        "description": decision.description.replace("\n", " ")[:DESCRIPTION_MAX],
        "sha": decision.sha,
        "run_id": decision.run_id,
        "reason": decision.reason.replace("\n", " "),
    }
    with open(path, "a", encoding="utf-8", newline="\n") as fh:
        for key, value in lines.items():
            fh.write(f"{key}={value}\n")


def main(argv: "list[str] | None" = None, fetch=gh_fetch, forgive=forgives_failed_legs, sleep=time.sleep) -> int:
    parser = argparse.ArgumentParser(description="Decide the CI result status of a fork pull request's finished PR CI run.")
    parser.add_argument("--event", required=True, help="the event payload ($GITHUB_EVENT_PATH): workflow_run, or workflow_dispatch with run_id")
    parser.add_argument("--github-output", required=True, help="where the decision's key=value lines go ($GITHUB_OUTPUT)")
    args = parser.parse_args(argv)
    with open(args.event, encoding="utf-8") as fh:
        event = json.load(fh)
    try:
        decision = decide(event, fetch, forgive, sleep)
    except FetchError as exc:
        write_output(skip(f"a read failed: {exc}"), args.github_output)
        print(f"::error title=CI result not relayed::A GitHub API read failed, so nothing is written: {exc}")
        return 1
    write_output(decision, args.github_output)
    if decision.fail:
        print(f"::error title=CI result not relayed::{decision.reason}")
        return 1
    if decision.write:
        print(f"CI result will be set to {decision.state} on {decision.sha}: {decision.reason}")
    else:
        print(f"::notice title=CI result not relayed::{decision.reason}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
