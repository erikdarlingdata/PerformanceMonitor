#!/usr/bin/env python3
"""What an earlier finished run of the same pull request already tested (#13072), for ci-plan.py --repeat (its rule 12).

Two outputs, both for a pull request into dev only:
  <class-lists-dir>/pr-patch.json  what THIS run tests: for each file of the pull request a hash of its patch against dev. The next
                                   run compares its own patch with it. Uploaded with the class lists (artifact ci-class-lists).
  repeat.json                      {"use": true, "run_id", "passed", "failed", "changed", "gone", "earlier", "old_symbols"} read from the newest
                                   earlier run that finished, or {"use": false, "why": "..."}.

Any missing or unreadable piece is "use": false, and the plan then runs every class it picks. The exit code is always 0.
Standard library only."""
from __future__ import annotations

import argparse
import concurrent.futures
import datetime
import hashlib
import importlib.util
import io
import json
import os
import re
import subprocess
import sys
import time
import urllib.parse
import xml.etree.ElementTree as ET
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
GH = ["gh"]  # the tests put a fake here
FORMAT = 1
TIME_LIMIT_SECONDS = 60
MAX_RUNS_LOOKED_AT = 5
FULL_LABEL = "full-ci"
SUITES = ("darling", "lite")
# A leg that hits its step timeout (37 minutes in pr.yml) is interrupted, and xUnit can then write a whole XML file that holds only some of a
# class's tests. A leg takes about 10 minutes, so nothing a leg this long says it passed is relied on.
LONG_LEG_SECONDS = 30 * 60
TIMING_XML = re.compile(r"(?:^|/)(darling|lite)-timing-[^/]+-a(\d+)\.xml$")
LEG_ARTIFACT = re.compile(r"^ci-test-results-(\d+)$")
LEG_JOB = re.compile(r"^Test leg (\d+)/\d+$")


class NotUsed(Exception):
    """The earlier run cannot be relied on; the text says why."""


def _load_ci_select():
    spec = importlib.util.spec_from_file_location("ci_select", os.path.join(HERE, "ci-select.py"))
    mod = importlib.util.module_from_spec(spec)
    sys.modules["ci_select"] = mod
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------------------------------------
# What this run tests.
# ---------------------------------------------------------------------------------------------------------
def patch_entries(diff: bytes) -> "dict[str, dict]":
    """{path: {base, head, patch}} of a `git diff --full-index --no-renames`: the two blob ids, and a hash of the patch without the
    `index` line and the @@ line numbers, which a merge of dev moves. Raises on a header it cannot read (a quoted path)."""
    files: "dict[str, dict]" = {}
    entry: "dict | None" = None
    digest = None
    in_header = False
    for line in diff.split(b"\n"):
        if line.startswith(b"diff --git "):
            names = line[len(b"diff --git "):]
            half = (len(names) - 1) // 2
            old, new = names[:half], names[half + 1:]
            if not old.startswith(b"a/") or not new.startswith(b"b/") or old[2:] != new[2:]:
                raise ValueError(f"unreadable diff header: {names[:120]!r}")
            digest = hashlib.sha256()
            entry = {"base": "", "head": "", "patch": digest, "binary": False}
            files[new[2:].decode("utf-8")] = entry
            in_header = True
            continue
        if entry is None:
            if line:
                raise ValueError("the diff does not start with a file header")
            continue
        if in_header and line.startswith(b"index "):
            entry["base"], entry["head"] = line.split()[1].decode("ascii").split("..")
            continue
        if line.startswith(b"@@ "):
            in_header = False
            line = b"@@" + line.split(b"@@", 2)[2]
        elif in_header and line.startswith(b"Binary files "):
            entry["binary"] = True
        digest.update(line + b"\n")
    for e in files.values():
        e["patch"] = e["patch"].hexdigest()
    return files


def same_patch(old: dict, new: dict) -> bool:
    """True when the pull request's own change of the file is the one the earlier run tested. When dev did not touch the file, only the same
    content is the same change: a hash without line numbers cannot see lines moved inside a file. The patch of a binary file does not show its
    bytes, so with another base it always counts as changed."""
    if old["base"] == new["base"]:
        return old["head"] == new["head"] and old["patch"] == new["patch"]
    return old["patch"] == new["patch"] and not new["binary"]


def map_stamp(cs, path: str) -> dict:
    loaded = cs.load_map(path) if path and os.path.isfile(path) else None
    loaded = loaded if isinstance(loaded, dict) else {}
    return {"sha": loaded.get("sha"), "built_at": loaded.get("built_at")}


def build_patch(cs, root: str, pr: str, base: str, head_sha: str, map_path: str) -> dict:
    """pr-patch.json of this checkout, the pull request's merge commit. `symbols` is the diff text ci-plan.py reads names from: a name the
    next push takes back is no longer in that push's diff against dev, so the next plan reads both texts."""
    if cs._git(root, "rev-parse", "-q", "--verify", "HEAD^2") is None:
        raise ValueError("the checkout is not the pull request's merge commit")
    # Three context lines, not none: with the line numbers left out, they are what shows a hunk moved in a file dev changed too.
    diff = subprocess.run(["git", "-c", "diff.noprefix=false", "-c", "diff.mnemonicPrefix=false", "diff", "-U3", "--no-renames",
                           "--full-index", "--no-color", "--no-ext-diff", "--no-textconv", "HEAD^1", "HEAD"],
                          cwd=root, capture_output=True, timeout=300, check=True).stdout
    symbols = cs.symbol_diff_text(root, "HEAD^1", "HEAD")
    if symbols is None:
        raise ValueError("the pull request's diff could not be read")
    return {"format": FORMAT, "pr": str(pr), "base": base, "head_sha": head_sha, "map": map_stamp(cs, map_path),
            "files": patch_entries(diff), "symbols": symbols}


# ---------------------------------------------------------------------------------------------------------
# What the earlier run tested.
# ---------------------------------------------------------------------------------------------------------
def gh_api(path: str, deadline: float) -> bytes:
    left = deadline - time.monotonic()
    try:
        if left <= 0:
            raise subprocess.TimeoutExpired("gh", 0)
        got = subprocess.run([*GH, "api", path], capture_output=True, timeout=left, check=False)
    except subprocess.TimeoutExpired:
        raise NotUsed(f"the earlier run could not be read within {TIME_LIMIT_SECONDS} seconds") from None
    if got.returncode != 0:
        raise NotUsed(f"a GitHub read failed ({got.stderr.decode('utf-8', 'replace').strip()[:120]})")
    return got.stdout


def pick_run(runs: "list[dict]", repo: str, head_ref: str, pr: str, run_id: int) -> dict:
    """The newest run before this one, of the same pull request, that concluded success or failure."""
    looked = 0
    for r in sorted(runs, key=lambda r: r["id"], reverse=True):
        if r["id"] >= run_id or r["status"] != "completed" or r["event"] != "pull_request" or r["head_branch"] != head_ref:
            continue
        if ((r.get("head_repository") or {}).get("full_name")) != repo:
            continue
        # A branch name can be used again by a later pull request. GitHub leaves the list empty for a closed one.
        numbers = [str(p.get("number")) for p in r.get("pull_requests") or []]
        if numbers and pr not in numbers:
            continue
        looked += 1
        if looked > MAX_RUNS_LOOKED_AT:
            break
        if r["conclusion"] in ("success", "failure"):
            return r
    raise NotUsed("no earlier run of this pull request finished")


def simple_name(type_name: str) -> str:
    """The name the class lists use: run-ci-leg.ps1's Select-ByKey splits the same way."""
    return re.split(r"[.+/]", type_name)[-1]


def read_leg(blob: bytes) -> "tuple[dict[str, set[str]], dict[str, set[str]]]":
    """(passed, failed), each {suite: simple class names}, of one leg's results artifact. Raises on an XML that does not parse whole."""
    passed: "dict[str, set[str]]" = {s: set() for s in SUITES}
    failed: "dict[str, set[str]]" = {s: set() for s in SUITES}
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        found = [(int(m.group(2)), m.group(1), n) for n in z.namelist() if (m := TIMING_XML.search(n.replace("\\", "/")))]
        newest = max((a for a, _s, _n in found), default=0)
        for attempt, suite, name in found:
            if attempt != newest:
                continue
            root = ET.fromstring(z.read(name))
            for assembly in root.iter("assembly"):
                clean = assembly.get("errors") == "0"
                for test in assembly.iter("test"):
                    cls, result = simple_name(test.attrib["type"]), test.attrib["result"]
                    if result == "Pass":
                        if clean:
                            passed[suite].add(cls)
                    elif result not in ("Skip", "NotRun"):
                        failed[suite].add(cls)
    for s in SUITES:
        passed[s] -= failed[s]
    return passed, failed


def _when(text: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))


def leg_is_trusted(job: "dict | None", artifact: dict, any_failed: bool) -> bool:
    """Whether the classes a leg's results show as passed count. No for a leg that was interrupted, for results an earlier attempt of the leg
    left behind, and for a leg that failed though no test of it did (a crashed test process): what broke is then unknown."""
    if job is None or job.get("conclusion") not in ("success", "failure"):
        return False
    started, ended = _when(job["started_at"]), _when(job["completed_at"])
    if (ended - started).total_seconds() >= LONG_LEG_SECONDS or _when(artifact["created_at"]) < started:
        return False
    return job["conclusion"] == "success" or any_failed


def read_lists(blob: bytes) -> "tuple[dict, dict[str, set[str]], set[str]]":
    """(pr-patch.json, {suite: carried classes}, classes with a quarantined test) of the run's ci-class-lists artifact."""
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        names = set(z.namelist())
        if "pr-patch.json" not in names:
            raise NotUsed("it did not record what it tested (no pr-patch.json)")

        def lines(name: str) -> "set[str]":
            return set(z.read(name).decode("utf-8").split()) if name in names else set()
        return json.loads(z.read("pr-patch.json")), {s: lines(f"carried-{s}.txt") for s in SUITES}, lines("quarantined.txt")


def read_run(run: dict, repo: str, pr: str, patch: dict, deadline: float) -> dict:
    """repeat.json for the earlier run `run`."""
    base = f"repos/{repo}/actions/runs/{run['id']}"
    listing = json.loads(gh_api(f"{base}/artifacts?per_page=100", deadline))
    jobs = json.loads(gh_api(f"{base}/jobs?filter=latest&per_page=100", deadline))
    if listing["total_count"] > len(listing["artifacts"]) or jobs["total_count"] > len(jobs["jobs"]):
        raise NotUsed("its artifact or job list is longer than one page")
    wanted: "dict[str, dict]" = {}
    for a in sorted(listing["artifacts"], key=lambda a: a["id"]):  # the newest of one name stays
        if a["name"] == "ci-class-lists" or LEG_ARTIFACT.match(a["name"]):
            wanted[a["name"]] = a
    if "ci-class-lists" not in wanted:
        raise NotUsed("it has no class lists artifact")
    if any(a["expired"] for a in wanted.values()):
        raise NotUsed("its artifacts have expired")
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(wanted)) as pool:
        got = {n: pool.submit(gh_api, f"repos/{repo}/actions/artifacts/{a['id']}/zip", deadline) for n, a in wanted.items()}
        blobs = {n: f.result() for n, f in got.items()}

    old, passed, quarantined = read_lists(blobs.pop("ci-class-lists"))
    if (old["format"], old["pr"], old["base"], old["head_sha"]) != (FORMAT, pr, "dev", run["head_sha"]):
        raise NotUsed("its record is of another pull request, base or commit")
    leg_jobs = {m.group(1): j for j in jobs["jobs"] if (m := LEG_JOB.match(j["name"]))}
    failed: "dict[str, set[str]]" = {s: set() for s in SUITES}
    for name, blob in blobs.items():
        ok, bad = read_leg(blob)
        trusted = leg_is_trusted(leg_jobs.get(LEG_ARTIFACT.match(name).group(1)), wanted[name], any(bad.values()))
        for s in SUITES:
            failed[s] |= bad[s]
            if trusted:
                passed[s] |= ok[s]
    was, now = old["files"], patch["files"]
    changed = sorted(f for f in now if f not in was or not same_patch(was[f], now[f]))
    return {"use": True, "run_id": run["id"],
            # A run leaves a quarantined test out, so its class was not tested whole.
            "passed": {s: sorted(passed[s] - failed[s] - quarantined) for s in SUITES},
            "failed": {s: sorted(failed[s]) for s in SUITES},
            "changed": changed, "gone": sorted(set(was) - set(now)), "earlier": sorted(was),
            "old_symbols": old["symbols"]}


def find_repeat(args: argparse.Namespace, patch: "dict | None") -> dict:
    labels = json.loads(args.labels or "[]") or []
    if FULL_LABEL in labels:
        raise NotUsed(f"the pull request has the label {FULL_LABEL}")
    if not args.head_repo or args.head_repo != args.repo:
        raise NotUsed("the pull request comes from a fork")
    if args.base != "dev":
        raise NotUsed("the pull request is not into dev")
    if patch is None:
        raise NotUsed("this run's own change could not be recorded")
    deadline = time.monotonic() + TIME_LIMIT_SECONDS
    branch = urllib.parse.quote(args.head_ref, safe="")
    runs = json.loads(gh_api(f"repos/{args.repo}/actions/workflows/pr.yml/runs?event=pull_request&branch={branch}&per_page=30", deadline))
    run = pick_run(runs["workflow_runs"], args.repo, args.head_ref, args.pr, int(args.run_id))
    try:
        return read_run(run, args.repo, args.pr, patch, deadline)
    except NotUsed as exc:
        raise NotUsed(f"run {run['id']} is not relied on, {exc}") from None


def main(argv: "list[str]") -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--repo", required=True)
    ap.add_argument("--pr", required=True)
    ap.add_argument("--run-id", required=True, help="this run: only runs before it are read")
    ap.add_argument("--base", required=True)
    ap.add_argument("--head-ref", required=True)
    ap.add_argument("--head-repo", default="", help="the repository the head branch is in")
    ap.add_argument("--head-sha", default="")
    ap.add_argument("--labels", default="", help="a JSON array")
    ap.add_argument("--map", default="")
    ap.add_argument("--root", default=".")
    ap.add_argument("--class-lists-dir", default="ci-class-lists")
    ap.add_argument("--out", default="repeat.json")
    ap.add_argument("--github-output", default="", help="gets pr_patch=true when pr-patch.json was written")
    args = ap.parse_args(argv)

    patch = None
    if args.base == "dev":
        try:
            patch = build_patch(_load_ci_select(), args.root, args.pr, args.base, args.head_sha, args.map)
            os.makedirs(args.class_lists_dir, exist_ok=True)
            with open(os.path.join(args.class_lists_dir, "pr-patch.json"), "w", encoding="utf-8", newline="\n") as fh:
                json.dump(patch, fh)
            if args.github_output:
                with open(args.github_output, "a", encoding="utf-8", newline="\n") as fh:
                    fh.write("pr_patch=true\n")
        except Exception as exc:  # the plan job never fails for this record
            patch = None
            print(f"::warning title=Pull request record (#13072)::pr-patch.json was not written ({type(exc).__name__}: {str(exc)[:120]}).")
    try:
        result = find_repeat(args, patch)
    except NotUsed as exc:
        result = {"use": False, "why": str(exc)}
    except Exception as exc:  # anything unreadable is today's plan
        result = {"use": False, "why": f"the earlier run could not be read ({type(exc).__name__})"}
    with open(args.out, "w", encoding="utf-8", newline="\n") as fh:
        json.dump(result, fh)
    if result["use"]:
        print(f"repeat (#13072): run {result['run_id']}, passed {sum(map(len, result['passed'].values()))}, "
              f"failed {sum(map(len, result['failed'].values()))}, files changed since {len(result['changed'])}")
    else:
        print(f"repeat (#13072): not used, {result['why']}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
