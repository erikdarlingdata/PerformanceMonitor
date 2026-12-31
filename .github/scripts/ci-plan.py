#!/usr/bin/env python3
"""The plan job of the pull-request workflow pr.yml (#6656): what a run does, from the event and the changed files.

Inputs: the event (pull_request, push or workflow_dispatch), the base branch, the head branch, the labels and
the changed file list. Outputs, as `key=value` lines (stdout, and $GITHUB_OUTPUT when --github-output is given):

  run              true when the run does any work; false for a merge-train PR
  full_suite       true when every class of both suites runs (areas all). pr.yml sets the `CI full suite` commit status on a dev
                   run that says so (#7819): the hourly workflow_dispatch run. A push is never one (#10785): it plans no legs
  outcome          run | train-blocked  (train-blocked: the verdict job must fail, see below)
  why              one plain sentence for the job log
  areas            docs-only | darling | lite | all | none | classes
  leg_areas        what the test legs run by: `areas`, or `classes` when rule 12 left classes out (#13072). Only the legs and the leg plan
                   read it: the other jobs decide by `areas`, which stays the whole pull request's answer
  darling_scope    full | reads-lite | classes | none   (reads-lite: the Stage=Guard classes plus the classes that read a Lite file)
  lite_scope       full | reads | classes | none        (reads: the Lite classes that read a Darling file)
                   classes: only the test classes the pull request changed (#6734), named in darling_classes and lite_classes
  darling_classes  comma list of simple class names, set when darling_scope is classes
  lite_classes     comma list of simple class names, set when lite_scope is classes
                   plan() returns both lists. The command line writes each as a file of one name a line when it is given
                   --class-lists-dir (#7734): darling-classes.txt and lite-classes.txt, and the outputs say class_lists=true
                   and the two counts instead of the lists. A Windows environment variable holds 32,767 characters, so a
                   list as an output and an environment variable stopped at about 980 Darling classes; a file has no limit.
  build            true when the shared test build is needed (any run that is not docs-only)
  test_minutes     estimated test time of the selected classes, in minutes
  legs             a pull request: N = ceil(test_minutes / MINUTES_PER_LEG), at most MAX_LEGS; a dispatch that runs every
                   area: the same, at least DEV_PUSH_MIN_LEGS and at most DEV_PUSH_MAX_LEGS; 0 for a dev push (#10785: areas and the
                   scopes still say what the push would pick, but no leg runs it, and the class lists are empty); 0 when nothing runs
  legs_json        [1, 2, ..., N], for the test job's matrix
  actionlint       true when a workflow file changed
  check_web_js     true when a dashboard JavaScript file changed
  script_tests     true when the script-tests job runs the Python script tests of .github/scripts/tests (#7743, #10424): a pull request or push that
                   changes any file under .github/scripts/, in SCRIPT_TOOL_FILES or under .github/workflows/, whatever else the change
                   touches and whatever areas the plan picks, and a run that is not a pull request and plans every area (a dev push the
                   map cannot narrow, the hourly dispatch), which catches merges nobody ran together. A pull request that plans every
                   area for a product file runs no script test (#10424). The job is pr.yml's script-tests, beside the build and the legs (#10698)
  self_test_darling, self_test_lite, self_test_note
                   the map-selected self-test leg's class lists and a sentence on where they came from (#7743; empty unless the
                   change touches a selection or leg script). With --class-lists-dir they are files, see write_leg_extras.
  pg_old_targets   true when a pull request changed a file the old-PostgreSQL-target job covers (#6985, PG_OLD_TARGET_PATHS); never on a push, the nightly runs it.
                   A comment-only file (rule 13) does not count

The pattern sets are NOT copied here. The areas come from ci-select.py's Rules, which reads the docs allowlist and the
area filters from the same files dorny/paths-filter reads, and the Lite-reads classes from ci-select.py's
scan_classes (Reads=Lite and Reads=Darling traits, derived from the test sources).

Rules, in order:
  1. Any event that is not a pull request always runs. (PR 1 of #6656 gated pull requests on a label; PR 2 removed it.)
  2. A `train/` branch runs (a merge-train pull request exists only to run CI).
  3. A `merge-train` label does not run; the verdict job turns that into a failed `CI result` (today's rule: only an
     admin merges it, after the train covered it).
  4. A draft runs (#7717): agent pull requests open as drafts and need their first build and test run on CI, not on the
     laptop. The draft flag gates nothing and narrows nothing (#10387, rule 7): a draft plans as a ready pull request does.
  5. Areas: base other than dev or a `release/**` branch (#11283), a push, a build input or CI file no area knows (rule 11), an empty list, or a list the API may have cut: all.
     Only documentation: docs-only. Otherwise Darling files give the Darling suite, Lite files the Lite suite, and
     each side keeps its cross-reading classes of the other.
  6. Areas classes (#6734): every changed file is documentation or a .cs file under Darling/Darling.Tests or Lite.Tests
     whose every class holds tests and is no base class. Those classes run, with the Stage=Guard classes of each suite
     in its scope (#8355: most Guard classes scan the test sources, so a change to a test file is one that can trip
     them; the selection is already narrow, so they only add to it). Any other file (a product file, a helper, a
     fixture, a .csproj, a lock file), a file the test map does not know, or a missing map: rule 5.
  7. A draft plans exactly as a ready pull request does (#10387). Drafts used to be narrowed (#7717, #7727): a draft that
     changed product files ran only its own test classes and the Stage=Guard classes, because agents iterated on CI, and the
     full set ran when the pull request was marked ready, so every merge had a full green run behind it. Agents now run the
     pre-push gate before they push, and marking a pull request ready for review starts no run (`ready_for_review` is not
     a `pull_request` type of pr.yml or the darling-* workflows), so the run on the head commit is the one a merge relies on and
     it must be merge-grade from the first push: rule 8's map selection, or rule 5's full suite where that applies. The
     `draft` input of plan() and `--draft` are accepted and ignored.
  8. A pull request that changes product files (#7728, a draft too, rule 7): the test classes the newest nightly
     `test-map` selects (ci-select.py's map_select), plus the classes of its changed test files, plus the Darling
     Stage=Guard classes, as areas classes. FULL (rule 5) instead, with `why` saying which: the map is missing or cannot be
     read, it is older than MAP_MAX_AGE_HOURS (48), map_select answers FULL (a keep-full file, a file the map does not know,
     a new product file, a constant or enum of a shared project, except a private const that no code outside its type
     can read, #10402), the diff could not be read, no class is selected, or a class
     list is longer than the runner's environment variable allows. There is no drift rule: a changed or new test file is
     always picked. The map is never a reason for a red run.
     A changed file under Lite/ or Darling/PerformanceMonitor.Darling.Service/ that declares MCP tools (#9779) also picks that suite's
     description-measuring classes (McpToolGuideTests, McpToolsListBudgetTests, the McpToolGuideHeads* family), for a ready pull
     request and a dev push alike: nothing in the map or the changed symbols links a description edit to them.
 10. A dev push with the nightly map (#7819) picks its classes as rule 8 does, from the files of the pushed commit (pr.yml lists
     HEAD^1..HEAD when the push is one commit on top of `before` and not forced; any other push gets an unknown/ path, so rule 5).
     #10785: a push plans no test legs, whatever it picks: the pull request's own run ran those classes on its merge commit. The
     full suite runs on dev once an hour instead: a workflow_dispatch run, which has no file list, runs every area, and
     `full_suite` says so. A push still plans `build` and `script_tests` as before.
  9. CI scripts only (#7743): every changed file is documentation, or under .github/scripts/ or one of SCRIPT_TOOL_FILES (#10405,
     a standalone tool whose only test is a Python test of the tests directory), and no area knows it (a script
     that Darling.Tests parses, like run-darling-pg-shard.ps1, is a Darling file and keeps its area). The areas are
     classes: the Darling and Lite Stage=Guard classes, the build, and the Python script tests of .github/scripts/tests
     (leg 1 runs them). When the change touches ci-select.py, ci-plan.py, run-ci-leg.ps1, test-map.py or ci-map-replay.py
     the plan adds ONE leg (the last) that runs a map-selected class list end to end: the classes the nightly map selects for
     the fixed sample diff SELF_TEST_SAMPLE, read by run-ci-leg.ps1 from a file with the #6734 check. A missing, old or
     unreadable map, or a sample that selects nothing or too many classes, makes that leg run the Guard classes instead and
     say why; it never fails for the map. A scripts file together with a file of any other area is rule 5 as before, and so
     is a workflow file (.github/workflows/*, which build.yml's root filter knows). That plan still runs the script tests
     whenever one of the files is under .github/scripts/, in SCRIPT_TOOL_FILES or under .github/workflows/ (#10424), and so does a
     dev push or the hourly run that plans every area. A pull request that plans every area for a product file does not.

  11. A file no area knows that is no build input (#9441): a generated reference file (docs/darling/store-tables.csv, docs/codemap.*),
     a tool under tools/ (its own job builds it), a workflow other than the CI's own (actionlint checks it), a SQL script under
     .github/sql or upgrades/. It selects only the classes that read it as text: the classes whose source names it
     (ci-select.py's classes_naming_files) and the classes the nightly map saw read it (text_pattern_classes). A quiet file no
     class reads selects nothing; a change of quiet files only that nothing reads is docs-only (no build). The rest of the change
     selects as the rules above say, and a ready pull request's map_select does not answer FULL for the file (its `quiet` set). The
     readers join the ready and test-only selections. When the rest of the plan runs a suite in scope but not in full and a
     reader is in that suite, or the reader scan fails, it is rule 5. Kept as rule 5, because they can change what every test
     does: `unknown/` paths (a file list that cannot be trusted), the CI scripts (rule 9), pr.yml, build.yml and fork-ci-result.yml,
     the restore and build inputs (csproj, props, targets, sln, lock files, global.json, nuget.config, KEEP_FULL,
     the test build project and the quarantine list; a project file under tools/ is a repro with its own job, so not one).
     #11437: .editorconfig (BUILD_SETTINGS_FILES) is not one of them: only the build reads it, so it plans the build, the Guard classes of
     both suites and the classes that read it as text, and the rest of the change plans as it would alone.

 12. A repeat run of a pull request (#13072, --repeat, written by ci-repeat.py): the classes the rules above pick, less those an earlier
     finished run of the same pull request passed. A class stays when it failed there, has no passing result there, is one the map picks
     for a file the pull request changed since or for a file linked to one, is in or uses a test file of the pull request, or is
     Stage=Guard. The map is dev's and does not hold the calls the pull request adds: a linked file is one whose added lines name what
     a changed file declares (_linked_files). What came in from dev is not a change. The classes left out are
     written as carried-<suite>.txt beside the class lists, so the next run counts them as passed. Nothing is left out (narrow_repeat
     says why) when the earlier run cannot be read, a file is gone from the pull request, a CI or build input or a product file that is
     not C# or web JavaScript changed since, a shared const or enum is part of a file changed since, or the map answers FULL for the
     files changed since.

 13. Comment-only files (#13084): a .cs, .json or .xaml product file whose content without comments is equal before and after
     (comment_only_files). Such a file adds the build, the Stage=Guard classes of both suites and the classes whose source names it. It
     adds no class from the map, the changed symbols or the consts, and none that reads the whole tree or a text pattern: the hourly full
     suite on dev runs those. The rest of the change plans as it would alone. A new, deleted or renamed file, a test project file, a build
     or CI input, documentation, a file no area knows and any file the check cannot read plan as rules 1 to 12 say.
     In a repeat run (rule 12) a comment-only file the earlier run did not have changed adds only the classes that name it. One it did
     have may have held a code change there, so it counts as any other file changed since.

Standard library only. Run: python -I .github/scripts/ci-plan.py --event pull_request --base dev --files-file FILE
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import math
import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.normpath(os.path.join(HERE, "..", ".."))

TRAIN_LABEL = "merge-train"
TRAIN_BRANCH_PREFIX = "train/"
# Legs. A pull request is cut for a short wait: MINUTES_PER_LEG test minutes a leg, so a full all-areas run (about 131
# weighted minutes, from run 40001582504's per-class times) is 16 legs. A leg also pays about 1.3 minutes that are not tests,
# measured on that run's 9 legs (checkout, build download, .NET and PostgreSQL start: 52 to 103 s, mean 70 s, plus about 7 s
# of post steps), so a leg is about 8.5 + 1.3 = 9.8 minutes. The hourly full run (a workflow_dispatch on dev) uses the same estimate,
# at least DEV_PUSH_MIN_LEGS legs (4 timed out) and at most DEV_PUSH_MAX_LEGS (GitHub Pro runs 40 jobs at once across the repo, and a
# busy hour fills them, so the full run must leave runners for open PRs). A push to dev plans no legs since #10785, and the numbers
# below are the push counts that set these constants. A full push was 8 legs: about 131 / 8 + 1.3 = 17.7 minutes a leg, under the
# 25-minute step timeout, and 12 runners stay free for PRs.
# By 2026-10-29 the suites had grown to about 152 weighted minutes (the refreshed tables), which made 8 legs 152 / 8 + 1.3 =
# 20.3 minutes a leg even when perfectly balanced, and the stale tables left the slowest leg at 22.9 weighted minutes: leg 8
# of dev run 40959511081 took 23.5 minutes and leg 8 of run 40953502699 timed out the 25-minute step (#6941). The same leg's
# Darling test seconds also moved by up to 270 s between runs (live-postgres contention), so the full run was then 10 legs: 152 / 10 + 1.3
# = 16.5 minutes a leg and 10 runners stay free for PRs.
# A fixed 4 legs put a full run's Darling.Tests alone at 1266 to 1452 s a leg, and every dev push run (40034434899,
# 40031691584, 40020225933, 40015830041) timed out the 25-minute test step (#6656).
# #10053: pull request run 46294053431 was 4 legs of 7.7 weighted minutes behind a 7.4 minute build: 20 minutes, with the legs
# ending at 8.7, 10.5, 9.6 and 12.1 minutes. The wait after the build is the slowest leg, so a pull request is cut for 5 test
# minutes a leg, which makes the same run 7 legs and about 5 + 1.3 minutes a leg when balanced. The tables were also 8 days stale
# (about 6 percent of the classes had no weight, and one 237 s class was cut as if it were the mean), so they are refreshed from three
# full runs: the full suite is now about 182 weighted minutes. The hourly full run takes at most 12 legs: 182 / 12 + 1.3 = 16.5 minutes a leg
# when balanced, where 10 legs ran 14 to 21 minutes (run 46279229045, 36 minutes in all). 28 runners stay free for pull requests.
# #10924: 85 pull request runs on 2026-12-07 fit longest leg = 3.1 + 0.54 x (weighted minutes a leg). Runs under 4 weighted minutes a leg
# had a median longest leg of 4.0 to 4.2 minutes, against 5.9 at 4.5 to 5. Since #10889 a leg's setup runs under the Darling build, so an
# extra leg costs runner minutes, not wall time, and a pull request is cut for 3.5 test minutes a leg. The hourly full run is unchanged:
# its 182 weighted minutes are over 16 legs at either setting, so DEV_PUSH_MAX_LEGS still sets its 12.
MINUTES_PER_LEG = 3.5
MAX_LEGS = 16
DEV_PUSH_MIN_LEGS = 6
DEV_PUSH_MAX_LEGS = 12
# The GitHub pull request files API returns at most 3000 files; a list that long may have been cut short.
FILES_API_CAP = 3000

# Weights are wall-seconds per class (darling-shard-weights.json). A class a table does not know weighs the mean of its kind.
DARLING_WEIGHTS = os.path.join(HERE, "darling-shard-weights.json")
LITE_WEIGHTS = os.path.join(HERE, "lite-shard-weights.json")
# Lite's estimate when lite-shard-weights.json is missing (it is new in #6656): the full suite, and the reads subset.
LITE_FULL_FALLBACK_MINUTES = 28.0
LITE_READS_FALLBACK_MINUTES = 3.0

WEB_JS_MARKER = "/wwwroot/js/"
# #6985: the files whose change runs the old-PostgreSQL-target job (every PostgreSQL collector against a real PostgreSQL 10-17).
PG_OLD_TARGET_PATHS = (
    "PerformanceMonitor.Collectors/Pg",
    "PerformanceMonitor.Collectors/CollectorCatalog.cs",
    "Darling/Darling.Tests/PgCollectorsOnOldTargetsLiveTests.cs",
    "Darling/tools/fetch-pg-target.ps1",
    ".github/scripts/start-test-pg.ps1",
)
# #7728: a ready pull request picks its classes from the newest nightly test map, and only while the map is at most this old.
# The nightly builds one at 10:00 and one at 14:00 UTC, so a healthy map is at most about 20 hours old.
MAP_MAX_AGE_HOURS = 48
# #7743: the CI scripts area. A change to files under this tree that no other area knows runs the script tests, the build and the
# Guard classes (rule 9). SCRIPT_TESTS_DIR holds the Python tests leg 1 runs.
SCRIPTS_TREE = ".github/scripts/"
ACTIONS_TREE = ".github/actions/"  # composite actions every job runs before its build (#10384)
SCRIPT_TESTS_DIR = ".github/scripts/tests/"
# A standalone tool outside .github/scripts whose only tests are Python tests of SCRIPT_TESTS_DIR (#10405): it is part of the CI scripts
# area, so a change to it runs those tests (time-mcp-reads-test.py and time-mcp-reads-seeds-test.py, #10456). No other file under Darling/tools is one: a tool that a .NET class covers plans as Darling.
SCRIPT_TOOL_FILES = ("Darling/tools/time-mcp-reads.py",)
# The scripts that decide which classes a leg runs. A change to one adds the map-selected self-test leg.
SELF_TEST_TRIGGERS = tuple(SCRIPTS_TREE + n for n in ("ci-select.py", "ci-plan.py", "run-ci-leg.ps1", "test-map.py", "ci-map-replay.py"))
# The fixed sample diff of the self-test leg: one documentation file, so map_select takes its documentation path and picks only the
# classes that read Darling/README.md as text (measured on the map of 2026-10-20: 18 Darling and 1 Lite). A product file is no
# sample: any non-documentation change selects every whole-tree reader (904 Darling and 272 Lite classes on that map, whichever file).
SELF_TEST_SAMPLE = "Darling/README.md"
# A sample that selects more than this many classes (a whole-tree reader that now reads the README) is no longer one leg.
SELF_TEST_MAX_CLASSES = 150
# The test trees a changed class file may sit in for the changed-classes plan (#6734).
TEST_TREES = {"darling": "Darling/Darling.Tests/", "lite": "Lite.Tests/"}


def _load_ci_select():
    spec = importlib.util.spec_from_file_location("ci_select", os.path.join(HERE, "ci-select.py"))
    mod = importlib.util.module_from_spec(spec)
    sys.modules["ci_select"] = mod
    spec.loader.exec_module(mod)
    return mod


def _load_shard_pack():
    spec = importlib.util.spec_from_file_location("lite_shard_pack", os.path.join(HERE, "lite-shard-pack.py"))
    mod = importlib.util.module_from_spec(spec)
    sys.dont_write_bytecode = True  # no __pycache__ beside the scripts in a checkout
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------------------------------------
# The gate: does this run do any work?
# ---------------------------------------------------------------------------------------------------------
def gate(event: str, head_ref: str, labels: "list[str]") -> "tuple[str, str]":
    """(outcome, why). outcome is run or train-blocked."""
    if event != "pull_request":
        return "run", f"a {event} event always runs."
    if head_ref.startswith(TRAIN_BRANCH_PREFIX):
        return "run", "a merge-train pull request exists to run CI."
    if TRAIN_LABEL in labels:
        return "train-blocked", "the pull request carries the merge-train label, so its train run already covered it."
    return "run", "a pull request runs, draft or ready for review."


# ---------------------------------------------------------------------------------------------------------
# The areas.
# ---------------------------------------------------------------------------------------------------------
def unknown_paths(rules, files: "list[str]") -> "list[str]":
    """Files that are not documentation and that no area filter names."""
    patterns: "list[str]" = []
    for name, pats in rules.build.items():
        if name not in ("all", "docs"):
            patterns += pats
    for name, pats in rules.gate.items():
        if name != "all":  # the catch-all counters match every path
            patterns += pats
    for pats in rules.lite_shards.values():
        patterns += pats
    docs = set(rules._hits(rules.build["docs"], files))
    known = set(rules._hits(patterns, files))
    return [f for f in files if f not in docs and f not in known]


# The CI's own workflows: a change to one can change what every pull request runs, so a file no area knows that is one of these
# keeps rule 5. Any other workflow is checked by actionlint (the `actionlint` output) and by the classes that name it (#9441).
CI_WORKFLOWS = (".github/workflows/pr.yml", ".github/workflows/build.yml", ".github/workflows/fork-ci-result.yml")
# Files of the repository that only a build tool or the runner reads, not the product or a test: the quarantine list (a .csproj and
# the other restore inputs are handled by ci-select.py's restore_input).
CI_BUILD_FILES = (".github/ci-quarantine.txt",)
# #11437: the analyzer and formatting settings. Only the build reads them (a rule's severity, a style that fails the build), so a
# change to one runs the build and the Guard classes of both suites, plus the classes that read it as text, not every class.
BUILD_SETTINGS_FILES = (".editorconfig",)


def keeps_full(f: str) -> bool:
    """True for a file no area knows that still plans every area (#9441): the workflow's own list of unknown paths (`unknown/`,
    a file list that cannot be trusted), the CI scripts, composite actions and workflows, and the build inputs (ci-select.py's KEEP_FULL,
    restore_input and _BUILD_INPUT_PATHS). A project file under tools/ is a repro of its own with its own job (pr.yml's
    compaction-repro), not an input of the test build, so it is not one. Every other file no area knows is a quiet file."""
    if f.startswith(("unknown/", SCRIPTS_TREE, ACTIONS_TREE)) or f in CI_WORKFLOWS or f in CI_BUILD_FILES or f in _CS._BUILD_INPUT_PATHS:
        return True
    if f in SCRIPT_TOOL_FILES:
        return True
    if f.startswith("tools/"):
        return False
    return _CS.restore_input(f) or any(_CS.matches(p, f) for p in _CS.KEEP_FULL)


def _reader_scan(files: "list[str]") -> "dict[str, list[str]]":
    """{suite: simple names of the test classes whose source names one of the files} (ci-select.py's classes_naming_files). Matched by
    path only (common=0): a file name a test holds in a literal counts only when the folder it sits in is among the literals too,
    so tools/CompactionRepro/Program.cs does not select every class that names a Program.cs of the product."""
    return _CS.classes_naming_files(files, common=0)[0]


def _real(catalog: "dict | None", suite: str, names: "list[str]", mapped: "dict | tuple" = ()) -> "list[str]":
    """The names the test host lists (#7739). A class the map holds ran, so it is real; any other name must pass the catalog's
    `listed` check (a private nested fixture, an abstract base or a class inside a test's string is not listed, and a plan that
    names one stops its leg, #6734). A catalog without `listed` (a stand-in) keeps every name."""
    listed = (catalog or {}).get("listed")
    return list(names) if listed is None else [c for c in names if c in mapped or listed(suite, c)]


def changed_test_classes(rules, files: "list[str]", catalog: "dict | None") -> "dict[str, list[str]] | None":
    """{suite: [class names]} when every file is documentation or a test-class file, else None (#6734).
    A test-class file is a .cs file the catalog's file table knows, that declares a class holding a test, with no base class
    in it and no helper class that another test file uses. Only the classes that hold a test are picked: a helper or fake of
    the same file runs no test, so the test host's class listing may not name it, and the class beside it is what changes.
    A file the table does not know (a helper, a fixture, a .csproj, a lock file, a deleted or new file, a missing table)
    gives None, and so does a product file."""
    table = (catalog or {}).get("files") or {}
    docs = set(rules._hits(rules.build["docs"], files))
    picks: "dict[str, list[str]]" = {"darling": [], "lite": []}
    for f in files:
        if f in docs:
            continue
        row = table.get(f) if f.endswith(".cs") else None
        if not row or row["suite"] not in picks or not f.startswith(TEST_TREES[row["suite"]]) or not row["safe"]:
            return None
        picks[row["suite"]] += [c for c in _real(catalog, row["suite"], row["tests"]) if c not in picks[row["suite"]]]
    return picks if any(picks.values()) else None


def guard_classes(catalog: "dict | None", suite: str) -> "list[str]":
    """The suite's Stage=Guard classes that hold a test and that the test host lists (#7739)."""
    classes = (catalog or {}).get("classes") or {}
    return _real(catalog, suite, [c for c, t in classes.get(suite, {}).items() if "Stage=Guard" in t and _CS.NO_TESTS_TRAIT not in t])


def scripts_only_picks(catalog: "dict | None") -> "dict[str, list[str]] | None":
    """The Stage=Guard classes of both suites that hold a test, for a change to the CI scripts only (#7743). The Lite Guard classes
    count: CiSelect*GuardTests, the C# tests of these scripts, live in Lite.Tests. None when the catalog holds no Darling Guard class."""
    classes = (catalog or {}).get("classes") or {}
    picks = {s: _real(catalog, s, [c for c, t in classes.get(s, {}).items() if "Stage=Guard" in t and _CS.NO_TESTS_TRAIT not in t])
             for s in ("darling", "lite")}
    return picks if picks["darling"] else None


def self_test_picks(rules, catalog: dict, test_map: object, error: str = "", now=None) -> "tuple[dict[str, list[str]], str]":
    """(picks, note) of the map-selected self-test leg (#7743): the classes the nightly map selects for SELF_TEST_SAMPLE, run from a
    file through run-ci-leg.ps1 as a ready pull request's classes are. Any trouble (no map, an old or unreadable one, a sample that
    selects nothing or more than SELF_TEST_MAX_CLASSES) gives the Guard classes instead, and the note says why. Never raises."""
    guard = scripts_only_picks(catalog) or {"darling": [], "lite": []}

    def instead(why: str) -> "tuple[dict[str, list[str]], str]":
        return guard, f"The self-test leg runs the Guard classes instead of a map-selected list: {why}."

    if not isinstance(test_map, dict):
        return instead(error or "no test map was given")
    try:
        sel = _CS.map_select(test_map, [SELF_TEST_SAMPLE], [], catalog["classes"], event="pull_request", base_ref="dev", now=now,
                             max_age_days=MAP_MAX_AGE_HOURS / 24.0, listed=catalog.get("listed"), **_CS.selection_args(rules))
        if sel["full"]:
            return instead(f"{sel['reason']} ({_map_age({'map': test_map, 'now': now})})")
        picks = {}
        for suite in ("darling", "lite"):
            runs = {c for c, t in catalog["classes"].get(suite, {}).items() if _CS.NO_TESTS_TRAIT not in t}
            names = list(dict.fromkeys(c for c in sel["selected"].get(suite, []) if c in runs))
            picks[suite] = _real(catalog, suite, names, test_map["classes"].get(suite, {}))
        total = len(picks["darling"]) + len(picks["lite"])
        if total == 0:
            return instead(f"the sample diff {SELF_TEST_SAMPLE} selected no class")
        if total > SELF_TEST_MAX_CLASSES:
            return instead(f"the sample diff {SELF_TEST_SAMPLE} selected {total} classes, more than {SELF_TEST_MAX_CLASSES}")
        return picks, (f"The self-test leg runs the {len(picks['darling'])} Darling and {len(picks['lite'])} Lite classes the nightly "
                       f"test map selects for {SELF_TEST_SAMPLE} ({_map_age({'map': test_map, 'now': now})}).")
    except Exception as exc:  # the map is never a reason for a red run
        return instead(f"the map selection failed ({type(exc).__name__}: {str(exc)[:80]})")


def _map_age(selection: dict) -> str:
    """The map's build time and age for a `why` line, or a word on why there is none."""
    test_map = selection.get("map")
    built = _CS._parse_time(test_map.get("built_at")) if isinstance(test_map, dict) else None
    if built is None:
        return "no readable map"
    now = selection.get("now") or _CS.datetime.datetime.now(_CS.datetime.timezone.utc)
    hours = (now - built).total_seconds() / 3600.0
    return f"map built {built:%Y-%m-%d %H:%M} UTC, {hours:.1f} hours old"


def ready_picks(rules, files: "list[str]", base: str, catalog: dict, selection: dict, event: str = "pull_request",
                quiet: "list[str] | None" = None) -> "tuple[dict[str, list[str]] | None, str]":
    """(picks, why) for a pull request that is ready for review (#7728): the classes map_select picks from the nightly map,
    plus the classes of the test files it changed, plus the Darling Stage=Guard classes. picks is None, with the reason,
    when the pull request must run as rule 5 says (see the module docstring, rule 8). Never raises: any failure is FULL.
    selection: {map: the parsed map or None, error: why there is none, now: the clock (tests), shared_diff: the -U0 diff text
    of the shared-project files, named: map_select's `named`}. A dev push (#7819, rule 10) is given to map_select as a pull
    request into dev would be: the pushed commit's files are the change; `event` only names the run in `why`.
    quiet: the files of the change no CI area knows and that are not build inputs (#9441): map_select selects the classes that read
    them as text and does not answer FULL for them."""
    age = _map_age(selection)
    who = "a ready pull request" if event == "pull_request" else f"a dev {event}"
    try:
        test_map = selection.get("map")
        if not isinstance(test_map, dict):
            return None, selection.get("error") or "no test map was given"
        sel = _CS.map_select(test_map, files, [], catalog["classes"], event="pull_request", base_ref=base,
                             now=selection.get("now"), max_age_days=MAP_MAX_AGE_HOURS / 24.0, named=selection.get("named"),
                             shared_diff=selection.get("shared_diff"), listed=catalog.get("listed"), quiet=set(quiet or ()),
                             compiled=selection.get("compiled"), rung=selection.get("rung"), **_CS.selection_args(rules))
        selection["sel"] = sel  # #10400: the quarantine decision reads which classes the change reaches, and why
        if sel["full"]:
            return None, f"{sel['reason']} ({age})"
        table = catalog.get("files") or {}
        picks: "dict[str, list[str]]" = {}
        for suite in ("darling", "lite"):
            tree = catalog["classes"].get(suite, {})
            runs = {c for c, t in tree.items() if _CS.NO_TESTS_TRAIT not in t}
            names = [c for c in sel["selected"].get(suite, []) if c in runs]
            for f in files:
                row = table.get(f) if f.endswith(".cs") else None
                if row and row["suite"] == suite:
                    names += [c for c in row["tests"] if c in runs]
            if suite == "darling":
                names += [c for c, t in tree.items() if c in runs and "Stage=Guard" in t]
            picks[suite] = _real(catalog, suite, list(dict.fromkeys(names)), test_map["classes"].get(suite, {}))
        if not any(picks.values()):
            return None, f"the map selected no class ({age})"
        # #10785: a dev push picks the same classes and plans no leg to run them, so its line says "picks".
        verb = "runs" if event == "pull_request" else "picks"
        rung = selection.get("rung")
        # #11437: the change only adds a migration rung, so its three store files select a fixed set of classes, not the map's edges.
        rung_why = (f" The migration rung rule applied: {', '.join(os.path.basename(f) for f in rung['files'])} add only rung "
                    f"{', '.join('V%d' % v for v in rung['versions']) or '(no new rung)'}, so they select the "
                    f"{len(rung['classes'].get('darling', []))} probe, version, ladder and bootstrap classes instead of the map's edges."
                    if rung else "")
        return picks, (f"{who} {verb} the classes the nightly test map selects, {len(picks['darling'])} Darling "
                       f"and {len(picks['lite'])} Lite, with the Darling Guard classes and the classes of its changed test files "
                       f"({age}).{rung_why}")
    except Exception as exc:  # the map is never a reason for a red run
        return None, f"the map selection failed ({type(exc).__name__}: {str(exc)[:80]})"


# ---------------------------------------------------------------------------------------------------------
# Rule 13 (#13084): which changed files differ in comments only.
# ---------------------------------------------------------------------------------------------------------
COMMENT_TYPES = (".cs", ".json", ".xaml")
# A comment or literal that spans one of these lines may start in text the compiler skips, so the scan cannot be trusted.
_SPANNED_DIRECTIVE = re.compile(r"^[ \t]*#[ \t]*(?:if|elif|else|endif|region|endregion)\b", re.M)
# Line ends of C# that the scanner does not know, and the two marks the functions below write.
_ODD_CHARS = re.compile("\r(?!\n)|[\x00\x01\x85\u2028\u2029]")
_JSON_TOKEN = re.compile(r'"(?:\\.|[^"\\])*"|//[^\n]*|/\*.*?\*/', re.S)
# The shipped darling.sample.json has commas before a closing bracket.
_JSON_LAST_COMMA = re.compile(r'"(?:\\.|[^"\\])*"|(?<=[^\[{,:\s])\s*,(?=\s*[}\]])')
_XAML_TOKEN = re.compile(r"""<!--.*?-->|<!\[CDATA\[.*?\]\]>|<\?.*?\?>|<(?:[^<>"']|"[^"]*"|'[^']*')*>|[^<]+""", re.S)


def _cs_content(text: str) -> "tuple[str, list[str]]":
    """(the code with each literal as a mark and whitespace runs collapsed, the text of each string and char literal)."""
    code, bodies = _CS.cs_code_and_literals(text)
    ends: "dict[int, int]" = {}
    for start, body in bodies:
        ends[start] = max(ends.get(start, start), start + len(body))
    out: "list[str]" = []
    literals: "list[str]" = []
    i, n = 0, len(text)
    while i < n:
        end = ends.get(i, i)
        if end > i:  # a literal with its interpolation holes: nothing in it is taken for a comment
            if _SPANNED_DIRECTIVE.search(text, i, end):
                raise ValueError("a literal spans a directive")
            literals.append(text[i:end])
            out.append("\x01")
            i = end
        elif code[i] != text[i] and text.startswith("//", i):
            end = text.find("\n", i)
            out.append(" ")
            i = n if end < 0 else end
        elif code[i] != text[i] and text.startswith("/*", i):
            end = text.find("*/", i + 2)
            line = text[text.rfind("\n", 0, i) + 1:i]
            if end < 0 or line.lstrip().startswith("#") or _SPANNED_DIRECTIVE.search(text, i, end):
                raise ValueError("a comment spans a directive or does not end")
            out.append(" ")
            i = end + 2
        elif code[i] != text[i] and text[i] == "'":  # the scanner blanks a char literal and does not list it
            end = _CS._rc_char_literal_end(text, i)
            literals.append(text[i:end])
            out.append("\x01")
            i = end
        else:  # code, whitespace, or the quotes and prefix of a literal ("x" and @"x" differ)
            out.append(text[i])
            i += 1
    # A preprocessor line ends at its line end, so that end is kept.
    marked = re.sub(r"^[ \t\ufeff]*#[^\n]*", lambda m: m.group(0) + "\x00", "".join(out), flags=re.M)
    return " ".join(marked.split()), literals


def _json_content(text: str) -> str:
    """The parsed value as text, which keeps apart what Python calls equal (1, 1.0 and true) and keeps repeated keys."""
    def refuse(word: str):
        raise ValueError(f"{word} is not JSON")
    bare = _JSON_TOKEN.sub(lambda m: m.group(0) if m.group(0)[0] == '"' else " ", text.removeprefix("\ufeff"))
    bare = _JSON_LAST_COMMA.sub(lambda m: m.group(0) if m.group(0)[0] == '"' else " ", bare)
    return repr(json.loads(bare, object_pairs_hook=lambda pairs: ("object", pairs), parse_float=lambda s: ("float", s),
                           parse_constant=refuse))


def _xaml_content(text: str) -> "tuple[str, list[str]]":
    """(the markup with each attribute value and CDATA block as a mark and whitespace runs collapsed, the text of each)."""
    if "xml:space" in text:
        raise ValueError("whitespace may count")
    out: "list[str]" = []
    literals: "list[str]" = []

    def mark(m: "re.Match[str]") -> str:
        literals.append(m.group(0))
        return "\x01"
    at = 0
    for m in _XAML_TOKEN.finditer(text):
        if m.start() != at:
            break
        at, token = m.end(), m.group(0)
        if token.startswith("<!--"):
            out.append(" ")
        elif token.startswith("<![CDATA["):
            out.append(mark(m))
        elif token.startswith("<"):
            out.append(re.sub(r""""[^"]*"|'[^']*'""", mark, token))
        else:
            out.append(token)
    if at != len(text):
        raise ValueError("not well formed")
    return " ".join("".join(out).split()), literals


def comment_change(path: str, old: bytes, new: bytes) -> str:
    """"" when the two versions of a file differ in comments (and whitespace between tokens) only, else one word that says why not.
    Never raises: a doubt is "unreadable"."""
    try:
        read = {".cs": _cs_content, ".json": _json_content, ".xaml": _xaml_content}[os.path.splitext(path)[1]]
        sides = []
        for blob in (old, new):
            text = blob.decode("utf-8")
            if _ODD_CHARS.search(text):
                return "unreadable"
            sides.append(read(text))
    except Exception:  # a file the rule cannot read plans as any other change
        return "unreadable"
    if sides[0] == sides[1]:
        return ""
    return "literal" if isinstance(sides[0], tuple) and sides[0][0] == sides[1][0] else "code"


def _may_be_comment_only(rules, files: "list[str]") -> "list[str]":
    """The files rule 13 looks at: the rest (documentation, tests, build and CI inputs, files no area knows) plans as it always did."""
    out = [f for f in files if f.endswith(COMMENT_TYPES) and not f.startswith((".github/", "tests/", *TEST_TREES.values()))
           and not _CS._TEST_PROJECT_FILE.search(f) and not keeps_full(f)]
    skip = set(rules._hits(rules.build["docs"], out)) | set(unknown_paths(rules, out)) if out else set()
    return [f for f in out if f not in skip]


def comment_only_files(rules, event: str, files: "list[str]", root: str = ROOT) -> "frozenset[str]":
    """The files of the change HEAD^1..HEAD (build_selection's range) that differ in comments only (rule 13). Never raises: a file or a
    change that cannot be read is not comment only."""
    def git(*args: str) -> bytes:
        return subprocess.run(["git", "-C", root, *args], capture_output=True, timeout=120, check=True).stdout

    found: "set[str]" = set()
    try:
        if event not in ("pull_request", "push") or len(files) >= FILES_API_CAP or any(f.startswith("unknown/") for f in files):
            return frozenset()
        wanted = set(_may_be_comment_only(rules, files))
        if not wanted:
            return frozenset()
        git("rev-parse", "-q", "--verify", "HEAD^2" if event == "pull_request" else "HEAD^1")
        parts = git("diff", "--raw", "--no-abbrev", "--no-renames", "-z", "HEAD^1", "HEAD").decode("utf-8").split("\0")
        for head, path in zip(parts[::2], parts[1::2]):
            old_mode, new_mode, old, new, status = head.lstrip(":").split(" ")
            if path in wanted and status == "M" and old_mode == new_mode and old_mode.startswith("100"):
                if not comment_change(path, git("cat-file", "blob", old), git("cat-file", "blob", new)):
                    found.add(path)
    except Exception:  # never a reason for a red run
        return frozenset()
    return frozenset(found)


def _without_files(text: str, files: "frozenset[str]") -> str:
    """A symbol_diff_text() without the parts and the const source blocks of `files`."""
    kept, keep, block = [], True, 0
    for line in text.split("\n"):
        if block:
            block -= 1
        elif line.startswith(_CS._SRC_MARK + "SOURCE "):
            _word, count, path = line.split(" ", 2)
            block, keep = int(count), path not in files
        elif line.startswith("diff --git "):
            m = re.match(r"diff --git a/(.+?) b/\1$", line.rstrip("\r"))
            keep = m is None or m.group(1) not in files
        if keep:
            kept.append(line)
    return "\n".join(kept)


def _comment_picks(catalog: dict, files: "list[str]", readers_of, rules) -> "dict[str, list[str]] | None":
    """{suite: the Stage=Guard classes, then the classes whose source names one of `files`}, or None when there is no Guard class or the
    scan fails. No map goes in, so the classes it saw read a file as text stay out."""
    picks = scripts_only_picks(catalog)
    if picks is None:
        return None
    try:
        named = _readers(catalog, files, None, readers_of, rules)
    except Exception:  # the files then plan as any other change
        return None
    return {s: list(dict.fromkeys(picks[s] + named[s])) for s in picks}


def _settled_reason(event: str, base: str, selection: "dict | None") -> str:
    """Why every area runs whatever the files are (the first two rules of classify), or "" when the files decide. plan() asks it
    first so a run that settles needs no class scan to answer (#11284)."""
    # #7819: a dev push with the nightly map goes through the rules below as a ready pull request does (rule 10). Any other event
    # that is not a pull request (the hourly workflow_dispatch run, a push without the map) runs every area.
    if event != "pull_request" and not (event == "push" and selection is not None):
        return f"a {event} runs every area."
    if not _CS.dev_line(base):
        return f"the base branch is '{base}', not dev or a release branch, so every area runs."
    return ""


def classify(rules, event: str, base: str, files: "list[str]", catalog: "dict | None" = None,
             selection: "dict | None" = None,
             readers_of: "Callable[[list[str]], dict[str, list[str]]] | None" = None, decide_only: bool = False,
             comment_only: "frozenset[str]" = frozenset()) -> dict:
    """The areas of one change: {areas, darling_scope, lite_scope, why}. decide_only (#10053): answer only whether the change is
    documentation alone, with no catalog, test-source scan or map read. Any change that is not plain documentation returns every
    area, which is "builds", and a change of documentation plus files no area knows does too (the plan may call that docs-only).
    selection: the nightly map and what the pick reads (#7728, see ready_picks); None leaves that rule off.
    readers_of: answers {suite: class names} for the quiet files of a change (#9441); None scans the test sources.
    comment_only: the files comment_only_files() found (rule 13)."""
    everything = {"areas": "all", "darling_scope": "full", "lite_scope": "full"}
    settled = _settled_reason(event, base, selection)
    if settled:
        return {**everything, "reason": settled}
    if not files:
        return {**everything, "reason": "no changed files were listed, so every area runs."}
    if len(files) >= FILES_API_CAP:
        return {**everything, "reason": f"{len(files)} files may be a cut-off list, so every area runs."}
    odd = unknown_paths(rules, files)
    odd += [f for f in files if f in SCRIPT_TOOL_FILES and f not in odd]
    quiet: "list[str]" = []
    if decide_only and odd:
        return {**everything, "reason": f"{odd[0]} is a file no area knows, so a build is assumed (decide only)."}
    comments = [f for f in files if f in comment_only]
    if comments and not decide_only:
        cat = catalog if catalog is not None else load_catalog()
        extra = _comment_picks(cat, comments, readers_of, rules)
        if extra is not None:
            what = comments[0] + (f" and {len(comments) - 1} more" if len(comments) > 1 else "")
            says = f"Only comments changed in {what}: the Guard classes of both suites and the classes that name the file run (#13084)."
            rest_files = [f for f in files if f not in comment_only]
            if _all_docs(rules, rest_files) or not rest_files:
                return {"areas": "classes", "darling_scope": "classes" if extra["darling"] else "none",
                        "lite_scope": "classes" if extra["lite"] else "none",
                        "darling_classes": extra["darling"], "lite_classes": extra["lite"], "reason": says}
            rest = classify(rules, event, base, rest_files, cat, selection, readers_of)
            return {**_with_classes(rest, cat, extra), "reason": f"{rest['reason']} {says}"}
    # #11437: the compiler settings are read by the build alone. The build runs (any change that is not documentation builds), the
    # Guard classes of both suites and the classes that read the file as text run, and the rest of the change plans as it would alone.
    settings = [f for f in files if f in BUILD_SETTINGS_FILES]
    if settings and not decide_only:
        cat = catalog if catalog is not None else load_catalog()
        picks = scripts_only_picks(cat)
        if picks is None:
            return {**everything, "reason": f"{settings[0]} is a build setting, but the catalog has no Guard class to run, so every area runs."}
        try:
            extra = _readers(cat, settings, selection, readers_of, rules)
        except Exception as exc:  # a scan that fails is never a reason for a red run
            return {**everything, "reason": f"the scan for test classes that read {settings[0]} failed ({type(exc).__name__}), so every area runs."}
        for suite in extra:
            extra[suite] = picks[suite] + [c for c in extra[suite] if c not in picks[suite]]
        rest_files = [f for f in files if f not in BUILD_SETTINGS_FILES]
        if not rest_files:
            return {"areas": "classes", "darling_scope": "classes" if extra["darling"] else "none",
                    "lite_scope": "classes" if extra["lite"] else "none",
                    "darling_classes": extra["darling"], "lite_classes": extra["lite"],
                    "reason": f"{settings[0]} changed alone: the build, the Guard classes of both suites and the classes that read it (#11437)."}
        rest = classify(rules, event, base, rest_files, catalog, selection, readers_of)
        if rest["areas"] == "all":
            return {**rest, "reason": f"{rest['reason']} {settings[0]} adds the build and the Guard classes."}
        out = _with_classes(rest, cat, extra)
        out["reason"] = f"{rest['reason']} {settings[0]} adds the Guard classes of both suites and the classes that read it (#11437)."
        return out
    # A CI script an area knows (a shard runner in a paths filter) keeps that area's rule. A CI workflow counts even when an area
    # knows it.
    ci = [f for f in files if (f in odd and _is_ci_script(f)) or f in CI_WORKFLOWS]
    if ci and not decide_only and not any(keeps_full(f) and f not in ci for f in odd):
        # #7743, #10543: CI scripts and the CI's own workflows, whether an area knows them (build.yml is in `root`, and runs only on
        # a release) or not. A pull request's own run goes through its changed workflows and scripts, so they add the script tests,
        # the Guard classes of both suites, the classes that read them as text and, for the plan's own scripts or a workflow, the
        # self-test leg, to the plan of the rest of the change.
        # A push to dev with a workflow or a plan script plans every area (#10543), so the script tests run, but it plans no test
        # legs and sets no `CI full suite` (#10785): a pull request narrows to the classes that read the file, and the next hourly
        # full run is where the whole suite sees the merged change.
        if event == "push":
            gate_file = next((f for f in ci if f in CI_WORKFLOWS or f in SELF_TEST_TRIGGERS), None)
            if gate_file:
                return {**everything, "reason": f"{gate_file} is a workflow or a plan script, and a dev push plans every area for it."}
        docs = set(rules._hits(rules.build["docs"], files))
        picks = scripts_only_picks(catalog if catalog is not None else load_catalog())
        if picks is None:
            return {**everything, "reason": f"{ci[0]} is a CI script, but the catalog has no Guard class to run, so every area runs."}
        self_test = any(f in SELF_TEST_TRIGGERS or f in CI_WORKFLOWS for f in ci)
        # #10543: the classes that read the CI files as text run whatever else the change holds: a workflow changed alone moves
        # the classes that read that workflow (ReleaseStatementGateWorkflowTests reads pr.yml, and build.yml has four more).
        cat = catalog if catalog is not None else load_catalog()
        try:
            extra = _readers(cat, ci, selection, readers_of, rules)
        except Exception as exc:  # a scan that fails is never a reason for a red run
            return {**everything, "reason": f"the scan for test classes that read {ci[0]} failed ({type(exc).__name__}), so every area runs."}
        for suite in extra:
            extra[suite] = picks[suite] + [c for c in extra[suite] if c not in picks[suite]]
        if any(f not in docs and f not in ci for f in files):
            rest = classify(rules, event, base, [f for f in files if f not in ci], catalog, selection, readers_of)
            what = ci[0] + (f" and {len(ci) - 1} more" if len(ci) > 1 else "")
            if rest["areas"] == "all":
                return {**rest, "reason": f"{rest['reason']} The CI files ({what}) add the script tests."}
            out = _with_classes(rest, cat, extra)
            out["self_test"] = self_test
            out["reason"] = (f"{rest['reason']} The CI files ({what}) add the script tests, the Guard classes of both suites and the "
                             f"classes that read them" + (", and the self-test leg." if self_test else "."))
            return out
        # Documentation plus CI files only is the CI scripts area.
        return {"areas": "classes", "darling_scope": "classes" if extra["darling"] else "none",
                "lite_scope": "classes" if extra["lite"] else "none",
                "darling_classes": extra["darling"], "lite_classes": extra["lite"], "scripts_only": True, "self_test": self_test,
                "reason": "CI scripts only: script tests, build, Guard, the classes that read them, and one map-selected leg." if self_test
                          else "CI scripts only: script tests, build, Guard and the classes that read them."}
    if odd and not any(keeps_full(f) for f in odd):
        quiet = odd  # #9441: files no area knows and no build reads: they select only the classes that read them, below
    elif odd:
        return {**everything, "reason": f"no area knows {next(f for f in odd if keeps_full(f))}, so every area runs."}
    all_files = files
    readers: "dict[str, list[str]]" = {"darling": [], "lite": []}
    if quiet:
        cat = catalog if catalog is not None else load_catalog()
        try:
            # The classes the nightly map saw read one of the files as text join the scan's, whatever the map's age: a pattern is
            # about the test source, not the product code. (Its "reads the tree" classes do not: they would run for any file.)
            readers = _readers(cat, quiet, selection, readers_of, rules)
        except Exception as exc:  # a scan that fails is never a reason for a red run
            return {**everything, "reason": f"the scan for test classes that read {quiet[0]} failed ({type(exc).__name__}), so every area runs."}
        quiet_set = set(quiet)
        files = [f for f in files if f not in quiet_set]
        catalog = cat

    def done(res: dict) -> dict:
        """The plan for the change without its quiet files, plus the classes that read them (#9441)."""
        if not quiet:
            return res
        what = quiet[0] + (f" and {len(quiet) - 1} more" if len(quiet) > 1 else "")
        if not any(readers.values()):
            if res["areas"] in ("docs-only", "none") and rest_docs:
                return {"areas": "docs-only", "darling_scope": "none", "lite_scope": "none",
                        "reason": f"only documentation and files no area knows ({what}) changed, and no test class reads them."}
            return {**res, "reason": f"{res['reason']} No area knows {what} and no test class reads it, so it adds no class."}
        if res["areas"] in ("docs-only", "none", "classes"):
            out = {"areas": "classes", "reason": res["reason"] if res["areas"] == "classes" or not rest_docs
                   else "the rest of the change is documentation."}
            for suite in ("darling", "lite"):
                have = list(res.get(f"{suite}_classes", []))
                names = have + [c for c in readers[suite] if c not in have]
                out[f"{suite}_classes"] = names
                out[f"{suite}_scope"] = "classes" if names else "none"
            out["reason"] += (f" No area knows {what}, so it adds only the classes that read it "
                              f"({len(readers['darling'])} Darling, {len(readers['lite'])} Lite).")
            return out
        # One suite or both run in scope. A reader in a suite that is not in full scope would be missed, so the plan is written out
        # as class lists with the readers added (#10543): the runners take a class list of both suites, not a suite in full beside
        # a list of the other.
        if any(readers[s] and res[f"{s}_scope"] != "full" for s in readers):
            out = _with_classes(res, catalog, readers)
            out["reason"] = (f"{res['reason']} No area knows {what}, so it adds the classes that read it "
                             f"({len(readers['darling'])} Darling, {len(readers['lite'])} Lite).")
            return out
        return res

    a = rules.areas(files)
    area_names = ("root", "core", "lite", "darling")
    rest_docs = a["all_count"] == a["docs_count"] and not any(a[n] for n in area_names)
    if rest_docs:
        return done({"areas": "docs-only", "darling_scope": "none", "lite_scope": "none",
                     "reason": "only documentation changed."})
    if decide_only:
        return {**everything, "reason": "decide only: the change is more than documentation."}

    cs = _CS
    darling_full = a["gate_darling"] or a["darling_full"] or a["core"] or a["root"]
    lite_mode = cs.lite_scope("pull_request", a["lite_shard"], a["core_shard"], a["root_shard"],
                              a["darling_reads_shard"], a["lite_linked_shard"])
    if darling_full:
        darling_scope = "full"
    elif a["darling"] or a["gate_darling"]:
        darling_scope = "reads-lite"
    else:
        darling_scope = "none"
    if any(f.endswith(".cs") and f.startswith(tuple(TEST_TREES.values())) for f in files):
        cat = catalog if catalog is not None else load_catalog()
        picks = changed_test_classes(rules, files, cat)
        if picks:
            # #8355: the Stage=Guard classes of each suite in scope run too. Most of them scan the test sources, so a change to a test
            # file is one that can trip them. The selection is already narrow, so they only add to it.
            for suite, scope in (("darling", darling_scope), ("lite", lite_mode)):
                if scope != "none":
                    picks[suite] += [c for c in guard_classes(cat, suite) if c not in picks[suite]]
            return done({"areas": "classes", "darling_scope": "classes" if picks["darling"] else "none",
                         "lite_scope": "classes" if picks["lite"] else "none",
                         "darling_classes": picks["darling"], "lite_classes": picks["lite"],
                         "reason": "only documentation and test classes changed, so those classes run with the Stage=Guard classes of each "
                                   "suite in its scope."})
    if darling_scope == "full" and lite_mode == "full":
        areas = "all"
    elif darling_scope == "full":
        areas = "darling"
    elif lite_mode == "full":
        areas = "lite"
    else:
        # Only a cross-reading subset on either side (a Lite XAML file a Darling parity pin reads, say).
        areas = "none" if darling_scope == "none" and lite_mode == "none" else "darling"
    reason = f"Darling scope {darling_scope}, Lite scope {lite_mode}."
    if selection is not None and areas != "none":
        picks, why = ready_picks(rules, all_files, base, catalog if catalog is not None else load_catalog(), selection, event, quiet)
        if picks:
            return done({"areas": "classes", "darling_scope": "classes" if picks["darling"] else "none",
                         "lite_scope": "classes" if picks["lite"] else "none",
                         "darling_classes": picks["darling"], "lite_classes": picks["lite"], "reason": why})
        who = "A pull request" if event == "pull_request" else f"A dev {event}"
        reason += f" {who} picks its classes from the nightly test map, but {why}, so it runs as rule 5 says."
    return done({"areas": areas, "darling_scope": darling_scope, "lite_scope": lite_mode, "reason": reason})


# ---------------------------------------------------------------------------------------------------------
# The leg count.
# ---------------------------------------------------------------------------------------------------------
def load_weights(path: str) -> "dict[str, float]":
    """{simple class name: seconds} from a weights file, or {} when it is missing or unreadable. A nested class is keyed
    `Outer+Inner` in the table and named `Inner` by scan_classes, so the key is the text after the last `.` or `+` and
    suite_minutes finds its weight instead of counting it at the fill weight (#10625)."""
    try:
        with open(path, encoding="utf-8") as fh:
            table = json.load(fh).get("classes", {})
    except (OSError, ValueError, AttributeError):
        return {}
    return {re.split(r"[.+]", name)[-1]: float(v) for name, v in table.items() if isinstance(v, (int, float))}


def load_catalog(root: str = ROOT, reads: bool = True) -> dict:
    """The test classes of the tree with their traits, and the weight tables. reads=False (#11284) is the catalog of a plan that
    runs every class: the class names and their no-tests marks and the weights are all `estimate` reads of it then, so it skips the
    Reads=Lite and Reads=Darling scan and the file table, which are most of the cost and which only a narrowed plan reads."""
    classes = _CS.scan_classes(root, reads=reads)
    return {"classes": classes, "files": _file_table(root, classes) if reads else {}, "darling_weights": load_weights(DARLING_WEIGHTS),
            "lite_weights": load_weights(LITE_WEIGHTS), "listed": _CS.listed_checker(root)}


def _file_table(root: str, classes: "dict[str, dict[str, set[str]]]") -> "dict[str, dict]":
    """{repo-relative .cs file: {suite, classes, tests, safe}} for the darling and lite test trees (#6734). classes: every
    class the file declares. tests: those that hold a test (the only ones the plan names). safe: the file
    declares at least one class that holds a test, none of its classes is the base class of another class (a derived
    class would run its tests), and every class of it that holds no test (a helper, a fake) is named in no other test
    file, so no other class can break when this file changes. A class with the same name in two files is unsafe."""
    rows = [r for r in _CS._walk_classes(root) if r[0] in TEST_TREES]
    bases = {x[len(_CS._BASE_MARK):] for _s, _f, _n, t in rows for x in t if x.startswith(_CS._BASE_MARK)}
    owners: "dict[str, set[str]]" = {}
    for _s, rel, name, _t in rows:
        owners.setdefault(name, set()).add(rel)
    table: "dict[str, dict]" = {}
    helpers: "dict[str, list[str]]" = {}
    for suite, rel, name, _traits in rows:
        ent = table.setdefault(rel, {"suite": suite, "classes": [], "tests": [], "safe": True})
        ent["classes"].append(name)
        holds = _CS.NO_TESTS_TRAIT not in classes[suite].get(name, {_CS.NO_TESTS_TRAIT})
        if holds:
            ent["tests"].append(name)
        if name in bases or len(owners[name]) > 1:
            ent["safe"] = False
        elif not holds:
            helpers.setdefault(name, []).append(rel)
    for rel, ent in table.items():
        if not ent["tests"]:
            ent["safe"] = False
    if helpers:
        for rel in table:
            used = set(re.findall(r"\w+", _CS.read_source(os.path.join(root, rel), "replace"))) & helpers.keys()
            for name in used:
                for home in helpers[name]:
                    if home != rel:
                        table[home]["safe"] = False
    return table


def _selected(classes: "dict[str, set[str]]", scope: str, reads_trait: str, picks: "list[str] | None" = None) -> "list[str]":
    runs = [c for c, t in classes.items() if _CS.NO_TESTS_TRAIT not in t]
    if scope == "full":
        return runs
    if scope == "classes":
        return [c for c in runs if c in (picks or ())]
    if scope == "reads-lite":
        return [c for c in runs if "Stage=Guard" in classes[c] or reads_trait in classes[c]]
    if scope == "reads":
        return [c for c in runs if reads_trait in classes[c]]
    return []


def suite_minutes(names: "list[str]", weights: "dict[str, float]", fallback: float) -> float:
    if not names:
        return 0.0
    if not weights:
        return fallback
    # #9262: a class the table does not know weighs the mean of its own kind (lite-shard-pack.py's rule, the one the packers use).
    fill = _load_shard_pack().missing_class_weight(weights)
    return sum(weights[n] if n in weights else fill(n) for n in names) / 60.0


def estimate(catalog: dict, darling_scope: str, lite_scope: str, picks: "dict | None" = None) -> "tuple[float, float]":
    """(Darling minutes, Lite minutes) of the selected classes."""
    picks = picks or {}
    d = _selected(catalog["classes"]["darling"], darling_scope, "Reads=Lite", picks.get("darling"))
    lt = _selected(catalog["classes"]["lite"], lite_scope, "Reads=Darling", picks.get("lite"))
    fallback = LITE_FULL_FALLBACK_MINUTES if lite_scope == "full" else LITE_READS_FALLBACK_MINUTES
    return (suite_minutes(d, catalog["darling_weights"], 0.0),
            suite_minutes(lt, catalog["lite_weights"], fallback))


def leg_count(test_minutes: float, event: str = "pull_request", narrowed: bool = False) -> int:
    """The leg count of a run that has test minutes. A pull request takes ceil(minutes / MINUTES_PER_LEG), at most MAX_LEGS. Any other
    event takes at least DEV_PUSH_MIN_LEGS and at most DEV_PUSH_MAX_LEGS, so the hourly full run leaves runners for open pull requests.
    narrowed (#7819) drops that floor and keeps the cap. plan() passes it for a map-narrowed run and never reaches this function for a
    dev push (#10785: a push plans no legs), so the push branches here serve the hourly dispatch and direct callers."""
    if test_minutes <= 0:
        return 0
    n = min(MAX_LEGS, max(1, math.ceil(test_minutes / MINUTES_PER_LEG)))
    if event == "pull_request":
        return n
    return min(DEV_PUSH_MAX_LEGS, n if narrowed else max(DEV_PUSH_MIN_LEGS, n))


# ---------------------------------------------------------------------------------------------------------
# The plan.
# ---------------------------------------------------------------------------------------------------------
def plan(event: str, base: str, head_ref: str, labels: "list[str]", files: "list[str]",
         rules, catalog: "dict | None" = None, draft: bool = False, selection: "dict | None" = None,
         self_test_map: "Callable[[], tuple[object, str]] | None" = None, now=None,
         readers_of: "Callable[[list[str]], dict[str, list[str]]] | None" = None,
         decide_only: bool = False, repeat: "dict | None" = None,
         comment_only: "frozenset[str]" = frozenset()) -> "dict[str, str]":
    """comment_only: comment_only_files()'s answer (rule 13), empty leaves the rule off.
    repeat: ci-repeat.py's answer (rule 12), None leaves the rule off.
    decide_only (#10053): the build jobs ask only `run` and `build`, to start with the plan job and end early on a run that
    builds nothing. It answers them without the catalog, the map or any scan, from the gate and the docs-only rule. `build` is
    the plan's own answer except for one case: documentation plus files no area knows is "true" here, and the plan may say
    "false" (no test class reads those files). The build job then builds a run that has no test legs; it never skips a build
    the plan wants. Every other output is left at its no-run default.
    self_test_map: a function answering (the parsed nightly map or None, why there is none) for the self-test leg of a CI scripts
    change (#7743); it is called only then. None uses the map of `selection`. now: the clock, for tests.
    draft: accepted and ignored (#10387): a draft plans exactly as a ready pull request does."""
    outcome, why = gate(event, head_ref, labels)
    out = {"run": "true" if outcome == "run" else "false", "outcome": outcome, "why": why,
           "areas": "none", "leg_areas": "none", "darling_scope": "none", "lite_scope": "none", "build": "false",
           "darling_classes": "", "lite_classes": "", "test_minutes": "0", "legs": "0", "legs_json": "[]",
           "actionlint": "false", "check_web_js": "false", "pg_old_targets": "false", "full_suite": "false",
           "script_tests": "false", "self_test_darling": "", "self_test_lite": "", "self_test_note": ""}
    if outcome != "run":
        return out

    picks_from_map = selection is not None and event in ("pull_request", "push") and not _all_docs(rules, files)
    # #11284: a base other than dev or a release branch (a release pull request into main) and a run that is not a pull request settle "every area" from
    # the event and the base alone, so nothing narrows and the class scan waits for the estimate below.
    settled = bool(_settled_reason(event, base, selection))
    if not decide_only and not settled:
        catalog = catalog if catalog is not None else (load_catalog() if picks_from_map or comment_only or _may_narrow(files) else None)
    c = classify(rules, event, base, files, catalog, selection, readers_of, decide_only, comment_only)
    out.update(darling_classes=",".join(c.get("darling_classes", [])), lite_classes=",".join(c.get("lite_classes", [])))
    out.update(areas=c["areas"], leg_areas=c["areas"], darling_scope=c["darling_scope"], lite_scope=c["lite_scope"])
    out["why"] = f"{why} {c['reason']}"
    out["build"] = "false" if c["areas"] == "docs-only" else "true"
    if decide_only:
        return out
    # #10785: a dev push plans no test legs and so is never the full suite: the hourly workflow_dispatch run is (see the push return below).
    out["full_suite"] = _bool(c["areas"] == "all" and event != "push")
    # #10717, #10735: an unknown/ path means the changed-file list could not be trusted (ci-plan-run.sh writes one when the files call fails
    # or is cut off), so a workflow, a web JS file, an old PostgreSQL target or a script may be among the files nobody can see. It turns on
    # actionlint, check_web_js, pg_old_targets (pull requests only, as for a listed file) and the script tests.
    unknown_list = any(f.startswith("unknown/") for f in files)
    out["actionlint"] = _bool(unknown_list or any(f.startswith(".github/workflows/") for f in files))
    out["check_web_js"] = _bool(unknown_list or any(WEB_JS_MARKER in "/" + f for f in files))
    out["pg_old_targets"] = _bool(event == "pull_request" and (unknown_list or any(f.startswith(PG_OLD_TARGET_PATHS) for f in files if f not in comment_only)))
    if out["build"] == "true":
        # #10424: a script or workflow change that comes with a test class or a product file plans every area or the classes, not
        # "scripts only", and those plans must run the script tests too: they guard the scripts that pick the classes and tolerate a
        # failure. A run that is not a pull request and plans every area (a dev push the map cannot narrow, the hourly run) runs them
        # as well: it catches merges nobody ran together. A pull request that plans every area for a product file does not: the
        # tests are about 3 minutes of runner time, spent for no script. They run in the script-tests job (#10698), not on a leg.
        # The event names that reach this plan are pull_request, push and workflow_dispatch (the --event choices).
        out["script_tests"] = _bool(c.get("scripts_only", False)
                                    or any(_is_ci_script(f) or f.startswith(".github/workflows/") for f in files)
                                    or unknown_list
                                    or (event != "pull_request" and c["areas"] == "all"))
        # #10785: a push to dev keeps its build (the jobs that save the build caches) and every job that does not need a leg, and plans
        # no test legs, whether the map narrowed it or not. The pull request's own run already ran these classes on its merge commit,
        # the hourly full suite (#7819) catches two pull requests that fail together, and a push that ran legs filled runner slots in the
        # busiest hours. The class lists go too, so the run writes no list file and `class_lists` is false, and `full_suite` is false
        # (set above) so the push writes no `CI full suite`: a pushed workflow or plan script meets the whole suite in the next hourly run.
        if event == "push":
            out.update(darling_classes="", lite_classes="", test_minutes="0", legs="0", legs_json="[]")
            out["why"] += " A dev push plans no test legs: the pull request ran them, and the hourly full suite catches the rest (#10785)."
            return out
        if repeat is not None and event == "pull_request":
            narrowed, note = narrow_repeat(rules, base, files, catalog, selection, repeat, c, readers_of, comment_only)
            out["repeat_note"] = note
            out["why"] += " " + note
            if narrowed is not None:
                c = narrowed
                out.update(leg_areas="classes", darling_scope=c["darling_scope"], lite_scope=c["lite_scope"],
                           darling_classes=",".join(c["darling_classes"]), lite_classes=",".join(c["lite_classes"]),
                           carried_darling=",".join(c["carried"]["darling"]), carried_lite=",".join(c["carried"]["lite"]))
        # A plan that runs every class of both suites reads only the class names, so it skips the Reads scan (#11284). A self-test leg
        # picks classes by the traits, so it keeps the whole catalog.
        every_class = c["darling_scope"] == "full" and c["lite_scope"] == "full" and not c.get("self_test")
        catalog = catalog if catalog is not None else load_catalog(reads=not every_class)
        picks = {"darling": c.get("darling_classes", []), "lite": c.get("lite_classes", [])}
        d_min, l_min = estimate(catalog, c["darling_scope"], c["lite_scope"], picks)
        total = d_min + l_min
        n = leg_count(total, event, narrowed=c["areas"] == "classes")
        if c["areas"] == "classes":
            # Never more legs than classes, so no leg is empty on the duration cut. The hash cut (a class the weight table does not
            # know) can still leave one empty: the runners let such a leg pass under -Areas classes, and the other legs run every class.
            sizes = [len(_selected(catalog["classes"][s], c[f"{s}_scope"], "", picks[s])) for s in ("darling", "lite") if picks[s]]
            n = max(1, min([n] + sizes))
        # #10543: a CI scripts change, alone or beside other files the plan narrows (classify sets self_test only then).
        if c.get("self_test"):
            if self_test_map is not None:
                test_map, map_error = self_test_map()
            else:
                test_map, map_error = (selection or {}).get("map"), (selection or {}).get("error", "")
            st, note = self_test_picks(rules, catalog, test_map, map_error, now)
            out.update(self_test_darling=",".join(st["darling"]), self_test_lite=",".join(st["lite"]), self_test_note=note)
            out["why"] += " " + note
            # One more leg, the last: run-ci-leg.ps1 finds it by the self-test files beside the class lists.
            s_d, s_l = estimate(catalog, "classes", "classes", st)
            total += s_d + s_l
            # The self-test leg counts in the total: MAX_LEGS bounds the matrix, so the class legs give it a place.
            n = min(n, MAX_LEGS - 1) + 1
        out["test_minutes"] = f"{total:.1f}"
        out["legs"] = str(n)
        out["legs_json"] = json.dumps(list(range(1, n + 1)), separators=(",", ":"))
    return out


# The scopes the legs run for each `areas` that is no class list (run-ci-leg.ps1's Get-DarlingClasses and Get-LiteClasses).
LEG_SCOPES = {"all": ("full", "full"), "darling": ("full", "reads"), "lite": ("reads-lite", "full")}


def _diff_of(text: str, files: "set[str]") -> str:
    """The parts of a symbol_diff_text() that belong to `files`. The const source blocks stay out: map_select then answers FULL for a
    changed const declaration, private or not. Only the whole text shows an edit inside a multi-line const (_changed_since_picks)."""
    kept, keep = [], False
    for line in text.split("\n"):
        if line.startswith(_CS._SRC_MARK):
            continue
        if line.startswith("diff --git "):
            m = re.match(r"diff --git a/(.+?) b/\1$", line.rstrip("\r"))
            keep = m is None or m.group(1) in files
        if keep:
            kept.append(line)
    return "\n".join(kept)


def _is_code(f: str) -> bool:
    """True for product code whose callers can be found by name: C# and XAML outside the test projects, and the web UI's JavaScript."""
    return not _CS._TEST_PROJECT_FILE.search(f) and (f.endswith((".cs", ".xaml")) or f.endswith(".js") and "/wwwroot/" in "/" + f)


def _names_nothing(f: str) -> bool:
    """True for a file that no product code calls: a style sheet, and the tools beside the products. The map's answer for the file is whole."""
    return f.endswith(".css") or f.startswith("tools/")


def _added_words(text: str) -> "dict[str, set[str]]":
    """{path: the words of its added lines} of a symbol_diff_text()."""
    out: "dict[str, set[str]]" = {}
    words: "set[str]" = set()
    in_hunk = False
    for line in text.split("\n"):
        if line.startswith("diff --git "):
            m = re.match(r"diff --git a/(.+?) b/\1$", line.rstrip("\r"))
            words = out.setdefault(m.group(1), set()) if m else set()
            in_hunk = False
        elif line.startswith("@@"):
            in_hunk = True
        elif in_hunk and line.startswith("+"):
            words.update(re.findall(r"[A-Za-z_$][\w$]*", line))
    return out


def _linked_files(files: "list[str]", changed: "list[str]", new_symbols: str, old_symbols: str) -> "set[str]":
    """The other product files of the pull request whose added lines name something a changed code file declares, and so on from each
    file found: the map is dev's, so it does not hold a call the pull request itself adds. A call that goes through a file the pull
    request does not change is not found, and neither is one through a name `_declared` skips (an enum member, a record's parameter).
    A name shorter than SYMBOL_MIN_LEN (four letters) or in STOP_WORDS links nothing. The hourly full suite on dev is what runs those."""
    diff_names: "dict[str, set[str]]" = {}
    for name, paths in _CS.changed_symbols(new_symbols + "\n" + old_symbols)[0].items():
        for f in paths:
            diff_names.setdefault(f, set()).add(name)

    def names_of(f: str) -> "set[str]":
        names = set(diff_names.get(f, ()))
        path = os.path.join(ROOT, f)
        if os.path.exists(path):  # a file the pull request deletes declares only what its diff holds
            source = _CS.read_source(path, "replace")
            for line in source.splitlines():
                names |= _CS._declared(f, line)
            if f.endswith(".xaml"):
                names.update(re.findall(r'\bx:Key="(\w+)"', source))
        return {n for n in names if len(n) >= _CS.SYMBOL_MIN_LEN and n not in _CS.STOP_WORDS}

    left = {f: w for f, w in _added_words(new_symbols).items()
            if f in set(files) - set(changed) and not _CS._TEST_PROJECT_FILE.search(f)}
    linked: "set[str]" = set()
    queue = [f for f in changed if _is_code(f)]
    while queue and left:
        names = names_of(queue.pop())
        found = [f for f, words in left.items() if not names.isdisjoint(words)]
        for f in found:
            del left[f]
        linked.update(found)
        queue += found
    return linked


def _covering(selection: "dict | None", paths: "set[str]") -> "dict[str, set[str]]":
    """{suite: the classes the map saw run code from one of `paths`}. A path the map does not know adds nothing."""
    test_map = (selection or {}).get("map")
    if not paths or not isinstance(test_map, dict):
        return {}
    return {s: {c for c, e in entries.items() if not paths.isdisjoint(_CS._ids(e.get("own"), test_map["files"])
                                                                       | _CS._ids(e.get("files"), test_map["files"]))}
            for s, entries in test_map["classes"].items()}


def _test_file_picks(files: "list[str]", catalog: dict, selection: "dict | None") -> "dict[str, set[str]]":
    """{suite: classes} of the test files the pull request changes: the classes they hold with their collection mates, and the classes that
    run code from them (a base class or a helper). What such a file newly reaches is not in the map, whichever run it was added for."""
    own = [f for f in files if _CS._TEST_PROJECT_FILE.search(f)]
    covering = _covering(selection, set(own))
    out: "dict[str, set[str]]" = {}
    for suite in ("darling", "lite"):
        tree = catalog["classes"].get(suite, {})
        rows = [(catalog.get("files") or {}).get(f) for f in own]
        held = {c for row in rows if row and row["suite"] == suite for c in row["tests"]}
        out[suite] = held | covering.get(suite, set())
        for mark in {t for c in held for t in tree.get(c, ()) if t.startswith(_CS.COLLECTION_PREFIX)}:
            mates = {c for c, t in tree.items() if mark in t and _CS.NO_TESTS_TRAIT not in t}
            if len(mates) <= _CS.COLLECTION_MATE_CAP:
                out[suite] |= mates
    return out


def _changed_since_picks(rules, base: str, files: "list[str]", changed: "list[str]", catalog: dict, selection: "dict | None",
                         old_symbols: str, readers_of) -> "tuple[dict[str, set[str]] | None, str]":
    """({suite: classes}, a note on the linked files) the map picks for the files changed since the earlier run and the files linked to
    them, or (None, why every class must run)."""
    stop = next((f for f in changed if keeps_full(f) or _is_ci_script(f) or f.startswith(".github/") or f in BUILD_SETTINGS_FILES), None)
    if stop:
        return None, f"{stop} changed since run"
    if selection is None or not isinstance(selection.get("map"), dict) or not isinstance(selection.get("shared_diff"), str):
        return None, f"the files changed since cannot be mapped to classes ({(selection or {}).get('error') or 'no readable map or diff'}), after run"
    quiet = [f for f in unknown_paths(rules, changed)]
    known = set(quiet) | set(rules._hits(rules.build["docs"], changed))
    other = next((f for f in changed if f not in known and not _is_code(f) and not _names_nothing(f)
                  and not _CS._TEST_PROJECT_FILE.search(f)), None)
    if other:
        return None, f"{other}, whose users cannot be found by name, changed since run"
    # _diff_of drops the source text that shows an edit inside a multi-line const, so both whole texts are asked too.
    shared = [f for f in changed if f.startswith(_CS.SHARED_PROJECT_DIRS) and not f.endswith(".md")]
    in_old = [f for f in shared if re.search(rf"^diff --git a/{re.escape(f)} b/", old_symbols, re.M)]
    why = _CS.shared_change_reason(shared, selection["shared_diff"]) or _CS.shared_change_reason(in_old, old_symbols)
    if why:
        return None, f"the files changed since cannot be narrowed ({why}), after run"
    # The earlier run's diff too: a name or const this push takes back is only there.
    text = _diff_of(selection["shared_diff"], set(changed)) + "\n" + _diff_of(old_symbols, set(changed))
    tokens, _tests = _CS.changed_symbols(text)
    named = _CS.with_description_classes(_CS.named_classes(_CS.symbol_matches(tokens, set(), _CS.test_file_index(ROOT), None)), changed, ROOT)
    # No `compiled` and no `rung`: a const or enum is then FULL and a migration file selects by the map's edges, both the wider answer.
    picks, why = ready_picks(rules, changed, base, catalog, {"map": selection["map"], "error": "", "now": selection.get("now"),
                                                              "shared_diff": text, "named": named}, quiet=quiet)
    if picks is None:
        return None, f"the test map cannot narrow the files changed since ({why}), after run"
    readers = _readers(catalog, quiet, selection, readers_of, rules) if quiet else {}
    linked = _linked_files(files, changed, selection["shared_diff"], old_symbols)
    covering = _covering(selection, linked)
    # The map's own and files edges cover C# only: a class reaches a linked script by the text it reads.
    reading = _CS.text_pattern_classes(selection["map"], sorted(linked), rules.build["docs"])
    return ({s: set(picks[s]) | set(readers.get(s, ())) | covering.get(s, set()) | reading.get(s, set()) for s in ("darling", "lite")},
            f" and the {len(linked)} files of the pull request that use them" if linked else "")


def narrow_repeat(rules, base: str, files: "list[str]", catalog: "dict | None", selection: "dict | None", repeat: dict, c: dict,
                  readers_of=None, comment_only: "frozenset[str]" = frozenset()) -> "tuple[dict | None, str]":
    """(the plan `c` as class lists without the classes an earlier run passed, a sentence for `why`), or (None, the sentence that says
    why every picked class runs): rule 12. Never raises, and every doubt runs more classes."""
    def whole(why: str) -> "tuple[None, str]":
        # One line: `why` is a line of $GITHUB_OUTPUT, and a reason can hold a tool's error text.
        return None, f"No class is left out as already passed: {' '.join(why.split())} (#13072)."

    try:
        if repeat.get("use") is not True:
            return whole(str(repeat.get("why") or "the earlier run could not be read"))
        run_id, changed = int(repeat["run_id"]), list(repeat["changed"])
        if not files or any(f.startswith("unknown/") for f in files):
            return whole("the list of changed files cannot be trusted")
        if repeat["gone"]:
            return whole(f"{repeat['gone'][0]} is gone from the pull request since run {run_id}")
        catalog = catalog if catalog is not None else load_catalog()
        picks: "dict[str, set[str]]" = {"darling": set(), "lite": set()}
        why = ""
        # Rule 13: only a file the earlier run saw as the base has it is known to differ from that run in comments only.
        comments = [f for f in changed if f in comment_only and f not in repeat.get("earlier", changed)]
        moved = [f for f in changed if f not in comments]
        if moved:
            picks, why = _changed_since_picks(rules, base, files, moved, catalog, selection, repeat["old_symbols"], readers_of)
            if picks is None:
                return whole(f"{why} {run_id}")
        if comments:
            named = _readers(catalog, comments, None, readers_of, rules)
            picks = {s: picks[s] | set(named[s]) for s in picks}
        in_tests = _test_file_picks(files, catalog, selection)
        out = {**c, "areas": "classes", "carried": {}}
        count = {"failed": 0, "unfinished": 0, "changed": 0, "tests": 0, "guard": 0}
        for i, suite in enumerate(("darling", "lite")):
            tree = catalog["classes"].get(suite, {})
            failed = set(repeat["failed"][suite])
            passed = set(repeat["passed"][suite]) - failed
            missing = sorted(failed - tree.keys())
            if missing:
                return whole(f"{missing[0]} failed in run {run_id} and the source scan does not find it")
            if c["areas"] == "classes":
                full = list(c.get(f"{suite}_classes", []))
            else:
                mapped = ((selection or {}).get("map") or {}).get("classes", {}).get(suite, {})
                full = _real(catalog, suite, _selected(tree, LEG_SCOPES[c["areas"]][i], READS_TRAITS[suite]), {*mapped, *passed, *failed})
            guard = {x for x in full if "Stage=Guard" in tree.get(x, ())}
            # A class that failed runs even when the pull request no longer picks it (a newer map can drop it).
            full += sorted(failed - set(full))
            run = []
            for x in full:
                reason = ("failed" if x in failed else "unfinished" if x not in passed else "changed" if x in picks[suite]
                          else "tests" if x in in_tests[suite] else "guard" if x in guard else "")
                if reason:
                    run.append(x)
                    count[reason] += 1
            out["carried"][suite] = [x for x in full if x not in set(run)]
            out[f"{suite}_classes"] = run
            out[f"{suite}_scope"] = "classes" if run else "none"
        left_out = sum(map(len, out["carried"].values()))
        if not left_out:
            return whole(f"run {run_id} passed none that this run can leave out")
        if not sum(count.values()):
            return whole(f"nothing would be left to run after run {run_id}")
        return out, (f"{left_out} classes that run {run_id} of this pull request passed are left out, and {sum(count.values())} run: "
                     f"{count['failed']} failed there, {count['unfinished']} have no passing result there, {count['changed']} are picked "
                     f"for the {len(changed)} files changed since{why}, {count['tests']} are in or use test files of this pull request, "
                     f"{count['guard']} are Guard classes (#13072).")
    except Exception as exc:  # the earlier run is never a reason for a red run
        return whole(f"the earlier run could not be used ({type(exc).__name__}: {str(exc)[:80]})")


def read_repeat(path: str) -> dict:
    """ci-repeat.py's file, or a "not used" answer when it cannot be read."""
    try:
        with open(path, encoding="utf-8") as fh:
            got = json.load(fh)
        if isinstance(got, dict):
            return got
    except (OSError, ValueError):
        pass
    return {"use": False, "why": "the step that reads the earlier run left no readable answer"}


def write_repeat_lists(directory: str, out: "dict[str, str]") -> None:
    """Beside the class lists, for the pull request's next run: carried-<suite>.txt, the classes this run relies on an earlier run for,
    and quarantined.txt, the classes with a test the quarantine leaves out of this run, which the next run does not count as passed."""
    decided = json.loads(out.get("quarantine") or "{}")
    lists = {f"carried-{s}.txt": [x for x in out.get(f"carried_{s}", "").split(",") if x] for s in ("darling", "lite")}
    # A test's name is Namespace.Class.Method, or Namespace.Outer+Nested.Method: every part goes in, so no form of it is missed.
    lists["quarantined.txt"] = sorted({p for h in decided.get("honored", []) for p in re.split(r"[.+/(]", h["name"]) if p})
    for name, rows in lists.items():
        if rows:
            os.makedirs(directory, exist_ok=True)
            with open(os.path.join(directory, name), "w", encoding="utf-8", newline="\n") as fh:
                fh.write("\n".join(rows) + "\n")


def _is_ci_script(f: str) -> bool:
    """True for a file under SCRIPTS_TREE or one of SCRIPT_TOOL_FILES: a change to it runs the script tests (#10424)."""
    return f.startswith(SCRIPTS_TREE) or f in SCRIPT_TOOL_FILES


def _readers(catalog: dict, files: "list[str]", selection: "dict | None",
             readers_of: "Callable[[list[str]], dict[str, list[str]]] | None", rules) -> "dict[str, list[str]]":
    """{suite: [class names]} of the test classes that read `files` as text (#9441, #10543): the source scan's, plus the classes
    the nightly map saw read one of them, that run a test and that the test host lists. Raises when the scan fails."""
    found = (readers_of or _reader_scan)(files)
    seen = _CS.text_pattern_classes((selection or {}).get("map"), files, rules.build["docs"])
    out: "dict[str, list[str]]" = {}
    for suite in ("darling", "lite"):
        runs = {c for c, t in catalog["classes"].get(suite, {}).items() if _CS.NO_TESTS_TRAIT not in t}
        names = list(found.get(suite, [])) + sorted(seen.get(suite, ()))
        out[suite] = _real(catalog, suite, [c for c in dict.fromkeys(names) if c in runs])
    return out


# The trait of the classes a suite runs when only the files it reads changed (estimate's reads_trait).
READS_TRAITS = {"darling": "Reads=Lite", "lite": "Reads=Darling"}


def _with_classes(res: dict, catalog: dict, extra: "dict[str, list[str]]") -> dict:
    """The plan `res` as an explicit class list for each suite, plus the `extra` classes (#10543). The runners take a suite in
    full or a class list of both, so a suite `res` runs in full (or as its reads scope) is written out as the classes it runs:
    the same classes, by the rule _selected applies. A plan of every area is returned as it is: it already runs every class."""
    if res["areas"] == "all":
        return res
    out = {k: v for k, v in res.items() if k not in ("darling_classes", "lite_classes")}
    out["areas"] = "classes"
    for suite in ("darling", "lite"):
        scope = res.get(f"{suite}_scope", "none")
        base = list(res.get(f"{suite}_classes", [])) if scope == "classes" else _real(
            catalog, suite, _selected(catalog["classes"].get(suite, {}), scope, READS_TRAITS[suite]))
        names = list(dict.fromkeys(base + list(extra.get(suite, []))))
        out[f"{suite}_classes"] = names
        out[f"{suite}_scope"] = "classes" if names else "none"
    return out


def _all_docs(rules, files: "list[str]") -> bool:
    """True when every file is documentation, so the class scan is not needed."""
    return bool(files) and set(rules._hits(rules.build["docs"], files)) >= set(files)


def _may_narrow(files: "list[str]") -> bool:
    """True when the plan may need the class catalog: a test class file changed, or a CI script under SCRIPTS_TREE (#7743). A
    SCRIPT_TOOL_FILES file (#10405) is a CI script too but is not tested here: rule 9 loads the catalog itself when it needs it."""
    return any(f.endswith(".cs") and f.startswith(tuple(TEST_TREES.values())) or f.startswith(SCRIPTS_TREE) for f in files)


def _bool(v: bool) -> str:
    return "true" if v else "false"


def parse_bool(text: str) -> bool:
    return str(text).strip().lower() in ("true", "1", "yes")


def parse_labels(text: str) -> "list[str]":
    """toJSON(labels.*.name) gives a JSON array; a comma list is accepted too."""
    text = (text or "").strip()
    if not text:
        return []
    if text.startswith("["):
        try:
            return [str(x) for x in json.loads(text)]
        except ValueError:
            pass
    return [x.strip() for x in text.split(",") if x.strip()]


def build_selection(map_path: str, map_error: str, root: str = ROOT, event: str = "pull_request",
                    files: "list[str] | None" = None, comment_only: "frozenset[str]" = frozenset()) -> dict:
    """The input of ready_picks for a pull request run (#7728): the map file the workflow downloaded, or why there is none, and
    the two things map_select reads from the pull request's own change. The checkout is the pull request's merge commit, so its
    change is `HEAD^1..HEAD`. A dev push (#7819) checks out the pushed commit, whose change against its first parent is the same
    range; pr.yml has already made sure the push is that one commit. A map that cannot be read, or a diff that cannot be read,
    leaves `map` None: the run is FULL. `files` (the change's file list) adds to `named` the classes that measure served MCP tool
    descriptions when a changed file declares MCP tools (#9779).
    The `comment_only` files (rule 13) are left out of the change."""
    files = [f for f in files or [] if f not in comment_only]
    out: dict = {"map": None, "error": map_error or "no test map was downloaded", "now": None, "shared_diff": None, "named": None,
                 "compiled": None}
    if not map_path or not os.path.isfile(map_path):
        return out
    loaded = _CS.load_map(map_path)
    if not isinstance(loaded, dict):
        out["error"] = "the downloaded test map cannot be read"
        return out
    try:
        if event == "pull_request" and _CS._git(root, "rev-parse", "-q", "--verify", "HEAD^2") is None:
            out["error"] = "the checkout is not the pull request's merge commit, so its change cannot be read"
            return out
        if event != "pull_request" and _CS._git(root, "rev-parse", "-q", "--verify", "HEAD^1") is None:
            out["error"] = "the pushed commit has no parent in the checkout, so its change cannot be read"
            return out
        text = _CS.symbol_diff_text(root, "HEAD^1", "HEAD")
        if text is None:
            out["error"] = "the pull request's diff could not be read"
            return out
        if comment_only:
            text = _without_files(text, comment_only)
        tokens, _tests = _CS.changed_symbols(text)
        index = _CS.test_file_index(root)
        out["shared_diff"] = text
        # #10543: the readers of a shared const or enum the change edits, so map_select narrows that change instead of FULL.
        shared = [f for f in files or [] if f.startswith(_CS.SHARED_PROJECT_DIRS)]
        # #11437: a change that only adds a migration rung leaves the three store files out of the map walk, and out of the shared const rule.
        if any(f in _CS.RUNG_FILES for f in files or []):
            check = _CS.rung_check(root, "HEAD^1", "HEAD", files)
            if check["ok"]:
                out["rung"] = {"files": check["files"], "versions": check["versions"], "classes": _CS.rung_classes(root)}
                shared = [f for f in shared if f not in check["files"]]
            else:
                out["rung_reason"] = check["reason"]
        out["compiled"] = _CS.compiled_readers(root, _CS.compiled_names(shared, text), index)
        # The files a changed const is compiled into count as changed for the description rule: a tool's [Description(...)]
        # copies the value and runs no code, so no coverage edge reaches the classes that measure the descriptions.
        out["named"] = _CS.with_description_classes(
            _CS.named_classes(_CS.symbol_matches(tokens, set(), index, None)), files or [], root, compiled=out["compiled"])
    except Exception as exc:  # never red because of the map
        out["error"] = f"the pull request's diff could not be read ({type(exc).__name__})"
        return out
    out["map"], out["error"] = loaded, ""
    return out


CLASS_LIST_KEYS = ("darling_classes", "lite_classes", "self_test_darling", "self_test_lite", "self_test_note", "repeat_note", "carried_darling", "carried_lite")


def fetch_nightly_map(dest: str) -> "tuple[str, str]":
    """(path, error): the newest nightly test map, fetched as pr.yml's "Fetch the newest nightly test map" step does. A CI scripts
    change needs the map for its self-test leg even when that step's download failed (#7743), so the plan fetches it
    itself, only then. Needs GITHUB_REPOSITORY and GH_TOKEN (the plan step has both). Never raises."""
    repo = os.environ.get("GITHUB_REPOSITORY", "")
    if not repo or not os.environ.get("GH_TOKEN"):
        return "", "GITHUB_REPOSITORY or GH_TOKEN is not set, so the nightly test map was not fetched"

    def gh(*args: str) -> "subprocess.CompletedProcess[str]":
        return subprocess.run(["gh", *args], capture_output=True, text=True, timeout=120, check=False)

    try:
        listing = gh("run", "list", "--repo", repo, "--workflow", "nightly.yml", "--branch", "dev", "--status", "success",
                     "--limit", "30", "--json", "databaseId", "--jq", ".[].databaseId")
        ids = listing.stdout.split()
        if not ids:
            return "", f"the nightly run list could not be read: {listing.stderr[:200].strip()}"
        os.makedirs(dest, exist_ok=True)
        error = "no successful nightly run on dev has a test-map artifact"
        for run_id in ids:
            got = gh("run", "download", run_id, "--repo", repo, "--name", "test-map", "--dir", dest)
            path = os.path.join(dest, "test-map.json.gz")
            if got.returncode == 0 and os.path.isfile(path) and os.path.getsize(path) > 0:
                return path, ""
            error = f"the test-map artifact of nightly run {run_id} could not be downloaded: {got.stderr[:200].strip()}"
        return "", error
    except Exception as exc:  # the map is never a reason for a red run
        return "", f"the nightly test map could not be fetched ({type(exc).__name__})"


def write_leg_extras(directory: str, out: "dict[str, str]", root: str = ROOT) -> None:
    """Beside the class lists, the files the legs of a CI scripts change read (#7743): script-tests.txt (the Python tests the
    script-tests job runs, one repo path a line); and, when the plan added the self-test leg, self-test.txt (its note) with
    self-test-darling-classes.txt and self-test-lite-classes.txt (an empty list writes no file). run-ci-leg.ps1 finds the self-test
    leg by self-test.txt: the last leg runs those lists, the others cut the class lists over one leg fewer."""
    if out.get("script_tests") == "true":
        tests = sorted(f for f in os.listdir(os.path.join(root, *SCRIPT_TESTS_DIR.strip("/").split("/"))) if f.endswith(".py"))
        os.makedirs(directory, exist_ok=True)
        with open(os.path.join(directory, "script-tests.txt"), "w", encoding="utf-8", newline="\n") as fh:
            fh.write("\n".join(SCRIPT_TESTS_DIR + t for t in tests) + "\n")
    if out.get("self_test_note"):
        os.makedirs(directory, exist_ok=True)
        with open(os.path.join(directory, "self-test.txt"), "w", encoding="utf-8", newline="\n") as fh:
            fh.write(out["self_test_note"] + "\n")
        for suite in ("darling", "lite"):
            names = [x for x in out.get(f"self_test_{suite}", "").split(",") if x]
            if names:
                with open(os.path.join(directory, f"self-test-{suite}-classes.txt"), "w", encoding="utf-8", newline="\n") as fh:
                    fh.write("\n".join(names) + "\n")


def write_class_lists(directory: str, out: "dict[str, str]") -> "list[str]":
    """Write each non-empty class list of a plan as `<suite>-classes.txt`, one simple name a line, and return the `key=value`
    lines that say so: class_lists and the two counts (#7734). A list as an output and an environment variable stopped at
    about 980 Darling classes (a Windows variable holds 32,767 characters); the legs read the file instead. An empty list
    writes no file, so a leg finds only the suites the plan runs."""
    counts = {}
    for suite in ("darling", "lite"):
        names = [x for x in out.get(f"{suite}_classes", "").split(",") if x]
        counts[suite] = len(names)
        if names:
            os.makedirs(directory, exist_ok=True)
            with open(os.path.join(directory, f"{suite}-classes.txt"), "w", encoding="utf-8", newline="\n") as fh:
                fh.write("\n".join(names) + "\n")
    return [f"class_lists={_bool(any(counts.values()))}", f"darling_class_count={counts['darling']}",
            f"lite_class_count={counts['lite']}"]


def quarantine_list_text(event: str, path: str, repo_dir: str = ".") -> "str | None":
    """The text of the CI quarantine list this run reads (#10400), or None when it cannot be read (nothing is then
    quarantined). A pull request reads its BASE's copy, HEAD^1 of the merge commit, so a line a pull request adds takes no
    effect on its own run. A dev push and the hourly run read the checked-out file at `path`. A copy that is not UTF-8 is
    unreadable: the plan job must not fail on it."""
    try:
        if event == "pull_request":
            shown = subprocess.run(["git", "show", "HEAD^1:.github/ci-quarantine.txt"], capture_output=True, cwd=repo_dir,
                                   timeout=60, check=False)
            return shown.stdout.decode("utf-8") if shown.returncode == 0 else None
        with open(os.path.join(repo_dir, path), encoding="utf-8") as fh:
            return fh.read()
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


def quarantine_for_run(event: str, dev_run: bool, list_text: "str | None", selection: "dict | None", now=None) -> "tuple[str, list[str]]":
    """(decision JSON on one line, job summary lines) of the CI quarantine for this run (#10400), or ("", []) when the run
    honors nothing and has nothing to say. `list_text` is quarantine_list_text()'s answer. A pull request leaves a quarantined
    test out unless its own selection reaches the test (mode pull_request). The hourly full run on dev (`dev_run`) runs it and
    tolerates its failure (mode dev). A push to dev is in mode dev too, but plans no test legs (#10785), so it runs no test and the
    summary says the hourly run is where the entry applies. Any other run (a manual full run of another branch) ignores the
    file. Every honored entry is listed in the summary."""
    mode = "pull_request" if event == "pull_request" else "dev" if dev_run and event in ("push", "workflow_dispatch") else ""
    if not mode:
        return "", []
    if list_text is None:
        return "", []
    entries, bad = _CS.parse_quarantine(list_text)
    when = now or _CS.datetime.datetime.now(_CS.datetime.timezone.utc)
    sel = selection.get("sel") if isinstance(selection, dict) else None
    decided = _CS.quarantine_decide(entries, when, sel, mode)
    lines: "list[str]" = []
    if entries or bad:
        lines.append("### CI quarantine")
        verb = ("left out of this pull request's run" if mode == "pull_request"
                else "no test runs on a dev push (#10785), the hourly full run runs it and a failure of it alone does not fail that run"
                if event == "push"
                else "run here, and a failure of it alone does not fail this dev run")
        for h in decided["honored"]:
            lines.append(f"- {h['name']} ({h['issue']}): {verb}")
        for i in decided["ignored"]:
            lines.append(f"- not honored: {i['name']}: {i['reason']}")
        for b in bad:
            lines.append(f"- not honored: {b}: malformed line (expected: test | run id | UTC time | #issue)")
    return (json.dumps(decided, separators=(",", ":")) if decided["honored"] else ""), lines


def main(argv: "list[str]") -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--event", required=True, choices=["pull_request", "push", "workflow_dispatch"])
    ap.add_argument("--base", default="dev", help="the base branch of a pull request; the pushed branch for a push")
    ap.add_argument("--head-ref", default="", help="the head branch of a pull request")
    ap.add_argument("--draft", default="false", help="accepted and ignored (#10387): a draft plans as a ready pull request does")
    ap.add_argument("--map", default=None, help="the nightly test-map.json.gz a pull request picks its classes from (#7728); give it "
                                                "(even empty) to turn the map rule on")
    ap.add_argument("--map-error", default="", help="why there is no map file: the plan says it in `why` and runs every class")
    ap.add_argument("--labels", default="", help="a JSON array or a comma list")
    ap.add_argument("--files-file", help="changed files, one a line (default: stdin)")
    ap.add_argument("--github-output", help="also append the outputs to this file ($GITHUB_OUTPUT)")
    ap.add_argument("--decide-only", action="store_true",
                    help="answer only run and build, with no catalog, map or scan: the build jobs' early check (#10053)")
    ap.add_argument("--class-lists-dir", default=None,
                    help="write the selected class lists here, one name a line, as darling-classes.txt and lite-classes.txt (#7734), "
                         "and leave the lists out of the outputs; without it the outputs carry the comma lists")
    ap.add_argument("--quarantine-file", default=None,
                    help="the CI quarantine list in the work tree (a push reads it, a pull request run reads its base's copy instead, #10400)")
    ap.add_argument("--dev-run", default="false", help="true when the run is on the dev branch (a push or the hourly full run)")
    ap.add_argument("--summary-file", default=None, help="append the quarantine summary lines here ($GITHUB_STEP_SUMMARY)")
    ap.add_argument("--repeat", default=None, help="ci-repeat.py's answer on the pull request's earlier run (rule 12, #13072)")
    args = ap.parse_args(argv)

    if args.files_file:
        with open(args.files_file, encoding="utf-8") as fh:
            text = fh.read()
    else:
        text = sys.stdin.read()
    files = [ln.strip() for ln in text.splitlines() if ln.strip()]

    selection = None
    if args.decide_only:
        out = plan(args.event, args.base, args.head_ref, parse_labels(args.labels), files, _CS.Rules(), decide_only=True,
                   selection={"map": None, "error": "", "now": None, "shared_diff": None, "named": None}
                   if args.event == "push" else None)
        lines = [f"run={out['run']}", f"build={out['build']}"]
        print("\n".join(lines))
        if args.github_output:
            with open(args.github_output, "a", encoding="utf-8", newline="\n") as fh:
                fh.write("\n".join(lines) + "\n")
        return 0
    # A pull request and a dev push (#7819) pick their classes from the map; the hourly workflow_dispatch run has no file list.
    rules = _CS.Rules()
    comment_only = frozenset() if _settled_reason(args.event, args.base, {}) else comment_only_files(rules, args.event, files)
    if args.event in ("pull_request", "push") and args.map is not None:
        selection = build_selection(args.map, args.map_error, event=args.event, files=files, comment_only=comment_only)
    def self_test_map() -> "tuple[object, str]":
        # The map the pull request's download step fetched, or else one fetched here (#7743).
        if selection is not None and isinstance(selection.get("map"), dict):
            return selection["map"], ""
        path, error = (args.map, args.map_error) if args.map and os.path.isfile(args.map) else fetch_nightly_map("test-map-download")
        if not path:
            return None, error or args.map_error
        loaded = _CS.load_map(path)
        return (loaded, "") if isinstance(loaded, dict) else (None, "the downloaded test map cannot be read")

    out = plan(args.event, args.base, args.head_ref, parse_labels(args.labels), files,
               rules, selection=selection, self_test_map=self_test_map, comment_only=comment_only,
               repeat=read_repeat(args.repeat) if args.repeat is not None else None)
    if out.get("repeat_note") and args.summary_file:
        with open(args.summary_file, "a", encoding="utf-8", newline="\n") as fh:
            fh.write(out["repeat_note"] + "\n")
    if args.quarantine_file:
        decision, summary = quarantine_for_run(args.event, parse_bool(args.dev_run), quarantine_list_text(args.event, args.quarantine_file),
                                               selection)
        out["quarantine"] = decision
        for line in summary:
            print(line)
        if summary and args.summary_file:
            with open(args.summary_file, "a", encoding="utf-8", newline="\n") as fh:
                fh.write("\n".join(summary) + "\n")
    lines = [f"{k}={v}" for k, v in out.items()]
    if args.class_lists_dir is not None:
        lines = [f"{k}={v}" for k, v in out.items() if k not in CLASS_LIST_KEYS]
        lines += write_class_lists(args.class_lists_dir, out)
        write_leg_extras(args.class_lists_dir, out)
        write_repeat_lists(args.class_lists_dir, out)
    print("\n".join(lines))
    if out["legs"] != "0":
        print(f"legs: {out['legs']} chosen ({out['test_minutes']} weighted test minutes)")
    if args.github_output:
        with open(args.github_output, "a", encoding="utf-8", newline="\n") as fh:
            fh.write("\n".join(lines) + "\n")
    return 0


_CS = _load_ci_select()

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
