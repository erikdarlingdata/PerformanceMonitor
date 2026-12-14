#!/usr/bin/env python3
"""Checks for run-ci-leg.ps1's dry run (#10636). Run: python -I .github/scripts/tests/run-ci-leg-dry-run-slices-test.py

  - a suite's slice that is empty on one leg runs nothing and does not fail the leg, in every plan and not only the classes plan:
    the packer places a class where the leg's modelled time grows least, so a leg can get no Lite class while the other legs run
    them all. The dry run prints what the real leg does with that slice, once (#10662), and the partition check still passes;
  - every run writes its class, parts and quarantine files in a temp folder of its own, so two runs at once on one machine (two dry
    runs from different worktrees) do not overwrite each other's files. #10662: two runs of the same leg at once, so a folder named
    by the leg and not by the run fails. Both runs hold at a rendezvous before and after the leg (bounded-children-test.py), and the
    folders are counted while both still run, so a serial run of the two fails the check.
Every run here has a temp root the test owns, and each wait is bounded from the run's launch: a run that stalls is stopped with every
process it started, and fails its check (#10662).
The dry run reads the class lists from the weights files when no test assembly is built, so these need no build.
CI's scripts leg runs every .py file of this folder when a change touches only .github/scripts/."""
import hashlib
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
_spec = importlib.util.spec_from_file_location("bounded_children", os.path.join(here, "bounded-children-test.py"))
bounded = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bounded)
scripts = os.path.normpath(os.path.join(here, ".."))
repo = os.path.normpath(os.path.join(scripts, "..", ".."))
leg_script = os.path.join(scripts, "run-ci-leg.ps1")
failures = []
# A dry run takes seconds, the all-legs one well under a minute: the bound only stops a run that stalls.
WAIT_SECONDS = 600


def check(name, ok, detail=""):
    if not ok:
        failures.append(f"{name}: {detail}")


pwsh = shutil.which("pwsh")
if not pwsh:
    print("FAIL pwsh is not on the PATH: run-ci-leg.ps1 needs PowerShell 7")
    sys.exit(1)


# Empty collection scans (every class is a main class), as the build job hands a leg its own: a dry run that scanned the test
# sources for collections read both trees, about 20 s, in every run, and the checks here do not depend on which process a class is in.
scan_dir = tempfile.TemporaryDirectory()
# A leg refuses a scan from another commit and one with no `use` or `serial` line (#10650), so each scan names this commit and holds
# one `use` line for a class that does not exist.
head = subprocess.run(["git", "-C", scripts, "rev-parse", "HEAD"], capture_output=True, text=True, check=True, timeout=60).stdout.strip()
# #10655: a scan also carries the `dir` and `tree` lines of its tests folder, which `ci-collections-scan.py fingerprint` prints.
for suite, tests in (("darling", "Darling/Darling.Tests"), ("lite", "Lite.Tests")):
    header = subprocess.run([sys.executable, "-I", os.path.join(scripts, "ci-collections-scan.py"), "fingerprint", os.path.join(repo, tests)],
                            capture_output=True, text=True, check=True, timeout=WAIT_SECONDS).stdout.replace("\r", "")
    with open(os.path.join(scan_dir.name, f"ci-collections-{suite}.txt"), "w", encoding="utf-8", newline="\n") as f:
        row = "use\tNoSuchClass\tsome-collection"
        # #10667: the body line counts the rows and digests them
        f.write(f"rev\t{head}\n{header}body\t1\t{hashlib.sha256(row.encode('utf-8')).hexdigest()}\n{row}\n")


out_dir = tempfile.TemporaryDirectory()


def temp_env():
    """(the folder, an environment whose temp root is that folder): a temp root the test owns, removed at exit."""
    root = tempfile.TemporaryDirectory()
    return root, dict(os.environ, TMP=root.name, TEMP=root.name, TMPDIR=root.name)


def start(name, argv, env):
    """Starts a process with its output in a file of its own, so the runs below go at once and none blocks on a full pipe. Its wait
    is bounded from here."""
    log = open(os.path.join(out_dir.name, name + ".log"), "w", encoding="utf-8")
    p = bounded.launch(argv, WAIT_SECONDS, cwd=repo, env=env, stdout=log, stderr=subprocess.STDOUT, text=True)
    log.close()
    return p


def dry_run(name, args, env):
    return start(name, [pwsh, "-NoProfile", "-File", leg_script, "-DryRun", "-CollectionScanDir", scan_dir.name] + args, env)


def held_dry_run(name, args, env, rendezvous, me):
    """A dry run that holds at the rendezvous before and after the leg (bounded-children-test.py held_command)."""
    env = dict(env, LEG_SCRIPT=leg_script, SCAN_DIR=scan_dir.name, HOLD_DIR=rendezvous, HOLD_ME=str(me))
    call = "& $env:LEG_SCRIPT -DryRun -CollectionScanDir $env:SCAN_DIR " + " ".join(args)
    return start(name, [pwsh, "-NoProfile", "-Command", bounded.held_command(call, 2)], env)


def finish(name, p):
    """(exit code, the run's output). A run still going at its bound is stopped with its descendants, and its code is 'timeout'."""
    code, _ = bounded.finish(p)
    with open(os.path.join(out_dir.name, name + ".log"), encoding="utf-8", errors="replace") as f:
        return code, f.read()


def run_folders(root):
    """The run folders under a temp root: each folder that holds a class list."""
    return [d for d in os.listdir(root)
            if os.path.isdir(os.path.join(root, d)) and any(f.endswith("-classes.txt") for f in os.listdir(os.path.join(root, d)))]


def note_count(out):
    """(empty slices, empty-slice notes) in a dry run's output."""
    zero = len(re.findall(r"^::group::(?:Darling|Lite)\.Tests slice, leg \d+ - 0 of \d+ classes", out, re.M))
    notes = len(re.findall(r"no class in this slice|none of the named classes is in this slice", out))
    return zero, notes


# The same leg twice at once, sharing a temp root the test owns: each run leaves its own folder of class lists. They start first and
# run while the checks below read their leg counts and start their runs.
temp, env = temp_env()
rendezvous = bounded.new_rendezvous(os.path.join(out_dir.name, "rendezvous"))
same = {i: held_dry_run(f"leg1-run{i}", ["-Leg", "1", "-LegCount", "2", "-Areas", "darling"], env, rendezvous, i) for i in (1, 2)}

# The Lite classes that read a Darling file are few (the -Areas darling scope). With more legs than there are such classes, some
# leg gets none of them, whatever the cut is.
reads = subprocess.run([sys.executable, "-I", os.path.join(scripts, "ci-select.py"), "reads-classes", "--suite", "lite"],
                       cwd=repo, capture_output=True, text=True, timeout=WAIT_SECONDS)
lite_reads = [ln for ln in reads.stdout.splitlines() if ln.strip()]
check("ci-select.py reads-classes lists Lite classes", reads.returncode == 0 and lite_reads, reads.stderr.strip()[:200])
every = None
every_temp, every_env = temp_env()
if lite_reads:
    legs = len(lite_reads) + 3
    every = dry_run("all-legs", ["-LegCount", str(legs), "-Areas", "darling", "-AllLegs"], every_env)

# The classes plan: one named Lite class over more legs than the weights file has classes of that name, so a leg's Lite slice is empty.
def pick_lite_class(names, declared):
    """#10667: the first of the sorted weights-file names whose class the test sources still declare. A built checkout lists its
    classes from the assembly, so the first entry of a weights file that is a step behind (a class since renamed or deleted) names
    no class there, and the leg fails for a reason that has nothing to do with the slices."""
    return next((n for n in sorted(names) if re.split(r"[.+/]", n)[-1].split("`")[0] in declared), None)


# A weights file whose first entry names a class that no longer exists still gives a class that does.
check("a stale first Lite entry is passed over", pick_lite_class(["Lite.Tests.AaaGoneTests", "Lite.Tests.RealTests", "Lite.Tests.Outer+Inner"],
                                                                 {"RealTests", "Inner"}) == "Lite.Tests.Outer+Inner",
      f"picked {pick_lite_class(['Lite.Tests.AaaGoneTests', 'Lite.Tests.RealTests', 'Lite.Tests.Outer+Inner'], {'RealTests', 'Inner'})!r}")
check("a weights file naming no declared class picks none", pick_lite_class(["Lite.Tests.GoneTests"], {"RealTests"}) is None)

_lite_spec = importlib.util.spec_from_file_location("lite_shard_pack", os.path.join(scripts, "lite-shard-pack.py"))
lite_pack = importlib.util.module_from_spec(_lite_spec)
sys.dont_write_bytecode = True
_lite_spec.loader.exec_module(lite_pack)
with open(os.path.join(scripts, "lite-shard-weights.json"), encoding="utf-8") as f:
    lite_names = sorted(json.load(f)["classes"])
picked = pick_lite_class(lite_names, lite_pack.declared_class_names())
if picked is None:
    print("FAIL no class of lite-shard-weights.json is declared in the test sources")
    sys.exit(1)
named = re.split(r"[.+/]", picked)[-1]
named_legs = sum(1 for n in lite_names if re.split(r"[.+/]", n)[-1] == named) + 1
classes_temp, classes_env = temp_env()
classes_run = dry_run("classes-plan", ["-LegCount", str(named_legs), "-Areas", "classes", "-OnlyLiteClasses", named, "-AllLegs"], classes_env)

# Both runs ran their leg and wait at the rendezvous: the folders are counted while both are still alive.
met = bounded.held_at_rendezvous(rendezvous, list(same.values()))
folders = run_folders(temp.name)
bounded.release(rendezvous)
check("two runs of the same leg reach the rendezvous while both run", met, f"marks: {sorted(os.listdir(rendezvous))}")
for i, p in same.items():
    code, out = finish(f"leg1-run{i}", p)
    check(f"dry run {i} of leg 1 exits 0", code == 0, f"exit {code}; output tail: {out[-300:]!r}")
check("two runs of the same leg at once each write their class lists in a folder of their own", len(folders) == 2, f"folders with class lists: {folders}")

if every is not None:
    code, out = finish("all-legs", every)
    empty = re.findall(r"^lite shard \d+: no class in this slice", out, re.M)
    check("an empty Lite slice on a leg of the darling plan runs no test and does not fail", len(empty) >= legs - len(lite_reads),
          f"{len(empty)} empty Lite slices over {legs} legs for {len(lite_reads)} classes; output tail: {out[-300:]!r}")
    check("the partition check passes with empty slices", code == 0 and "0 in more than one slice" in out and "FAILED" not in out,
          f"exit {code}; output tail: {out[-300:]!r}")
    zero, notes = note_count(out)
    check("the darling plan notes each empty slice once", zero >= 1 and notes == zero, f"{zero} empty slices, {notes} notes")
    check("the all-legs run writes its files under its own temp root", len(run_folders(every_temp.name)) == 1,
          f"folders with class lists: {run_folders(every_temp.name)}")

code, out = finish("classes-plan", classes_run)
check("the classes plan dry run exits 0", code == 0, f"exit {code}; output tail: {out[-300:]!r}")
zero, notes = note_count(out)
check("the classes plan notes each empty slice once, not twice", zero >= 1 and notes == zero, f"{zero} empty slices, {notes} notes; output tail: {out[-300:]!r}")

# #10889: each suite is cut on its own, so a suite's partition does not depend on the other suite's class list. A leg starts its Lite
# processes before it has the Darling build, so every leg must derive the same Lite partition whatever the Darling list is. The same
# 12 legs and the same Lite list run beside five Darling lists, and the Lite slice of every leg must be the same under all of them.
# The joint cut (#10623) placed a Lite class where the leg's modelled time grew least, which depended on the Darling main load of each
# leg, so it moved Lite classes between legs when the Darling list changed.
def simple_names(path, keep=None):
    with open(os.path.join(scripts, path), encoding="utf-8") as f:
        weights = json.load(f)["classes"]
    out = []
    for n in sorted(weights, key=lambda n: -weights[n]):
        simple = re.split(r"[.+/]", n)[-1]
        if simple not in out and (keep is None or simple in keep):
            out.append(simple)
    return out


separate_temp, separate_env = temp_env()
lite_list = simple_names("lite-shard-weights.json", lite_pack.declared_class_names())
darling_all = simple_names("darling-shard-weights.json")
third = len(darling_all) // 3
darling_lists = {"none": [], "heaviest": darling_all[:25], "lightest": darling_all[-300:], "all": darling_all, "middle": darling_all[third:third + 400]}
separate_files = {}
for name, names in [("lite", lite_list)] + list(darling_lists.items()):
    separate_files[name] = os.path.join(out_dir.name, f"separate-{name}.txt")
    with open(separate_files[name], "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(names) + ("\n" if names else ""))
separate_runs = {}
for name in darling_lists:
    extra = ["-OnlyDarlingClassesFile", separate_files[name]] if darling_lists[name] else []
    separate_runs[name] = dry_run(f"separate-{name}", ["-LegCount", "12", "-Areas", "classes", "-OnlyLiteClassesFile", separate_files["lite"], "-AllLegs"] + extra, separate_env)


def lite_slices(out):
    """{leg: sorted classes} of the `Lite.Tests slice, leg K` groups of an all-legs dry run."""
    legs, current = {}, None
    for ln in out.splitlines():
        m = re.match(r"::group::Lite\.Tests slice, leg (\d+) - ", ln)
        if m:
            current = legs.setdefault(int(m.group(1)), [])
        elif ln.startswith("::endgroup::"):
            current = None
        elif current is not None and ln.strip():
            current.append(ln.strip())
    return {k: sorted(v) for k, v in legs.items()}


separate_results = {}
for name, p in separate_runs.items():
    code, out = finish(f"separate-{name}", p)
    check(f"[Darling list {name}] the dry run exits 0 with every class in one slice", code == 0 and "0 in more than one slice" in out, f"exit {code}; output tail: {out[-300:]!r}")
    separate_results[name] = lite_slices(out)
base = separate_results.get("none", {})
# The dry run's own partition check (above) proves each picked class is in exactly one slice, so only the shape is checked here.
check("the Lite cut gives each of 12 legs a slice with classes", len(base) == 12 and all(base.values()), f"{len(base)} legs, {sorted(len(v) for v in base.values())}")
for name, got in separate_results.items():
    moved = sorted(k for k in set(base) | set(got) if base.get(k) != got.get(k))
    check(f"the Lite partition is the same with Darling list '{name}' as with none", not moved, f"legs whose Lite slice changed: {moved}")

if failures:
    print("\n".join("FAIL " + f for f in failures))
    sys.exit(1)
print("run-ci-leg-dry-run-slices-test passed")
