#!/usr/bin/env python3
"""run-ci-leg.ps1's leg plan (#10859): the plan job cuts every leg's slices and parts once, and a leg reads its own part.
Run: python -I .github/scripts/tests/run-ci-leg-plan-test.py

  - `-DryRun -AllLegs -WriteLegPlan` writes a plan whose legs hold every class of each suite exactly once (#10889: each suite is cut on its
    own, the Lite cut apart from the Darling cut), and each leg's classes are
    the ones the leg's own cut (`-DryRun -Leg K`, no plan) gives it;
  - a leg that reads the plan (`-LegPlanFile`) prints the same slice and the same P and M parts as its own cut does;
  - a class the plan does not know (new since the tables were made) runs on exactly one leg, the one its name hashes to, so no class
    runs twice or never;
  - a plan for another commit or another leg count fails the leg, and a missing file cuts as before.
The runs share one collection scan made up front the way a build job makes it (ci-collections-scan.py, read through -CollectionScanDir), so
no run scans the test sources again (that scan was about 23 s of each run's 25 s), and independent runs go four at a time (#10859). One run
of the `all` pass has no scan folder and must cut leg 1 as the scan-folder run does, so the leg's own scan stays covered.
Each of these runs for -Areas all, lite and darling: the lite and darling scopes narrow the other suite to the classes that read the
area's files, and the plan's legs must still cover each class of every listed suite once.
The dry run reads the class lists from the weights tables when no test assembly is built, and from the built listing when one is, in
both the plan and the leg, so the checks hold either way. CI's scripts leg runs every .py file of this folder when a change touches
only .github/scripts/. Skipped with a note when pwsh is not on PATH."""
import hashlib
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor

here = os.path.dirname(os.path.abspath(__file__))
scripts = os.path.normpath(os.path.join(here, ".."))
repo = os.path.normpath(os.path.join(scripts, "..", ".."))
leg_script = os.path.join(scripts, "run-ci-leg.ps1")
pwsh = shutil.which("pwsh")
if not pwsh:
    print("run-ci-leg-plan: pwsh is not on PATH, so the leg plan was not exercised")
    sys.exit(0)

LEGS = 3
WORKERS = 4  # the CI runner has 4 cores
failures = []
timings = []  # (seconds, what) of every pwsh run, so a slow run shows in the log
started = time.monotonic()
scan_dir = None  # the build jobs' scan of both suites, made once in the main block below

# The packer's own hash cut, loaded from the packer, not copied: a class the plan does not know goes to the leg this names (#10859).
_pack_spec = importlib.util.spec_from_file_location("darling_shard_pack", os.path.join(scripts, "darling-shard-pack.py"))
_pack = importlib.util.module_from_spec(_pack_spec)
_pack_spec.loader.exec_module(_pack)
hash_shard = _pack.hash_shard


def first_byte_shard(name):
    return hashlib.sha256(name.encode("utf-8")).digest()[0] % LEGS


def check(name, ok, detail=""):
    if not ok:
        failures.append(f"FAIL {name}: {detail}")
    return ok


def run(areas, *extra, scan=True):
    """One dry run. scan=False is a run that does its own work: it scans the test sources and asks ci-select.py, as a leg does."""
    scan_args = ["-CollectionScanDir", scan_dir, "-ReadsClassesDir", scan_dir] if scan else []
    began = time.monotonic()
    done = subprocess.run([pwsh, "-NoProfile", "-File", leg_script, "-LegCount", str(LEGS), "-Areas", areas, "-DryRun", *scan_args, *extra],
                          cwd=repo, capture_output=True, text=True, timeout=900)
    timings.append((time.monotonic() - began, f"{areas} {' '.join(os.path.basename(a) for a in extra)}{'' if scan else ' (no scan folder)'}"))
    return done


# One pool for the whole script, so the three -Areas passes below overlap and at most WORKERS pwsh processes run at once.
pool = ThreadPoolExecutor(max_workers=WORKERS)


def run_together(jobs):
    """Each (areas, extra args, scan) job as its own process on the shared pool, results in the order given."""
    futures = [pool.submit(run, areas, *extra, scan=scan) for areas, extra, scan in jobs]
    return [f.result() for f in futures]


def make_scan(folder):
    """The scan each build job makes beside its compile: both suites at once, then waited for. The folder also gets the two lists a dry run
    asks ci-select.py reads-classes for (reads-<suite>.txt), so no run reads the test sources for them again."""
    reads = {}
    for suite in ("darling", "lite"):
        out = open(os.path.join(folder, f"reads-{suite}.txt"), "w", encoding="utf-8")
        reads[suite] = (subprocess.Popen([sys.executable, "-I", os.path.join(scripts, "ci-select.py"), "reads-classes", "--suite", suite],
                                         cwd=repo, stdout=out, stderr=subprocess.PIPE, text=True), out)
    for suite, tests in (("darling", "Darling/Darling.Tests"), ("lite", "Lite.Tests")):
        started = subprocess.run([sys.executable, "-I", os.path.join(scripts, "ci-collections-scan.py"), "start", suite, tests, "--out-dir", folder],
                                 cwd=repo, capture_output=True, text=True, timeout=300)
        check(f"the {suite} collection scan starts", started.returncode == 0, (started.stdout + started.stderr)[-300:])
    for suite, (proc, out) in reads.items():
        err = proc.communicate(timeout=300)[1]
        out.close()
        check(f"the {suite} reads-classes list is made", proc.returncode == 0, err[-300:])
    for suite in ("darling", "lite"):
        waited = subprocess.run([sys.executable, "-I", os.path.join(scripts, "ci-collections-scan.py"), "wait", suite, "--out-dir", folder, "--timeout", "300"],
                                cwd=repo, capture_output=True, text=True, timeout=400)
        check(f"the {suite} collection scan finishes", waited.returncode == 0, (waited.stdout + waited.stderr)[-300:])
    if failures:
        print("\n".join(failures))
        sys.exit(1)


def read_groups(text):
    """{(suite, kind): [lines]} from the `::group::<Suite>.Tests slice|parts, leg K ...` blocks of one leg's dry run."""
    out, current = {}, None
    for ln in text.splitlines():
        m = re.match(r"::group::(Darling|Lite)\.Tests (slice|parts), leg \d+", ln)
        if m:
            current = (m.group(1).lower(), m.group(2))
            out[current] = []
        elif ln.startswith("::endgroup::"):
            current = None
        elif current is not None:
            out[current].append(ln)
    return out


def slice_and_parts(text):
    """({suite: set of classes}, {suite: {'P': set, 'M': set}}) of one leg's dry run."""
    groups = read_groups(text)
    slices = {s: {ln.strip() for ln in lines if ln.strip()} for (s, kind), lines in groups.items() if kind == "slice"}
    parts = {}
    for (s, kind), lines in groups.items():
        if kind != "parts":
            continue
        parts[s] = {"P": set(), "M": set()}
        for ln in lines:
            m = re.match(r"\s+(P|M)\s+(\S+)$", ln)
            if m:
                parts[s][m.group(1)].add(m.group(2))
    return slices, parts


def exercise(areas):
    """One -Areas value: the plan, each leg's own cut against the plan's, a class the plan does not know, and the refused plans."""
    with tempfile.TemporaryDirectory() as folder:
        plan_path = os.path.join(folder, "ci-class-lists", "leg-plan.json")
        made = run_together([(areas, ("-AllLegs", "-WriteLegPlan", plan_path), True)])[0]
        check(f"[{areas}] the plan run exits 0", made.returncode == 0, f"exit {made.returncode}: {(made.stdout + made.stderr)[-500:]}")
        check(f"[{areas}] the plan run writes the plan file", os.path.isfile(plan_path), made.stdout[-300:])
        if not os.path.isfile(plan_path):
            return
        with open(plan_path, encoding="utf-8") as f:
            plan = json.load(f)
        check(f"[{areas}] the plan names the leg count and the areas", plan.get("legCount") == LEGS and plan.get("areas") == areas, str({k: plan.get(k) for k in ("legCount", "areas")}))

        # Every class once: the legs of a suite are disjoint, and together they are the whole suite.
        for suite in ("darling", "lite"):
            legs = plan[suite]["legs"]
            flat = [c for leg in legs for c in leg]
            check(f"[{areas}] the {suite} plan has {LEGS} legs", len(legs) == LEGS, str(len(legs)))
            check(f"[{areas}] the {suite} plan holds no class twice", len(flat) == len(set(flat)), f"{len(flat) - len(set(flat))} repeated")
            # The area's own suite is whole. The other suite holds only the classes that read the area's files (Darling under lite also its Guard ones).
            check(f"[{areas}] the {suite} plan holds classes", len(flat) > (100 if areas == "all" or areas == suite else 0), str(len(flat)))

        # Every run below needs only the plan file, so they go together: each leg's own cut and its read of the plan, and for the `all` pass
        # the runs of the checks after this loop (a plan missing a class, the refused plans, a missing file, a leg's own scan).
        jobs = []
        for k in range(1, LEGS + 1):
            jobs.append((areas, ("-Leg", str(k)), True))
            jobs.append((areas, ("-Leg", str(k), "-LegPlanFile", plan_path), True))
        extra_jobs = []
        victims = {}
        if areas == "all":
            # A class the plan does not know: drop one class of each suite from the plan, as a class added after the tables were made is.
            # The legs together must still run it exactly once, on the leg the packer's hash names. The victim is a class whose four-byte hash
            # and first-byte hash name different legs, so a script that cuts on the first byte alone fails the leg check below.
            thin = json.loads(json.dumps(plan))
            for suite in ("darling", "lite"):
                names = [c for leg in thin[suite]["legs"] for c in leg]
                victim = next((c for c in names if hash_shard(c, LEGS) != first_byte_shard(c)), next(iter(names), None))
                if victim is None:
                    continue
                thin[suite]["legs"] = [[c for c in leg if c != victim] for leg in thin[suite]["legs"]]
                victims[suite] = victim
            thin_path = os.path.join(folder, "thin-plan.json")
            with open(thin_path, "w", encoding="utf-8") as f:
                json.dump(thin, f)
            for k in range(1, LEGS + 1):
                extra_jobs.append((areas, ("-Leg", str(k), "-LegPlanFile", thin_path), True))
            # A plan for another commit, another leg count or another area is refused, and a missing file cuts as before.
            for what, change in (("commit", {"sha": "0" * 40}), ("leg count", {"legCount": LEGS + 1}), ("areas", {"areas": "lite"})):
                bad_path = os.path.join(folder, f"bad-{what.replace(' ', '-')}.json")
                with open(bad_path, "w", encoding="utf-8") as f:
                    json.dump({**plan, **change}, f)
                extra_jobs.append((areas, ("-Leg", "1", "-LegPlanFile", bad_path), True))
            extra_jobs.append((areas, ("-Leg", "1", "-LegPlanFile", os.path.join(folder, "no-such-plan.json")), True))
        results = run_together(jobs + extra_jobs)

        # Each leg's own cut equals the plan's leg, and reading the plan gives the same slice and parts as that cut.
        own, planned = {}, {}
        for k in range(1, LEGS + 1):
            cut, read = results[2 * (k - 1)], results[2 * (k - 1) + 1]
            check(f"[{areas}] leg {k} cuts its own slice", cut.returncode == 0, f"exit {cut.returncode}: {(cut.stdout + cut.stderr)[-400:]}")
            own[k] = slice_and_parts(cut.stdout)
            check(f"[{areas}] leg {k} reads the plan", read.returncode == 0, f"exit {read.returncode}: {(read.stdout + read.stderr)[-400:]}")
            planned[k] = slice_and_parts(read.stdout)
            for suite in ("darling", "lite"):
                check(f"[{areas}] leg {k} {suite}: the plan's classes are the leg's own cut", own[k][0].get(suite) == set(plan[suite]["legs"][k - 1]),
                      f"{len(own[k][0].get(suite, ()))} cut here, {len(plan[suite]['legs'][k - 1])} in the plan")
                check(f"[{areas}] leg {k} {suite}: the slice read from the plan is the leg's own cut", planned[k][0].get(suite) == own[k][0].get(suite),
                      f"{len(planned[k][0].get(suite, ()))} read, {len(own[k][0].get(suite, ()))} cut")
                check(f"[{areas}] leg {k} {suite}: the parts read from the plan are the leg's own", planned[k][1].get(suite) == own[k][1].get(suite),
                      f"read {[len(v) for v in planned[k][1].get(suite, {}).values()]}, cut {[len(v) for v in own[k][1].get(suite, {}).values()]}")

        # The legs' own cuts together are the plan's union, so each class of a suite the area runs is cut once and none is lost.
        for suite in ("darling", "lite"):
            cut_all = [c for k in own for c in own[k][0].get(suite, ())]
            check(f"[{areas}] the {suite} legs' own cuts together are the plan's classes", sorted(cut_all) == sorted(c for leg in plan[suite]["legs"] for c in leg),
                  f"{len(cut_all)} cut, {sum(len(leg) for leg in plan[suite]['legs'])} in the plan")

        # The leg's own scan of the test sources and own reads-classes call (no scan folder, no reads folder) cut leg 1 as the files made
        # up front do. The lite scope uses both, so it is the pass that has this check.
        if areas == "lite":
            direct = direct_run.result()
            check(f"[{areas}] a leg that scans the test sources itself cuts the slice and parts the shared scan gives", direct.returncode == 0 and slice_and_parts(direct.stdout) == own[1],
                  f"exit {direct.returncode}: {(direct.stdout + direct.stderr)[-300:]}")

        # The unknown-class and refused-plan checks below do not depend on the areas, so only the `all` pass has them (their runs went above).
        if areas != "all":
            return
        later = results[len(jobs):]
        thin_runs, refused_runs, missing = later[:LEGS], later[LEGS:LEGS + 3], later[LEGS + 3]
        seen = {"darling": [], "lite": []}
        ran_on = {"darling": {}, "lite": {}}  # suite -> class -> the 1-based legs that ran it
        for k, read in enumerate(thin_runs, 1):
            check(f"[{areas}] leg {k} reads a plan with a class missing", read.returncode == 0, f"exit {read.returncode}: {(read.stdout + read.stderr)[-400:]}")
            slices, _ = slice_and_parts(read.stdout)
            for suite in seen:
                seen[suite].extend(slices.get(suite, ()))
                for c in slices.get(suite, ()):
                    ran_on[suite].setdefault(c, []).append(k)
        for suite, victim in victims.items():
            check(f"[{areas}] the {suite} class missing from the plan runs on exactly one leg", seen[suite].count(victim) == 1, f"{victim} ran {seen[suite].count(victim)} times")
            want = hash_shard(victim, LEGS) + 1
            check(f"[{areas}] the {suite} class missing from the plan runs on the leg the packer's hash names", ran_on[suite].get(victim) == [want],
                  f"{victim} ran on legs {ran_on[suite].get(victim)}, the packer's hash names leg {want}")
            check(f"[{areas}] no {suite} class runs twice with a class missing from the plan", len(seen[suite]) == len(set(seen[suite])), "a repeat")
            every = {c for k in own for c in own[k][0].get(suite, ())}
            check(f"[{areas}] every {suite} class still runs with a class missing from the plan", set(seen[suite]) == every, f"{len(set(seen[suite]))} of {len(every)}")
        for what, refused in zip(("commit", "leg count", "areas"), refused_runs):
            check(f"[{areas}] a plan for another {what} fails the leg", refused.returncode != 0, f"exit {refused.returncode}: {(refused.stdout + refused.stderr)[-300:]}")
        check(f"[{areas}] a missing plan file cuts as before", missing.returncode == 0 and slice_and_parts(missing.stdout)[0] == own[1][0],
              f"exit {missing.returncode}: {(missing.stdout + missing.stderr)[-300:]}")


# A pull request that adds only Darling test classes, none of which the weights table knows (#10859): no suite has a class to cut, so
# pack-legs has nothing to pack. The plan must still be written, with empty legs, and a leg that reads a plan with empty legs must place
# the class by the packer's hash. A dry run lists the classes from the weights table, so a new class cannot be listed by a dry-run leg.
# The leg side is therefore run on a real plan whose legs are emptied, which is the plan the first run writes for a class it does not know.
# The class is one whose four-byte hash and first-byte hash name different legs, so a first-byte placement fails the leg check.
def all_new_only():
    with open(os.path.join(scripts, "darling-shard-weights.json"), encoding="utf-8") as f:
        known = next(c for c in json.load(f)["classes"] if hash_shard(c, LEGS) != first_byte_shard(c))
    key = re.split(r"[.+/]", known)[-1]
    with tempfile.TemporaryDirectory() as folder:
        def leg_run(k, only, plan_file):
            return subprocess.run([pwsh, "-NoProfile", "-File", leg_script, "-LegCount", str(LEGS), "-Areas", "classes", "-DryRun", "-CollectionScanDir", scan_dir,
                                   "-OnlyDarlingClasses", only, "-Leg", str(k), "-LegPlanFile", plan_file], cwd=repo, capture_output=True, text=True, timeout=900)

        def write_plan(only, name):
            path = os.path.join(folder, name)
            made = subprocess.run([pwsh, "-NoProfile", "-File", leg_script, "-LegCount", str(LEGS), "-Areas", "classes", "-DryRun", "-CollectionScanDir", scan_dir,
                                   "-OnlyDarlingClasses", only, "-AllLegs", "-WriteLegPlan", path], cwd=repo, capture_output=True, text=True, timeout=900)
            return made, path

        # Every picked class is new: the plan is still written, and every Darling leg of it is empty.
        made, new_path = write_plan("BrandNewClassNoTableKnowsTests", "all-new-plan.json")
        check("a plan whose every pick is new is still written", made.returncode == 0 and os.path.isfile(new_path), f"exit {made.returncode}: {(made.stdout + made.stderr)[-400:]}")
        if os.path.isfile(new_path):
            with open(new_path, encoding="utf-8") as f:
                check("every Darling leg of a plan whose every pick is new is empty", all(not leg for leg in json.load(f)["darling"]["legs"]))

        # A plan that knows no class of the list: every leg places the class by the packer's hash.
        made, path = write_plan(key, "known-plan.json")
        if check("the plan for one class is written", made.returncode == 0 and os.path.isfile(path), f"exit {made.returncode}: {(made.stdout + made.stderr)[-400:]}"):
            with open(path, encoding="utf-8") as f:
                emptied = json.load(f)
            emptied["darling"]["legs"] = [[] for _ in range(LEGS)]
            with open(path, "w", encoding="utf-8") as f:
                json.dump(emptied, f)
            with ThreadPoolExecutor(max_workers=LEGS) as legs:
                reads = list(legs.map(lambda k: leg_run(k, key, path), range(1, LEGS + 1)))
            ran_on = []
            for k, read in enumerate(reads, 1):
                check(f"leg {k} reads a plan with no known class", read.returncode == 0, f"exit {read.returncode}: {(read.stdout + read.stderr)[-400:]}")
                if known in slice_and_parts(read.stdout)[0].get("darling", ()):
                    ran_on.append(k)
            want = hash_shard(known, LEGS) + 1
            check("a class a plan with empty legs does not know runs on the leg the packer's hash names", ran_on == [want], f"{known} ran on legs {ran_on}, the packer's hash names leg {want}")


scan_holder = tempfile.TemporaryDirectory()
scan_dir = scan_holder.name
# The leg's own scan of the test sources is the slowest single run, so it starts first and overlaps the scan below.
direct_run = pool.submit(run, "lite", "-Leg", "1", scan=False)
make_scan(scan_dir)
all_new_run = ThreadPoolExecutor(max_workers=1).submit(all_new_only)  # overlaps the passes below
with ThreadPoolExecutor(max_workers=3) as passes:
    for future in [passes.submit(exercise, areas) for areas in ("all", "lite", "darling")]:
        future.result()

# A pull request that only adds a Darling test class: the weights table does not know it, so the plan has no Darling class to cut. The
# plan must still be written (the Lite side is cut, and the leg places the new class by name hash), not fail the plan step.
with tempfile.TemporaryDirectory() as folder:
    with open(os.path.join(scripts, "lite-shard-weights.json"), encoding="utf-8") as f:
        lite_known = next(iter(json.load(f)["classes"])).replace("+", ".").split(".")[-1]
    only_new = os.path.join(folder, "only-new-plan.json")
    made = subprocess.run([pwsh, "-NoProfile", "-File", leg_script, "-LegCount", "2", "-Areas", "classes", "-DryRun", "-AllLegs",
                           "-CollectionScanDir", scan_dir, "-OnlyDarlingClasses", "BrandNewClassNoTableKnowsTests", "-OnlyLiteClasses", lite_known, "-WriteLegPlan", only_new],
                          cwd=repo, capture_output=True, text=True, timeout=900)
    check("a plan whose Darling picks are all new is still written", made.returncode == 0 and os.path.isfile(only_new),
          f"exit {made.returncode}: {(made.stdout + made.stderr)[-400:]}")
    if os.path.isfile(only_new):
        with open(only_new, encoding="utf-8") as f:
            thin = json.load(f)
        check("the all-new Darling side has no known class", all(not leg for leg in thin["darling"]["legs"]), str(thin["darling"]["legs"])[:200])
        check("the Lite side of that plan holds the picked class", any(lite_known in c for leg in thin["lite"]["legs"] for c in leg), str(thin["lite"]["legs"])[:200])

all_new_run.result()
scan_holder.cleanup()
print(f"run-ci-leg-plan: {len(timings)} pwsh runs took {sum(t for t, _ in timings):.0f} s of process time in {time.monotonic() - started:.0f} s")
if os.environ.get("PLAN_TEST_TIMING"):
    for seconds, what in sorted(timings, reverse=True)[:14]:
        print(f"  {seconds:5.1f} s  {what}")
if failures:
    print("\n".join(failures))
    sys.exit(1)
print("run-ci-leg-plan: all checks passed")
