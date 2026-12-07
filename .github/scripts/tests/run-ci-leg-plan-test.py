#!/usr/bin/env python3
"""run-ci-leg.ps1's leg plan (#10859): the plan job cuts every leg's slices and parts once, and a leg reads its own part.
Run: python -I .github/scripts/tests/run-ci-leg-plan-test.py

  - `-DryRun -AllLegs -WriteLegPlan` writes a plan whose legs hold every class of each suite exactly once, and each leg's classes are
    the ones the leg's own cut (`-DryRun -Leg K`, no plan) gives it;
  - a leg that reads the plan (`-LegPlanFile`) prints the same slice and the same P and M parts as its own cut does;
  - a class the plan does not know (new since the tables were made) runs on exactly one leg, the one its name hashes to, so no class
    runs twice or never;
  - a plan for another commit or another leg count fails the leg, and a missing file cuts as before.
Each of these runs for -Areas all, lite and darling: the lite and darling scopes narrow the other suite to the classes that read the
area's files, and the plan's legs must still cover each class of every listed suite once.
The dry run reads the class lists from the weights tables when no test assembly is built, and from the built listing when one is, in
both the plan and the leg, so the checks hold either way. CI's scripts leg runs every .py file of this folder when a change touches
only .github/scripts/. Skipped with a note when pwsh is not on PATH."""
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
scripts = os.path.normpath(os.path.join(here, ".."))
repo = os.path.normpath(os.path.join(scripts, "..", ".."))
leg_script = os.path.join(scripts, "run-ci-leg.ps1")
pwsh = shutil.which("pwsh")
if not pwsh:
    print("run-ci-leg-plan: pwsh is not on PATH, so the leg plan was not exercised")
    sys.exit(0)

LEGS = 3
failures = []


def check(name, ok, detail=""):
    if not ok:
        failures.append(f"FAIL {name}: {detail}")


def run(areas, *extra):
    return subprocess.run([pwsh, "-NoProfile", "-File", leg_script, "-LegCount", str(LEGS), "-Areas", areas, "-DryRun", *extra],
                          cwd=repo, capture_output=True, text=True, timeout=900)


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
        made = run(areas, "-AllLegs", "-WriteLegPlan", plan_path)
        check(f"[{areas}] the plan run exits 0", made.returncode == 0, f"exit {made.returncode}: {(made.stdout + made.stderr)[-500:]}")
        check(f"[{areas}] the plan run writes the plan file", os.path.isfile(plan_path), made.stdout[-300:])
        if not os.path.isfile(plan_path):
            print("\n".join(failures))
            sys.exit(1)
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

        # Each leg's own cut equals the plan's leg, and reading the plan gives the same slice and parts as that cut.
        own, planned = {}, {}
        for k in range(1, LEGS + 1):
            cut = run(areas, "-Leg", str(k))
            check(f"[{areas}] leg {k} cuts its own slice", cut.returncode == 0, f"exit {cut.returncode}: {(cut.stdout + cut.stderr)[-400:]}")
            own[k] = slice_and_parts(cut.stdout)
            read = run(areas, "-Leg", str(k), "-LegPlanFile", plan_path)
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

        # The unknown-class and refused-plan checks below do not depend on the areas, so only the `all` pass runs them (each is a pwsh run).
        if areas != "all":
            return

        # A class the plan does not know: drop one class of each suite from the plan, as a class added after the tables were made is.
        # The legs together must still run it exactly once.
        for suite in ("darling", "lite"):
            victim = next((c for leg in plan[suite]["legs"] for c in leg), None)
            if victim is None:
                continue
            plan[suite]["legs"] = [[c for c in leg if c != victim] for leg in plan[suite]["legs"]]
            plan.setdefault("_victims", {})[suite] = victim
        victims = plan.pop("_victims")
        thin_path = os.path.join(folder, "thin-plan.json")
        with open(thin_path, "w", encoding="utf-8") as f:
            json.dump(plan, f)
        seen = {"darling": [], "lite": []}
        for k in range(1, LEGS + 1):
            read = run(areas, "-Leg", str(k), "-LegPlanFile", thin_path)
            check(f"[{areas}] leg {k} reads a plan with a class missing", read.returncode == 0, f"exit {read.returncode}: {(read.stdout + read.stderr)[-400:]}")
            slices, _ = slice_and_parts(read.stdout)
            for suite in seen:
                seen[suite].extend(slices.get(suite, ()))
        for suite, victim in victims.items():
            check(f"[{areas}] the {suite} class missing from the plan runs on exactly one leg", seen[suite].count(victim) == 1, f"{victim} ran {seen[suite].count(victim)} times")
            check(f"[{areas}] no {suite} class runs twice with a class missing from the plan", len(seen[suite]) == len(set(seen[suite])), "a repeat")
            every = {c for k in own for c in own[k][0].get(suite, ())}
            check(f"[{areas}] every {suite} class still runs with a class missing from the plan", set(seen[suite]) == every, f"{len(set(seen[suite]))} of {len(every)}")

        # A plan for another commit, another leg count or another area is refused, and a missing file cuts as before.
        with open(plan_path, encoding="utf-8") as f:
            good = json.load(f)
        for what, change in (("commit", {"sha": "0" * 40}), ("leg count", {"legCount": LEGS + 1}), ("areas", {"areas": "lite"})):
            bad_path = os.path.join(folder, f"bad-{what.replace(' ', '-')}.json")
            with open(bad_path, "w", encoding="utf-8") as f:
                json.dump({**good, **change}, f)
            refused = run(areas, "-Leg", "1", "-LegPlanFile", bad_path)
            check(f"[{areas}] a plan for another {what} fails the leg", refused.returncode != 0, f"exit {refused.returncode}: {(refused.stdout + refused.stderr)[-300:]}")
        missing = run(areas, "-Leg", "1", "-LegPlanFile", os.path.join(folder, "no-such-plan.json"))
        check(f"[{areas}] a missing plan file cuts as before", missing.returncode == 0 and slice_and_parts(missing.stdout)[0] == own[1][0],
              f"exit {missing.returncode}: {(missing.stdout + missing.stderr)[-300:]}")


for areas in ("all", "lite", "darling"):
    exercise(areas)

# A pull request that only adds a Darling test class: the weights table does not know it, so the plan has no Darling class to cut. The
# plan must still be written (the Lite side is cut, and the leg places the new class by name hash), not fail the plan step.
with tempfile.TemporaryDirectory() as folder:
    with open(os.path.join(scripts, "lite-shard-weights.json"), encoding="utf-8") as f:
        lite_known = next(iter(json.load(f)["classes"])).replace("+", ".").split(".")[-1]
    only_new = os.path.join(folder, "only-new-plan.json")
    made = subprocess.run([pwsh, "-NoProfile", "-File", leg_script, "-LegCount", "2", "-Areas", "classes", "-DryRun", "-AllLegs",
                           "-OnlyDarlingClasses", "BrandNewClassNoTableKnowsTests", "-OnlyLiteClasses", lite_known, "-WriteLegPlan", only_new],
                          cwd=repo, capture_output=True, text=True, timeout=900)
    check("a plan whose Darling picks are all new is still written", made.returncode == 0 and os.path.isfile(only_new),
          f"exit {made.returncode}: {(made.stdout + made.stderr)[-400:]}")
    if os.path.isfile(only_new):
        with open(only_new, encoding="utf-8") as f:
            thin = json.load(f)
        check("the all-new Darling side has no known class", all(not leg for leg in thin["darling"]["legs"]), str(thin["darling"]["legs"])[:200])
        check("the Lite side of that plan holds the picked class", any(lite_known in c for leg in thin["lite"]["legs"] for c in leg), str(thin["lite"]["legs"])[:200])

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("run-ci-leg-plan: all checks passed")
