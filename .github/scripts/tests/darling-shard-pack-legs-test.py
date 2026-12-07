#!/usr/bin/env python3
"""Checks for darling-shard-pack.py's pack_legs cut (#10623). Run: python -I .github/scripts/tests/darling-shard-pack-legs-test.py

A leg runs its slice as processes (#10541): the Darling classes in no sorted collection (main), the Darling P collections and the
Lite slice at once, then the M classes alone. A leg takes about max(0.85 * Darling main, Darling P, Lite) + M, every term a sum of
weights. `pack` balances one sum per suite, so it stacks the P classes on the legs whose main load is small, and the leg with the
most main load runs longest (dev run 47711681137: legs of 316 to 637 s for predicted loads of 742 to 789 s).

The checks pack small synthetic suites and time each leg with the model above:
  - the slowest leg is far under what the one-sum cut gives for the same classes (the scenario is checked against `pack`, so it
    stays one the one-sum cut gets wrong);
  - the Lite process is not stacked on the legs that already hold the most Darling main load;
  - an unweighted class and an unusable table still put every class in exactly one leg, and the same lists give the same cut
    in any order (every leg derives the partition on its own);
  - the pack-legs command prints, for every shard, a partition of the classes of both suites;
  - the command places four classes on two legs where the model says (#10636), and prints each leg's modelled seconds;
  - pack-legs refuses --shard with --all-shards (with or without K), pack refuses a --shard with no K without a traceback, and
    `pack --weights FILE` names FILE in its stale-weight warning (#10662).
CI's scripts leg runs every .py file of this folder when a change touches only .github/scripts/."""
import importlib.util
import json
import os
import subprocess
import sys
import tempfile

here = os.path.dirname(os.path.abspath(__file__))
scripts = os.path.normpath(os.path.join(here, ".."))
spec = importlib.util.spec_from_file_location("dsp", os.path.join(scripts, "darling-shard-pack.py"))
M = importlib.util.module_from_spec(spec)
sys.dont_write_bytecode = True
spec.loader.exec_module(M)

failures = []


def check(name, ok, detail=""):
    if not ok:
        failures.append(f"{name}: {detail}")




def cut_legs(suites, shards):
    """The packer's cut of the suites of a leg. A packer without pack_legs cuts each suite by one sum of weights (`pack`)."""
    if hasattr(M, "pack_legs"):
        return M.pack_legs(suites, shards)
    return {s["name"]: M.pack(s["classes"], shards, s["table"]) for s in suites}


SCALE = 0.85  # the Darling main process's wall over its summed weights, measured on three dev runs


def leg_times(assign, kind, w, lite=None):
    """Seconds each leg takes: max(SCALE * main, P, lite) + M, from the weights in w and the kind (main, P, M) of each class."""
    out = []
    for i, shard in enumerate(assign):
        main = sum(w[c] for c in shard if kind[c] == "main") * SCALE
        p = sum(w[c] for c in shard if kind[c] == "P")
        m = sum(w[c] for c in shard if kind[c] == "M")
        lt = sum(lite[0][c] for c in lite[1][i]) if lite else 0.0
        out.append(max(main, p, lt) + m)
    return out


def darling_suite(table, kind):
    return {"name": "darling", "classes": list(table), "table": table, "parts": {c: k for c, k in kind.items() if k != "main"}, "merge_p": False}


# Six main classes and four P classes over three legs. The one-sum cut puts two P classes on each of two legs that hold one
# main class, and gives the third leg four main classes (340 * 0.85 = 289 s). Packed by phase, no leg runs over 170 s.
w = {"D.Main0": 120.0, "D.Main1": 100.0, "D.Main2": 120.0, "D.Main3": 100.0, "D.Main4": 80.0, "D.Main5": 60.0,
     "D.P0": 80.0, "D.P1": 100.0, "D.P2": 80.0, "D.P3": 100.0}
kind = {c: ("P" if c.startswith("D.P") else "main") for c in w}
old, _, _ = M.pack(list(w), 3, w)
new = cut_legs([darling_suite(w, kind)], 3)["darling"][0]
old_max, new_max = max(leg_times(old, kind, w)), max(leg_times(new, kind, w))
check("scenario still beats the one-sum cut", old_max >= 1.5 * new_max, f"one-sum slowest {old_max:.0f} s, by phase {new_max:.0f} s")
check("P classes are not stacked on the longest legs", new_max <= 175, f"slowest leg {new_max:.0f} s of {leg_times(new, kind, w)}")
heaviest = max(range(3), key=lambda i: sum(w[c] for c in new[i] if kind[c] == "main"))
check("the leg with the most main load holds the least P",
      sum(w[c] for c in new[heaviest] if kind[c] == "P") == min(sum(w[c] for c in s if kind[c] == "P") for s in new),
      f"legs {new}")

# M classes add their whole weight to a leg, so they go where the concurrent load is lowest.
wm = {"D.Main0": 100.0, "D.Main1": 100.0, "D.Main2": 20.0, "D.Main3": 20.0, "D.Solo0": 50.0, "D.Solo1": 50.0}
km = {c: ("M" if c.startswith("D.Solo") else "main") for c in wm}
nm = cut_legs([darling_suite(wm, km)], 2)["darling"][0]
check("M classes level the legs", max(leg_times(nm, km, wm)) <= 0.85 * 120 + 50 + 1, f"legs {nm} {leg_times(nm, km, wm)}")

# Lite runs beside Darling main: a leg that holds the most Darling main load takes the least Lite.
dw = {f"D.Main{i}": float(v) for i, v in enumerate([300, 100, 50])}
dk = {c: "main" for c in dw}
lw = {f"L.C{i}": 100.0 for i in range(3)}
lite_suite = {"name": "lite", "classes": list(lw), "table": lw, "parts": {}, "merge_p": True}
both = cut_legs([darling_suite(dw, dk), lite_suite], 2)
lite_load = [sum(lw[c] for c in both["lite"][0][i]) for i in range(2)]
main_load = [sum(dw[c] for c in both["darling"][0][i]) for i in range(2)]
heavy = max(range(2), key=lambda i: main_load[i])
check("Lite is not stacked on the leg with the most Darling main", lite_load[heavy] <= lite_load[1 - heavy], f"main {main_load} lite {lite_load}")
check("Lite and Darling both partitioned", M.reconcile(list(dw), both["darling"][0]) == "" and M.reconcile(list(lw), both["lite"][0]) == "")

# #10636: each concurrent lane spreads over the legs while the makespan allows it. Three legs, Darling main of 300, 200 and 100 s
# (255, 170 and 85 s of the main process) and three Lite classes of 20 s, so the Lite total (60 s) is under the lightest leg's
# Darling time (85 s). Taking the leg whose own time grows least put all three Lite classes on that one leg, which left two legs
# with no Lite class at all (the model is least sure of a leg that runs no Lite and no P class, CI run 47718357489).
sw = {f"D.Main{i}": float(v) for i, v in enumerate([300, 200, 100])}
sk = {c: "main" for c in sw}
sl = {f"L.C{i}": 20.0 for i in range(3)}
spread = cut_legs([darling_suite(sw, sk), {"name": "lite", "classes": list(sl), "table": sl, "parts": {}, "merge_p": True}], 3)
check("every leg runs a Darling main class", all(len(s) >= 1 for s in spread["darling"][0]), f"{spread['darling'][0]}")
check("every leg runs a Lite class while the Lite total is under the lightest leg", all(len(s) >= 1 for s in spread["lite"][0]), f"{spread['lite'][0]}")

# An unweighted class still runs in exactly one leg, an unusable table is cut by the hash, and the order of the lists changes nothing.
partial = dict(w)
partial_classes = list(w) + ["D.Unweighted"]
res = cut_legs([dict(darling_suite(partial, kind), classes=partial_classes)], 3)["darling"]
check("an unweighted class is assigned once", M.reconcile(partial_classes, res[0]) == "" and res[1] == "duration", str(res))
bad = cut_legs([dict(darling_suite({}, kind), classes=list(w)), lite_suite], 3)
check("an unusable table falls back to the hash", bad["darling"][1] == "hash" and M.reconcile(list(w), bad["darling"][0]) == "", str(bad["darling"][1]))
rev = cut_legs([dict(darling_suite(w, kind), classes=list(reversed(list(w))))], 3)["darling"][0]
check("the cut does not depend on the order of the list", rev == new, f"{rev} vs {new}")

# The command a leg runs: every shard's lines, over real class names and the committed tables, partition both suites.
with open(os.path.join(scripts, "darling-shard-weights.json"), encoding="utf-8") as f:
    d_names = sorted(json.load(f)["classes"])[:60]
with open(os.path.join(scripts, "lite-shard-weights.json"), encoding="utf-8") as f:
    l_names = sorted(json.load(f)["classes"])[:40]
with tempfile.TemporaryDirectory() as tmp:
    files = {}
    for suite, names, parts in (("darling", d_names, {d_names[1]: "P", d_names[2]: "P", d_names[3]: "M"}), ("lite", l_names, {l_names[1]: "M"})):
        files[suite] = os.path.join(tmp, f"{suite}-classes.txt")
        with open(files[suite], "w", encoding="utf-8", newline="\n") as f:
            f.write("\n".join(names) + "\n")
        with open(os.path.join(tmp, f"{suite}-parts.txt"), "w", encoding="utf-8", newline="\n") as f:
            f.write("".join(f"{c}\t{p}\n" for c, p in parts.items()))
    def pack_args(*extra):
        a = [sys.executable, "-I", os.path.join(scripts, "darling-shard-pack.py"), "pack-legs", "--shards", "3", *extra]
        for suite in ("darling", "lite"):
            a += [f"--{suite}-classes", files[suite], f"--{suite}-parts", os.path.join(tmp, f"{suite}-parts.txt")]
        return a
    seen = {"darling": [], "lite": []}
    single = {}
    for shard in range(3):
        r = subprocess.run(pack_args("--shard", str(shard)), capture_output=True, text=True)
        check(f"pack-legs shard {shard} exit code", r.returncode == 0, r.stderr.strip()[:200])
        single[shard] = r.stdout.splitlines()
        for line in r.stdout.splitlines():
            if line.startswith("#"):
                continue
            suite, _, cls = line.partition("\t")
            seen.setdefault(suite, []).append(cls)
    check("pack-legs covers the Darling classes once", sorted(seen["darling"]) == sorted(d_names), f"{len(seen['darling'])} lines for {len(d_names)} classes")
    check("pack-legs covers the Lite classes once", sorted(seen["lite"]) == sorted(l_names), f"{len(seen['lite'])} lines for {len(l_names)} classes")

    # #10636: --all-shards cuts once for every leg of a dry run. Each shard K's lines in it are the lines `--shard K` printed above, and
    # the headers are the same.
    every = subprocess.run(pack_args("--all-shards"), capture_output=True, text=True)
    check("pack-legs --all-shards exit code", every.returncode == 0, every.stderr.strip()[:200])
    by_shard, every_headers = {}, []
    for line in every.stdout.splitlines():
        if line.startswith("#"):
            every_headers.append(line)
            continue
        suite, k, cls = line.split("\t")
        by_shard.setdefault(int(k), []).append(f"{suite}\t{cls}")
    for shard in range(3):
        one_lines = [ln for ln in single[shard] if not ln.startswith("#")]
        check(f"pack-legs --all-shards gives shard {shard} the classes --shard {shard} gives", by_shard.get(shard, []) == one_lines,
              f"{by_shard.get(shard, [])[:3]} vs {one_lines[:3]}")
        check(f"pack-legs --all-shards prints the headers --shard {shard} prints", every_headers == [ln for ln in single[shard] if ln.startswith("#")], str(every_headers)[:200])

    # #10662: --shard and --all-shards together are refused, not one of them taken in silence.
    both = subprocess.run(pack_args("--shard", "0", "--all-shards"), capture_output=True, text=True)
    check("pack-legs refuses --shard with --all-shards", both.returncode == 2 and "not both" in both.stderr and not both.stdout.strip(),
          f"exit {both.returncode}, stdout {both.stdout[:120]!r}, stderr {both.stderr.strip()[:200]!r}")
    # --shard with no K before --all-shards: the same refusal, not a traceback from reading '--all-shards' as K.
    bare = subprocess.run(pack_args("--shard", "--all-shards"), capture_output=True, text=True)
    check("pack-legs refuses a bare --shard with --all-shards", bare.returncode == 2 and "not both" in bare.stderr and "Traceback" not in bare.stderr,
          f"exit {bare.returncode}, stderr {bare.stderr.strip()[:200]!r}")

# #10636: the exact placement the command gives two legs. Darling main 300 s (one class, 0.85 * 300 = 255 s of concurrent time) against
# Lite main 200 s, Lite P 100 s and Lite M 60 s (Lite runs its main and P classes in one process, so each adds its whole weight).
# pack_legs places the classes longest-first by the seconds each adds, the M class last, each in the leg whose time grows least:
#   Darling main (255)  both legs are empty, the tie goes to leg 0.
#   Lite main (200)     leg 0 would stay at max(255, 200) = 255 (it grows 0), leg 1 would grow to 200: the key is the leg's time after
#                       the class, so 200 < 255 and leg 1 takes it.
#   Lite P (100)        leg 0 stays at max(255, 100) = 255, leg 1 would run its Lite process to 300: leg 0 takes it.
#   Lite M (60)         leg 0 would end at 255 + 60 = 315, leg 1 at 200 + 60 = 260: leg 1 takes it, with Lite main.
# So leg 0 runs Darling main and Lite P (255 s modelled), leg 1 runs Lite main and Lite M (260 s modelled).
# The names are real classes, because the packer drops a weight for a class the test sources no longer declare.
declared = M._lite_pack().declared_class_names()
with open(os.path.join(scripts, "darling-shard-weights.json"), encoding="utf-8") as f:
    d_real = [c for c in sorted(json.load(f)["classes"]) if c.replace("+", ".").split(".")[-1].split("`")[0] in declared]
with open(os.path.join(scripts, "lite-shard-weights.json"), encoding="utf-8") as f:
    l_real = [c for c in sorted(json.load(f)["classes"]) if c.replace("+", ".").split(".")[-1].split("`")[0] in declared]
D_MAIN, L_MAIN, L_P, L_M = d_real[0], l_real[0], l_real[1], l_real[2]


def run_two_legs(tmp):
    """(shard 0 lines, shard 1 lines, header lines of shard 0) of pack-legs over the four classes above."""
    def write(name, text):
        path = os.path.join(tmp, name)
        with open(path, "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
        return path
    d_classes = write("d-classes.txt", D_MAIN + "\n")
    l_classes = write("l-classes.txt", "\n".join([L_MAIN, L_P, L_M]) + "\n")
    d_weights = write("d-weights.json", json.dumps({"classes": {D_MAIN: 300}}))
    # A weight for a class no source declares is dropped with a warning that names the file it came from (#10636).
    l_weights = write("l-weights.json", json.dumps({"classes": {L_MAIN: 200, L_P: 100, L_M: 60, "Lite.Tests.NoSuchStaleLiteClassTests": 5}}))
    l_parts = write("l-parts.txt", f"{L_P}\tP\n{L_M}\tM\n")
    shards = []
    for shard in (0, 1):
        args = [sys.executable, "-I", os.path.join(scripts, "darling-shard-pack.py"), "pack-legs", "--shards", "2", "--shard", str(shard),
                "--darling-classes", d_classes, "--darling-weights", d_weights, "--lite-classes", l_classes, "--lite-weights", l_weights,
                "--lite-parts", l_parts]
        r = subprocess.run(args, capture_output=True, text=True)
        check(f"two-leg pack-legs shard {shard} exit code", r.returncode == 0, r.stderr.strip()[:200])
        shards.append(r.stdout.splitlines())
        if shard == 0:
            warned = r.stderr
    return [sorted(ln.split("\t", 1)[1] for ln in lines if not ln.startswith("#")) for lines in shards], [ln for ln in shards[0] if ln.startswith("#")], warned


with tempfile.TemporaryDirectory() as tmp:
    placed, headers, warned = run_two_legs(tmp)
    check("a stale Lite weight is named with the file it came from", "l-weights.json has a weight for Lite.Tests.NoSuchStaleLiteClassTests" in warned
          and "darling-shard-weights.json has a weight for Lite" not in warned, warned[:300])
    check("two legs: leg 0 runs Darling main and Lite P", placed[0] == sorted([D_MAIN, L_P]), f"leg 0 {placed[0]}")
    check("two legs: leg 1 runs Lite main and Lite M together", placed[1] == sorted([L_MAIN, L_M]), f"leg 1 {placed[1]}")
    by_suite = {h.split()[1]: h for h in headers}
    check("the header names the weight sums per leg", "shard_loads=300,0" in by_suite.get("darling", "") and "shard_loads=100,260" in by_suite.get("lite", ""), str(headers))
    check("the header names the modelled seconds per leg, apart from the weight sums", all("leg_secs=255,260" in h for h in headers) and len(headers) == 2, str(headers))
    check("the two-leg cut is by duration", all("method=duration" in h for h in headers), str(headers))

# #10662: `pack --weights FILE` names FILE in its stale-weight warning, not the default table.
with tempfile.TemporaryDirectory() as tmp:
    classes_file = os.path.join(tmp, "classes.txt")
    with open(classes_file, "w", encoding="utf-8", newline="\n") as f:
        f.write(D_MAIN + "\n")
    custom = os.path.join(tmp, "custom-weights.json")
    with open(custom, "w", encoding="utf-8", newline="\n") as f:
        json.dump({"classes": {D_MAIN: 30, "Darling.Tests.NoSuchStaleDarlingClassTests": 5}}, f)
    r = subprocess.run([sys.executable, "-I", os.path.join(scripts, "darling-shard-pack.py"), "pack", "--classes", classes_file, "--shards", "1",
                        "--shard", "0", "--weights", custom], capture_output=True, text=True)
    check("pack --weights exit code", r.returncode == 0, r.stderr.strip()[:200])
    check("pack --weights names the given file in its stale-weight warning",
          "custom-weights.json has a weight for Darling.Tests.NoSuchStaleDarlingClassTests" in r.stderr and "darling-shard-weights.json has a weight" not in r.stderr,
          r.stderr.strip()[:300])
    # `--shard` with no K reads the next option as K: the usage line and exit 2, not a traceback.
    r = subprocess.run([sys.executable, "-I", os.path.join(scripts, "darling-shard-pack.py"), "pack", "--classes", classes_file, "--shard",
                        "--shards", "1"], capture_output=True, text=True)
    check("pack refuses a --shard with no K", r.returncode == 2 and "are required" in r.stderr and "Traceback" not in r.stderr,
          f"exit {r.returncode}, stderr {r.stderr.strip()[:200]!r}")

if failures:
    print("\n".join("FAIL " + f for f in failures))
    sys.exit(1)
print("darling-shard-pack-legs-test passed")
