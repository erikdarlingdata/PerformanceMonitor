#!/usr/bin/env python3
"""Tests for ci-leg-cost.py (#10578): the leg cost of the concurrent shape, and the packer that balances it."""
import importlib.util
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location("ci_leg_cost", os.path.join(HERE, "..", "ci-leg-cost.py"))
m = importlib.util.module_from_spec(spec)
sys.dont_write_bytecode = True
spec.loader.exec_module(m)

failures = []


def check(name, got, want):
    if got != want:
        failures.append(f"{name}: got {got!r}, want {want!r}")


def item(suite, cls, part, raw):
    return m.Item(suite, cls, part, "class:" + cls, raw)


def table_kind(it):
    """The weight tables' factor: a serial (P or M) class weighs its raw seconds, a parallel one a quarter of them."""
    return 1.0 if it.part in ("P", "M") else 1.0 / m.TABLE_PARALLEL


# A slice the summed-weight packing balances and the concurrent shape does not. Darling: one P class of 300 s against thirty
# parallel main classes of 40 s (weight 10 each, 300 in all). Lite: an M class of 300 s and a P class of 300 s. Summed weight
# puts 300 in each leg of each suite, and it pairs the Darling P class with the Lite M class by name, so that leg runs the P
# part and then the M part: about 616 s of tests. The concurrent cost lets the Lite M class run alone in its leg (308 s) and
# puts both P classes beside the Darling main classes, where they overlap (324 s).
slice_ = ([item("darling", "D.P", "P", 300.0)] + [item("darling", f"D.Main{i:02}", "main", 40.0) for i in range(30)]
          + [item("lite", "L.M", "M", 300.0), item("lite", "L.P", "P", 300.0)])
old = m.summed_weight_pack(slice_, 2, table_kind)
for suite in ("darling", "lite"):
    loads = sorted(round(sum(table_kind(it) * it.raw for it in leg.items if it.suite == suite)) for leg in old)
    check(f"premise: summed weight balances the {suite} slice", loads, [300, 300])
old_max = max(leg.tests() for leg in old)
new = m.pack(slice_, 2)
new_max = max(leg.tests() for leg in new)
check("the old packing pairs the P class with the M class", old_max > 600, True)
check("the concurrent-shape packing keeps the slowest leg near the Darling main part", new_max < 330, True)
check("the concurrent-shape packing loses and repeats nothing", m.reconcile(slice_, new), "")
check("the Lite M class runs alone", [sorted(it.cls for it in leg.items) for leg in new if any(it.cls == "L.M" for it in leg.items)],
      [["L.M"]])

# The leg cost: the concurrent parts overlap, the M parts add, and Darling main is the longer of its parallel seconds over the
# measured thread count and its longest collection.
leg = m.Leg()
for it in [item("darling", f"D.C{i}", "main", 38.0) for i in range(10)] + [item("lite", "L.P", "P", 50.0),
                                                                          item("darling", "D.M", "M", 20.0)]:
    leg.add(it)
parts = leg.parts()
check("darling main", round(parts["darling main"], 3), round(380.0 / m.DARLING_MAIN_THREADS + m.PROCESS_SECONDS, 3))
check("lite P runs inside the Lite process", parts["lite"], 50.0 + m.PROCESS_SECONDS)
check("leg tests: the longest concurrent part plus the M part",
      round(leg.tests(), 3), round(max(parts["darling main"], parts["lite"]) + 20.0 + m.PROCESS_SECONDS, 3))
long_one = m.Leg()
long_one.add(item("darling", "D.Long", "main", 500.0))
check("one long class is not divided by the threads", long_one.parts()["darling main"], 500.0 + m.PROCESS_SECONDS)

# Leg count: the fewest legs that meet the target, or the floor a too-long class sets.
small = [item("darling", f"D.S{i:02}", "main", 76.0) for i in range(30)]
check("legs: a slice that fits one leg's target", m.best_leg_count(small[:3], 16, 300.0), 1)
n = m.best_leg_count(small, 16, 300.0)
check("legs: the fewest that meet the target", (n, max(l.tests() for l in m.pack(small, n)) <= 300.0,
                                                max(l.tests() for l in m.pack(small, n - 1)) > 300.0), (n, True, True))
floored = small + [item("darling", "D.Floor", "main", 900.0)]
nf = m.best_leg_count(floored, 16, 300.0)
check("legs: a floor class stops the count where more legs no longer help", nf < 16, True)
check("floors: the class too long for any leg", [it.cls for _, it in m.floors(floored, 300.0)], ["D.Floor"])
check("legs: nothing to run is no leg", m.best_leg_count([], 16, 300.0), 0)

# The P and M sort is run-ci-leg.ps1's own table.
serial, by_name = m.read_sort_tables()
check("the sort tables read from run-ci-leg.ps1", (serial["darling"].get("timing"), serial["lite"].get("credential-manager"),
                                                    by_name["darling"].get("HypotheticalIndexLoginLiveTests")), ("M", "M", "M"))
shape = m.Shape({"A": {"timing"}, "B": {"Darling-Config-Env"}, "C": {"?Missing.Name"}, "D": {"unsorted-serial"}, "E": {"other"}},
                {"timing", "darling-config-env", "?Missing.Name", "unsorted-serial"}, serial["darling"], by_name["darling"])
check("parts: M, P (case-insensitive like a PowerShell hashtable), unresolved, unsorted serial, plain",
      [shape.part(f"N.{c}") for c in "ABCDE"], ["M", "P", "M", "M", "main"])

# --- the fixes of the outside check of #10578 ---------------------------------------------------------------------------------
# --tree-guards --compare: the old packing's leg 1 carries the same extra, so an identical assignment scores the same.
one = [item("darling", f"D.A{i}", "main", 40.0) for i in range(6)] + [item("lite", "L.A", "main", 31.0)]
new1 = m.pack(one, 1, m.TREE_GUARDS_SECONDS)
old1 = m.summed_weight_pack(one, 1, table_kind, m.TREE_GUARDS_SECONDS)
check("compare: the old packing's leg 1 carries the extra", round(old1[0].cost(), 6), round(new1[0].cost(), 6))
check("compare: the extra is in the old packing's leg 1 only", [leg.extra for leg in m.summed_weight_pack(one, 3, table_kind, 64.0)],
      [64.0, 0.0, 0.0])

# A probe leaves the leg as it was: no zeroed collection key, no float drift in a collection's seconds, and the cost it names is the
# cost the leg has once the class is added.
leg = m.Leg()
leg.add(item("darling", "D.Seed", "main", 0.1))
before = (dict(leg.d_cols), dict(leg.l_cols), leg.d_par, leg.d_cmax, leg.tests())
probe = item("darling", "D.Probe", "main", 0.7)
same_col = m.Item("darling", "D.Same", "main", "class:D.Seed", 0.7)
for it in (probe, same_col, item("lite", "L.Probe", "main", 5.0), item("darling", "D.P2", "P", 3.0), item("lite", "L.M2", "M", 2.0)):
    leg.cost_with(it)
    check(f"probe {it.cls}: leaves the sums as they were", (dict(leg.d_cols), dict(leg.l_cols), leg.d_par, leg.d_cmax, leg.tests()), before)
check("probe: a probe of a new class leaves no zero key", (sorted(leg.d_cols), sorted(leg.l_cols)), (["class:D.Seed"], []))


def with_added(base_items, it):
    t = m.Leg()
    for x in base_items:
        t.add(x)
    t.add(it)
    return t.tests()


seed = item("darling", "D.Seed", "main", 0.1)
for it in (probe, same_col, item("lite", "L.Probe", "main", 5.0), item("darling", "D.P2", "P", 3.0), item("lite", "L.M2", "M", 2.0)):
    t = m.Leg()
    t.add(seed)
    check(f"probe {it.cls}: the cost it names is the cost once added", round(t.cost_with(it), 9), round(with_added([seed], it), 9))

# load_weights: a weight for a class the test sources no longer declare is dropped with a warning, and the mean a class the table
# does not know weighs does not carry it (#5833).
import io
import json
import tempfile
with tempfile.TemporaryDirectory() as tmp:
    table = os.path.join(tmp, "w.json")
    with open(table, "w", encoding="utf-8") as fh:
        json.dump({"classes": {"Darling.Tests.Kept": 10.0, "Darling.Tests.GoneTests": 5000.0}}, fh)
    err = io.StringIO()
    got = m.load_weights("darling", table, declared={"Kept"}, err=err)
    check("weights: a deleted class is left out", got, {"Kept": 10.0})
    check("weights: one warning names it", [ln for ln in err.getvalue().splitlines() if "GoneTests" in ln and ln.startswith("::warning title=Shard weights::")].__len__(), 1)
    check("weights: with no declarations nothing is dropped", sorted(m.load_weights("darling", table, declared=set(), err=io.StringIO())),
          ["GoneTests", "Kept"])

# The step summary compares tests with tests: the header names the leg's tests seconds beside its full cost, and the leg's extra
# (the script tests) is in both. Real class names, so the shape comes from the test sources.
with tempfile.TemporaryDirectory() as tmp:
    d_list, l_list = os.path.join(tmp, "d.txt"), os.path.join(tmp, "l.txt")
    with open(d_list, "w", encoding="utf-8") as fh:
        fh.write("Darling.Tests.AboutVersionTextTests\n")
    with open(l_list, "w", encoding="utf-8") as fh:
        fh.write("Lite.Tests.AbandonableStepTests\n")

    def header(*flags):
        import contextlib
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = m.main(["pack", "--darling", d_list, "--lite", l_list, "--legs", "1", "--leg", "1", *flags])
        line = next(ln for ln in out.getvalue().splitlines() if ln.startswith("# leg 1:"))
        mt = re.search(r"predicted (\d+) s, tests (\d+) s = fixed (\d+) \+ extra (\d+)", line)
        return code, tuple(int(x) for x in mt.groups()) if mt else line

    code0, plain = header()
    code1, scripts = header("--script-tests")
    check("header: the tests seconds are the cost less the fixed steps", (code0, plain[0] - plain[1], plain[2], plain[3]),
          (0, int(m.FIXED_SECONDS), int(m.FIXED_SECONDS), 0))
    check("header: --script-tests puts the script tests' seconds on leg 1 and in its tests seconds",
          (code1, scripts[3], scripts[1] - plain[1]), (0, int(m.SCRIPT_TESTS_SECONDS), int(m.SCRIPT_TESTS_SECONDS)))

# The extra takes work off leg 1: with it, leg 1 holds less of the same classes.
many_main = [item("darling", f"D.W{i:02}", "main", 40.0) for i in range(40)]
no_extra, with_extra = m.pack(many_main, 4), m.pack(many_main, 4, m.SCRIPT_TESTS_SECONDS)
check("extra: leg 1 holds fewer classes", len(with_extra[0].items) < len(no_extra[0].items), True)

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("ci-leg-cost tests passed")
