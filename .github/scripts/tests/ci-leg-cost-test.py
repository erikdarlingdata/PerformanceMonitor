#!/usr/bin/env python3
"""Tests for ci-leg-cost.py (#10578): the leg cost of the concurrent shape, and the packer that balances it."""
import importlib.util
import os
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

if failures:
    print("\n".join(failures))
    sys.exit(1)
print("ci-leg-cost tests passed")
