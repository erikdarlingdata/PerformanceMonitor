#!/usr/bin/env python3
"""The cost of a CI test leg in its concurrent shape, and the packer that balances legs by it (#10578).

  ci-leg-cost.py pack --darling FILE --lite FILE --legs N --leg K [--tree-guards] [--compare]
  ci-leg-cost.py --self-test

Since #10541 a leg (run-ci-leg.ps1) runs three test processes at once, Darling main, Darling P and Lite (its main and P
classes in one process), then the Darling M classes alone, then the Lite M classes alone. So a leg costs

  FIXED_SECONDS + max(Darling main, Darling P, Lite) + Darling M + Lite M   (+ leg 1's extra steps)

where, from a class's raw test seconds:
  Darling main  max(sum / DARLING_MAIN_THREADS, the longest one collection) + PROCESS_SECONDS. The assembly runs its
                collections on DARLING_MAIN_THREADS threads, and a collection's own classes run one after another (a
                class with no named collection is a collection of its own, live-postgres holds about 450).
  Darling P     sum + PROCESS_SECONDS: a P collection is declared DisableParallelization, so it runs alone.
  Lite          the same parallel term at LITE_THREADS for its main classes, plus its P classes' sum (alone, in the
                same process), + PROCESS_SECONDS.
  M parts       sum + PROCESS_SECONDS each.
The old packers balanced the summed class weights, the cost of the serial leg before #10541. Summed weight can balance while
one leg holds two long concurrent parts and another holds one, which is the skew #10578 measured.

A class's raw seconds come from the committed weight tables (darling-shard-weights.json, lite-shard-weights.json), which
store a wall-second weight per class: raw / 4 for a parallel class, raw * 0.8 for a live-postgres class and raw for a
DisableParallelization one (darling-shard-pack.py class_weights). The kind is read from the class's collection, so the
raw seconds are the weight undone. A class the table does not know weighs the mean of its kind (#9262).

The P and M sort is run-ci-leg.ps1's own $serialSort and $classSort tables, read from that file, so the leg and this model
can never sort a class differently.

`pack` reads the leg's Darling and Lite class lists (one full class name a line, either may be empty), packs both into N
legs, proves every class lands in exactly one leg, and prints for leg K:
  # predicted leg costs: one line with the cost of every leg
  # leg K: one line with the parts of leg K
  D<TAB>part<TAB>class   for each Darling class of leg K (part main, P or M)
  L<TAB>part<TAB>class   for each Lite class of leg K
  warn<TAB>text          for a serial collection the tables do not sort (its classes run as M)
"""
import collections
import importlib.util
import json
import math
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.normpath(os.path.join(HERE, "..", ".."))
LEG_SCRIPT = os.path.join(HERE, "run-ci-leg.ps1")
WEIGHTS = {"darling": os.path.join(HERE, "darling-shard-weights.json"), "lite": os.path.join(HERE, "lite-shard-weights.json")}
TESTS_DIR = {"darling": os.path.join(REPO_ROOT, "Darling", "Darling.Tests"), "lite": os.path.join(REPO_ROOT, "Lite.Tests")}

# Measured on the 12 legs of dev run 47640257980 and the 7 legs of pull request run 47641477877 (#10578):
#  - Darling main: the raw test seconds of the part over its wall, 3.64 to 3.95 on the 12 full legs (mean 3.8). xunit runs
#    4 collection threads on the 4-core runner, and a thread waits now and then on the cluster.
#  - Lite: (wall - P seconds - PROCESS_SECONDS) against the parallel raw seconds, 2.75 to 3.4 (mean 3.1) on the same legs.
#  - A P or M part's wall is its raw seconds plus 6 to 11 s (process start, class listing): PROCESS_SECONDS.
#  - A leg's steps before its first test (checkout, build download, PostgreSQL start, the class listing and cut) took 70 to
#    113 s (median 90), and the steps after its last 5 to 8 s: FIXED_SECONDS.
#  - Leg 1 of a full run also runs the whole-tree guards before its tests: 154 s of setup against the others' 90.
DARLING_MAIN_THREADS = 3.8
LITE_THREADS = 3.1
PROCESS_SECONDS = 8.0
FIXED_SECONDS = 96.0
TREE_GUARDS_SECONDS = 64.0
# The factors the weight tables were written with (darling-shard-pack.py CHAIN_WEIGHT and PARALLEL_CONCURRENCY).
TABLE_CHAIN = 0.8
TABLE_PARALLEL = 4.0
CHAIN_COLLECTION = "live-postgres"
MIN_SECONDS = 0.001
PARTS = ("main", "P", "M")


def _load(name, file):
    spec = importlib.util.spec_from_file_location(name, os.path.join(HERE, file))
    mod = importlib.util.module_from_spec(spec)
    sys.dont_write_bytecode = True  # no __pycache__ beside the scripts in a checkout
    spec.loader.exec_module(mod)
    return mod


def read_sort_tables(path=LEG_SCRIPT):
    """({suite: {collection: P|M}}, {suite: {class: P|M}}) from run-ci-leg.ps1's $serialSort and $classSort blocks."""
    with open(path, encoding="utf-8-sig") as f:
        text = f.read()
    out = []
    for var in ("serialSort", "classSort"):
        m = re.search(r"^\$" + var + r" = @\{\n(.*?)^\}", text, re.S | re.M)
        if not m:
            raise SystemExit(f"ci-leg-cost: no ${var} table in {path}")
        tables, suite = {"darling": {}, "lite": {}}, None
        for line in m.group(1).split("\n"):
            s = re.match(r"\s*(darling|lite)\s*=\s*@\{", line)
            if s:
                suite = s.group(1)
            e = re.match(r"\s*'([^']+)'\s*=\s*'(P|M)'", line)
            if e and suite:
                tables[suite][e.group(1)] = e.group(2)
        out.append(tables)
    return out[0], out[1]


def simple(name):
    return re.split(r"[.+/]", name)[-1]


class Shape:
    """What the model needs to know of a suite's classes: each one's collections, and which collections are serial."""

    def __init__(self, uses, serial, sort, by_name):
        # PowerShell's hashtables match keys without case, so these lookups do too.
        self.uses, self.serial = uses, serial
        self.sort = {k.lower(): v for k, v in sort.items()}
        self.by_name = {k.lower(): v for k, v in by_name.items()}

    def part(self, cls):
        """run-ci-leg.ps1's Split-Slice rule: the highest of main < P < M over the class's collections, then by name."""
        rank = {"main": 0, "P": 1, "M": 2}
        kind = "main"
        key = simple(cls)
        for col in self.uses.get(key, ()):
            k = "M" if col.startswith("?") else self.sort.get(col.lower()) or ("M" if col in self.serial else "main")
            if rank[k] > rank[kind]:
                kind = k
        named = self.by_name.get(key.lower())
        if named and rank[named] > rank[kind]:
            kind = named
        return kind

    def collection(self, cls):
        """The collection the class runs in for the main part's longest-collection term: its named one, else its own."""
        cols = sorted(c for c in self.uses.get(simple(cls), ()) if not c.startswith("?"))
        return cols[0] if cols else "class:" + cls

    def table_kind(self, cls):
        """The factor the weight table applied to the class's raw seconds (darling-shard-pack.py class_weights)."""
        cols = self.uses.get(simple(cls), ())
        if CHAIN_COLLECTION in cols:
            return TABLE_CHAIN
        if any(c in self.serial for c in cols):
            return 1.0
        return 1.0 / TABLE_PARALLEL

    def unsorted(self):
        return sorted(n for n in self.serial if n.lower() not in self.sort)


def load_shape(suite):
    pack = _load("darling_shard_pack", "darling-shard-pack.py")
    uses, _ = pack.class_collections(TESTS_DIR[suite])
    serial, unresolved = pack._lite_pack().serial_collection_names(TESTS_DIR[suite])
    sort, by_name = read_sort_tables()
    return Shape(uses, set(serial) | {"?" + u for u in unresolved}, sort[suite], by_name[suite])


def load_weights(suite, path=None):
    """{simple class name: table weight}; the table is keyed by full name."""
    try:
        with open(path or WEIGHTS[suite], encoding="utf-8") as f:
            raw = json.load(f).get("classes", {})
    except (OSError, ValueError, AttributeError):
        return {}
    return {simple(n): float(w) for n, w in raw.items() if isinstance(w, (int, float)) and not isinstance(w, bool)
            and math.isfinite(w) and w >= 0}


class Item:
    __slots__ = ("suite", "cls", "part", "col", "raw")

    def __init__(self, suite, cls, part, col, raw):
        self.suite, self.cls, self.part, self.col, self.raw = suite, cls, part, col, raw


def items_for(suite, classes, shape, weights):
    """One Item per distinct class: its part, its collection and its raw seconds (the table weight undone)."""
    fill = _load("lite_shard_pack", "lite-shard-pack.py").missing_class_weight(weights)
    out = []
    for c in sorted(set(classes)):
        key = simple(c)
        w = weights[key] if key in weights else fill(key)
        out.append(Item(suite, c, shape.part(c), shape.collection(c), max(w / shape.table_kind(c), MIN_SECONDS)))
    return out


class Leg:
    """Running sums of one leg, so the cost of adding a class is cheap to ask."""

    def __init__(self, extra=0.0):
        self.extra = extra
        self.d_par = self.l_par = self.d_p = self.l_p = self.d_m = self.l_m = 0.0
        self.d_cols = collections.Counter()
        self.l_cols = collections.Counter()
        # The longest collection of each suite's main part, kept as classes are added so asking a leg's cost is O(1): the
        # planner packs the whole suite once for each leg count it tries (#10578).
        self.d_cmax = self.l_cmax = 0.0
        self.items = []

    def add(self, it):
        self._apply(it, 1)
        if it.part == "main":
            if it.suite == "darling":
                self.d_cmax = max(self.d_cmax, self.d_cols[it.col])
            else:
                self.l_cmax = max(self.l_cmax, self.l_cols[it.col])

    def _apply(self, it, sign):
        if it.suite == "darling":
            if it.part == "main":
                self.d_par += sign * it.raw
                self.d_cols[it.col] += sign * it.raw
            elif it.part == "P":
                self.d_p += sign * it.raw
            else:
                self.d_m += sign * it.raw
        else:
            if it.part == "main":
                self.l_par += sign * it.raw
                self.l_cols[it.col] += sign * it.raw
            elif it.part == "P":
                self.l_p += sign * it.raw
            else:
                self.l_m += sign * it.raw

    def parts(self):
        """{part name: predicted seconds} for the five processes; 0 for a process with no class."""
        def proc(x, has):
            return x + PROCESS_SECONDS if has else 0.0
        d_main = max(self.d_par / DARLING_MAIN_THREADS, self.d_cmax)
        l_main = max(self.l_par / LITE_THREADS, self.l_cmax) + self.l_p
        return {"darling main": proc(d_main, self.d_par > 0), "darling P": proc(self.d_p, self.d_p > 0),
                "lite": proc(l_main, self.l_par + self.l_p > 0), "darling M": proc(self.d_m, self.d_m > 0),
                "lite M": proc(self.l_m, self.l_m > 0)}

    def tests(self):
        """Predicted seconds of the leg's test phases: the longest concurrent part plus the M parts, plus leg 1's extra."""
        p = self.parts()
        return max(p["darling main"], p["darling P"], p["lite"]) + p["darling M"] + p["lite M"] + self.extra

    def cost(self):
        return FIXED_SECONDS + self.tests()

    def cost_with(self, it):
        saved = self.d_cmax, self.l_cmax
        self.add(it)
        c = self.tests()
        self._apply(it, -1)
        self.d_cmax, self.l_cmax = saved
        return c


def solo(it):
    leg = Leg()
    leg.add(it)
    return leg.tests()


def pack(items, n, leg1_extra=0.0):
    """Longest-first: each class goes to the leg whose predicted test seconds stay lowest with it (ties: lower leg cost now,
    then lower leg index). Returns the N legs. Deterministic for a given item set in any order."""
    legs = [Leg(leg1_extra if i == 0 else 0.0) for i in range(n)]
    for it in sorted(items, key=lambda x: (-solo(x), -x.raw, x.suite, x.cls)):
        best = min(range(n), key=lambda i: (legs[i].cost_with(it), legs[i].tests(), i))
        legs[best].add(it)
        legs[best].items.append(it)
    return legs


def summed_weight_pack(items, n, shape_kind):
    """The packing before #10578, for comparison: each suite alone, longest-first by table weight into the least-loaded
    shard (darling-shard-pack.py pack). shape_kind(item) is the table factor. Returns legs scored by the new model."""
    legs = [Leg() for _ in range(n)]
    for suite in ("darling", "lite"):
        mine = [it for it in items if it.suite == suite]
        weight = {it.cls: max(it.raw * shape_kind(it), MIN_SECONDS) for it in mine}
        loads = [0.0] * n
        for it in sorted(mine, key=lambda x: (-weight[x.cls], x.cls)):
            k = min(range(n), key=lambda i: (loads[i], i))
            loads[k] += weight[it.cls]
            legs[k].add(it)
            legs[k].items.append(it)
    return legs


def reconcile(items, legs):
    seen = collections.Counter((it.suite, it.cls) for leg in legs for it in leg.items)
    want = {(it.suite, it.cls) for it in items}
    if set(seen) != want or any(v != 1 for v in seen.values()):
        return f"duplicated={[k for k, v in seen.items() if v > 1][:5]} missing={sorted(want - set(seen))[:5]}"
    return ""


def best_leg_count(items, cap, target_seconds, slack=30.0, leg1_extra=0.0):
    """The fewest legs, at most cap, whose slowest predicted leg (test seconds) is within target_seconds, or within slack of
    the best any count up to cap reaches when a class too long for one leg (a floor) keeps every count over the target."""
    if not items:
        return 0
    maxes = []
    for n in range(1, cap + 1):
        maxes.append(max(leg.tests() for leg in pack(items, n, leg1_extra)))
        if maxes[-1] <= target_seconds:
            return n
    bar = min(maxes) + slack
    return next(n for n, m in enumerate(maxes, 1) if m <= bar)


def floors(items, threshold):
    """The classes whose own part alone is over threshold seconds: no packing brings a leg under them."""
    return sorted(((solo(it), it) for it in items if solo(it) > threshold), key=lambda x: -x[0])


def _read_list(path):
    if not path:
        return []
    with open(path, encoding="utf-8-sig") as f:
        return [ln.strip() for ln in f if ln.strip()]


def arg(args, name, default=None):
    return args[args.index(name) + 1] if name in args and args.index(name) + 1 < len(args) else default


def main(argv):
    if argv[:1] == ["--self-test"]:
        return self_test()
    if argv[:1] != ["pack"]:
        print(__doc__)
        return 2
    args = argv[1:]
    n, k = int(arg(args, "--legs", "0")), int(arg(args, "--leg", "0"))
    if n < 1 or not 1 <= k <= n:
        print("pack: --legs N --leg K (1 <= K <= N) are required", file=sys.stderr)
        return 2
    items, shapes = [], {}
    for suite, flag in (("darling", "--darling"), ("lite", "--lite")):
        classes = _read_list(arg(args, flag))
        if not classes:
            continue
        shape = shapes[suite] = load_shape(suite)
        for name in shape.unsorted():
            print(f"warn\t{suite} collection '{name}' is declared DisableParallelization but is not in run-ci-leg.ps1's "
                  "$serialSort, so its classes run as M (alone, at the end of the leg)")
        items += items_for(suite, classes, shape, load_weights(suite, arg(args, f"--{suite}-weights")))
    legs = pack(items, n, TREE_GUARDS_SECONDS if "--tree-guards" in args else 0.0)
    problem = reconcile(items, legs)
    if problem:
        print(f"pack: the assignment lost or repeated a class ({problem})", file=sys.stderr)
        return 1
    print("# predicted leg costs (s): " + " ".join(f"{i}={leg.cost():.0f}" for i, leg in enumerate(legs, 1))
          + f" max={max(leg.cost() for leg in legs):.0f}")
    if "--compare" in args:
        old = summed_weight_pack(items, n, lambda it: shapes[it.suite].table_kind(it.cls))
        print("# the summed-weight packing before #10578, same model (s): "
              + " ".join(f"{i}={leg.cost():.0f}" for i, leg in enumerate(old, 1)) + f" max={max(leg.cost() for leg in old):.0f}")
    leg = legs[k - 1]
    print(f"# leg {k}: predicted {leg.cost():.0f} s = fixed {FIXED_SECONDS:.0f} + extra {leg.extra:.0f} + "
          + ", ".join(f"{p} {s:.0f}" for p, s in leg.parts().items()))
    for it in sorted(leg.items, key=lambda x: (x.suite, x.cls)):
        print(f"{'D' if it.suite == 'darling' else 'L'}\t{it.part}\t{it.cls}")
    return 0


def self_test():
    def items(spec):
        return [Item(s, c, p, col or "class:" + c, r) for s, c, p, col, r in spec]

    # Leg arithmetic: the concurrent parts overlap, the M parts add.
    leg = Leg()
    for it in items([("darling", "D.A", "main", None, 380.0), ("darling", "D.P", "P", None, 50.0),
                     ("lite", "L.A", "main", None, 31.0), ("lite", "L.P", "P", None, 20.0),
                     ("darling", "D.M", "M", None, 30.0), ("lite", "L.M", "M", None, 10.0)]):
        leg.add(it)
    p = leg.parts()
    assert abs(p["darling main"] - (380.0 + PROCESS_SECONDS)) < 1e-9, p  # one collection: its own 380 s, not 380 / threads
    assert abs(p["lite"] - (31.0 + 20.0 + PROCESS_SECONDS)) < 1e-9, p
    assert abs(leg.tests() - (p["darling main"] + 30.0 + 10.0 + 2 * PROCESS_SECONDS)) < 1e-9, leg.tests()
    # Many parallel classes run DARLING_MAIN_THREADS deep.
    leg = Leg()
    for it in items([("darling", f"D.C{i}", "main", None, 38.0) for i in range(10)]):
        leg.add(it)
    assert abs(leg.parts()["darling main"] - (380.0 / DARLING_MAIN_THREADS + PROCESS_SECONDS)) < 1e-9
    # Every class in exactly one leg, the same legs in any input order.
    many = items([("darling", f"D.C{i}", ("main", "P", "M")[i % 3], None, float(1 + i * 7 % 13)) for i in range(40)]
                 + [("lite", f"L.C{i}", ("main", "P", "M")[i % 3], None, float(1 + i * 5 % 11)) for i in range(30)])
    a = pack(many, 4)
    assert reconcile(many, a) == ""
    assert [[x.cls for x in leg.items] for leg in pack(list(reversed(many)), 4)] == [[x.cls for x in leg.items] for leg in a]
    print("ci-leg-cost self-test passed")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
