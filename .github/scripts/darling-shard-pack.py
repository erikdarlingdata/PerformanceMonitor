#!/usr/bin/env python3
"""Duration-balanced shard assignment for the Darling PostgreSQL test matrix (#5669).

  darling-shard-pack.py pack    --classes FILE --shards N --shard K [--weights FILE]
  darling-shard-pack.py pack-legs --shards N (--shard K | --all-shards) [--darling-classes FILE [--darling-weights FILE --darling-parts FILE]]
                                  [--lite-classes FILE [--lite-weights FILE --lite-parts FILE]]   (at least one suite)
  darling-shard-pack.py refresh --timings DIR [DIR ...] --out FILE [--tests-dir DIR]
  darling-shard-pack.py collections --tests-dir DIR
  darling-shard-pack.py --self-test

`collections` (#10541) prints the xunit collection of every test class under DIR that sits in a named one, and the names of
the collections declared DisableParallelization = true. run-ci-leg.ps1 reads it to split a leg's slice into its processes.

`pack-legs` (#10623) is what run-ci-leg.ps1 runs: it cuts the classes of a leg by the time the leg's processes take (max(main, P,
Lite) + M) and not by one sum of weights per suite; see pack_legs. #10889: run-ci-leg.ps1 gives it one suite a call, so each suite's cut
depends on that suite's own classes and nothing else (a leg starts its Lite processes before it has the Darling build). Two suites in
one call are still cut together, with Lite modelled beside Darling main. `pack` is still the cut of
the shard scripts (run-darling-pg-shard.ps1, run-darling-linux-shard.sh).

`pack` reads the discovered class list (one class per line), assigns every class to one of N shards, and prints the
classes of shard K, one per line, after one comment line that starts with '#'. Every shard runs the same
deterministic assignment on the same list, so each class lands in exactly one shard; the script proves that before it
prints. Classes go longest-first into the least-loaded shard (ties break on class name, then shard index) by the
weights in the committed table (darling-shard-weights.json). A class the table does not know weighs the MEAN of the
known ones of its own kind (a class name ending in LiveTests, or any other; lite-shard-pack.py's missing_class_weight, #9262). When the table is missing, unreadable, empty, or knows under MIN_COVERAGE of the listed classes, the cut
falls back to the class-name hash (SHA-256, first four bytes, modulo N), the cut the workflow used before this script.
A weight for a class the test sources no longer declare is left out, with one warning line each on stderr (#5833).

A weight is the wall-clock cost of a class in one shard, in seconds, not its raw test seconds (the model is fitted on
24 shard runs of four full dev runs and is within about 18 s of a shard's wall; raw seconds were 56 s off):
  - the `live-postgres` collection runs its ~450 classes one after another, in parallel with the rest of the shard,
    so a second there costs CHAIN_WEIGHT of a wall second;
  - a class in a collection declared `DisableParallelization = true` runs alone, so a second costs a whole one;
  - any other class overlaps about PARALLEL_CONCURRENCY deep (the assembly runs 4 collection threads).
`refresh` also writes a `collections` block (#10699): the classes in a named collection that is not DisableParallelization, which
pack-legs reads to floor a leg's main process at the run seconds of its longest collection.
The hash cut left the chain at 95 to 375 s per shard, which is what made one shard 4 to 6 minutes slower than the mean.

`refresh` rebuilds the table from the per-test timings the Darling PG shards upload on every run
(since #6656 the `ci-test-results-N` artifacts of a PR CI run hold `darling-timing-*.xml` and `lite-timing-*.xml`, xUnit `-xml`, kept a week). Use FULL runs (a push to dev runs every class; a pull request
runs the test map's selection, so its timings cover part of the suite), the more the steadier (a class's seconds swing
with what runs beside it); the table holds the mean over the runs given:

  for id in <run id> <run id> <run id>; do gh run download $id -R erikdarlingdata/PerformanceMonitor \\
      -p 'ci-test-results-*' -D <scratch>/$id; done
  python .github/scripts/darling-shard-pack.py refresh --timings <scratch>/<id> <scratch>/<id> ... \\
      --out .github/scripts/darling-shard-weights.json
Each --timings dir must hold one kind only: copy the darling-timing-*.xml files of a run into <scratch>/darling/<id> and the
lite-timing-*.xml files into <scratch>/lite/<id>. The Lite table is the same command over the lite dirs with
--tests-dir Lite.Tests --out .github/scripts/lite-shard-weights.json. Then replay the new tables against runs left out of the
mean (pack each suite's classes into the leg count, sum the measured weights per leg) before committing them.

Refresh when the shards drift apart again (the slowest shard more than about 20 % over the mean), after a large batch
of new live classes, or about once a month. A stale table only costs balance, never a class: a renamed or new class
weighs the mean of its kind and still runs in exactly one shard.
"""
import collections
import glob
import hashlib
import importlib.util
import io
import json
import math
import os
import re
import struct
import sys
import tempfile
import xml.etree.ElementTree as ET

MIN_COVERAGE = 0.8
MIN_WEIGHT = 0.001
# Fitted on the 24 shard runs of four full dev runs: wall = 0.8 * chain + parallel / 4 + serial - 57 s, mean absolute
# error 18 s (best single constant for the chain was 0.8, for the overlap 4.0, the number of collection threads).
CHAIN_COLLECTION = "live-postgres"
CHAIN_WEIGHT = 0.8
PARALLEL_CONCURRENCY = 4.0
# #10623: the Darling main process's wall over its summed weights (#10699: or its longest collection's run seconds, if more) (the weights already divide by PARALLEL_CONCURRENCY).
MAIN_SCALE = 0.85
HERE = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.normpath(os.path.join(HERE, "..", ".."))
DEFAULT_WEIGHTS = os.path.join(HERE, "darling-shard-weights.json")
DEFAULT_TESTS_DIR = os.path.join(HERE, "..", "..", "Darling", "Darling.Tests")


def hash_shard(name, shards):
    """The cut the PowerShell script made before this packer: first four SHA-256 bytes as a little-endian uint32."""
    return struct.unpack("<I", hashlib.sha256(name.encode("utf-8")).digest()[:4])[0] % shards


def load_table(path):
    """{class: weight} from the committed table, or {} when it is missing, unreadable or malformed."""
    try:
        with open(path, encoding="utf-8") as f:
            raw = json.load(f).get("classes", {})
    except (OSError, ValueError, AttributeError):
        return {}
    out = {}
    for name, w in raw.items() if isinstance(raw, dict) else []:
        if isinstance(w, (int, float)) and not isinstance(w, bool) and math.isfinite(w) and w >= 0:
            out[name] = float(w)
    return out


def load_collections(path):
    """{class: collection name} from the `collections` block of the committed table (#10699), or {} when it is missing or malformed.
    The block names the classes that sit in a named collection that is not DisableParallelization: the chain and the other collections
    that run their classes one after another inside the Darling main process. A class it lacks runs as a collection of its own."""
    try:
        with open(path, encoding="utf-8") as f:
            raw = json.load(f).get("collections", {})
    except (OSError, ValueError, AttributeError):
        return {}
    return {c: n for c, n in raw.items() if isinstance(c, str) and isinstance(n, str) and n} if isinstance(raw, dict) else {}


def pack(classes, shards, table):
    """Returns (assignment: list of sorted class lists, method, loads). Never drops or duplicates a class."""
    unique = sorted(set(classes))
    known = {c: table[c] for c in unique if c in table}
    usable = bool(unique) and bool(known) and len(known) / len(unique) >= MIN_COVERAGE and sum(known.values()) > 0
    out = [[] for _ in range(shards)]
    loads = [0.0] * shards
    if not usable:
        for c in unique:
            out[hash_shard(c, shards)].append(c)
        return out, "hash", loads
    fill = _lite_pack().missing_class_weight(known)
    # The floor keeps a shard from staying empty while another takes several zero-time classes.
    weight = {c: max(known[c] if c in known else fill(c), MIN_WEIGHT) for c in unique}
    for c in sorted(unique, key=lambda c: (-weight[c], c)):
        k = min(range(shards), key=lambda i: (loads[i], i))
        out[k].append(c)
        loads[k] += weight[c]
    return [sorted(shard) for shard in out], "duration", loads


def _usable_weights(classes, table):
    """(unique classes, {class: weight} or None when the table is unusable). The weight of a class the table does not know is
    the mean of its kind, floored at MIN_WEIGHT, exactly as `pack` weighs it."""
    unique = sorted(set(classes))
    known = {c: table[c] for c in unique if c in table}
    if not (unique and known and len(known) / len(unique) >= MIN_COVERAGE and sum(known.values()) > 0):
        return unique, None
    fill = _lite_pack().missing_class_weight(known)
    return unique, {c: max(known[c] if c in known else fill(c), MIN_WEIGHT) for c in unique}


def pack_legs(suites, shards):
    """pack_legs_timed's cut without the modelled leg times: {name: (assignment, method, loads)}."""
    return pack_legs_timed(suites, shards)[0]


def pack_legs_timed(suites, shards):
    """#10623: cuts the suites of a leg together, by the time a leg takes, not by one sum of weights.

    run-ci-leg.ps1 runs a leg's slice as processes (#10541): the Darling classes in no sorted collection (`main`), the Darling
    P collections (`P`) and the Lite slice run at once, then the M classes of both run alone. A leg takes about
        max(darling_main, darling_P, lite) + M
    where P and Lite are sums of table weights (wall seconds) and darling_main is max(MAIN_SCALE * the summed weights, the run seconds
    of its longest collection) (#10699): a process cannot end before its longest collection does, and a collection runs its classes
    one after another. The run seconds come back out of the weights by kind: a class in no named collection is a collection of its
    own (weight * PARALLEL_CONCURRENCY), a class of the chain collection weighs CHAIN_WEIGHT of its seconds (the chain's classes sum
    to their weights / CHAIN_WEIGHT), and another named collection sums the run seconds of its classes. A suite's `collections` maps
    a class to its named collection (load_collections reads it from the weights file). The leg seconds returned use the same model. The weight tables already divide a parallel class by
    PARALLEL_CONCURRENCY, so MAIN_SCALE is what the table leaves: the measured main process wall over its summed weights
    (median 0.86 over 36 legs of three dev runs). One sum counted the P classes as if they ran in series with the rest, and
    the legs that held the most P ran shortest.

    suites: [{name, classes, table, parts, merge_p}]. `parts` maps a class to 'main', 'P' or 'M' (a class it lacks is main).
    merge_p: the suite runs its main and P classes in one process (Lite). Returns {name: (assignment, method, loads)}, the
    assignment a list of shards of sorted classes. A suite with an unusable table is cut by the class-name hash, as `pack`
    does, and takes no part in the balance. Every leg derives this from the same lists, so it is the same cut on every leg.

    Returns (that dict, the modelled seconds of each leg), #10636: `loads` sums weights, which is not what a leg takes (a leg with
    100 s of Darling main and 90 s of Lite takes about 90 s of the concurrent phase, not 190). The leg times cover the suites
    cut by duration, and are one list for both suites because the suites share the legs."""
    out, items = {}, []
    state = [dict() for _ in range(shards)]
    for s in suites:
        unique, weight = _usable_weights(s["classes"], s["table"])
        if weight is None:
            assign = [[] for _ in range(shards)]
            for c in unique:
                assign[hash_shard(c, shards)].append(c)
            out[s["name"]] = (assign, "hash", [0.0] * shards)
            continue
        out[s["name"]] = ([[] for _ in range(shards)], "duration", [0.0] * shards)
        scale = MAIN_SCALE if not s.get("merge_p") else 1.0
        colls = s.get("collections") or {}
        for c in unique:
            part = s["parts"].get(c, "main")
            lane = "m" if part == "M" else ("proc" if s.get("merge_p") else ("p" if part == "P" else "main"))
            run = None  # (collection key, the seconds the class runs inside it), the floor of the main process (#10699)
            if lane == "main":
                coll = colls.get(c)
                run = (coll, weight[c] / CHAIN_WEIGHT) if coll == CHAIN_COLLECTION else (coll or c, weight[c] * PARALLEL_CONCURRENCY)
            items.append((s["name"], c, lane, weight[c], weight[c] * (scale if lane in ("main", "proc") else 1.0), run))
    # Longest first by the seconds the class adds to its leg, as `pack` orders them, but the M classes last: each adds its whole
    # weight to its leg, so they are the pieces that level the legs the concurrent classes left uneven (replay of three dev runs
    # in #10623: the slowest leg 738 s against 760 s with one order).
    items.sort(key=lambda it: (it[2] == "m", -it[4], it[0], it[1]))

    # #10699: the Darling main process cannot end before its longest collection does, however light the sum of its weights is: a
    # collection runs its classes one after another (the chain, or any named collection), and a class in none runs alone as a
    # collection of its own. `floors` is that run time per suite, `coll_secs` the run time so far of each collection on a leg.
    floors = [dict() for _ in range(shards)]
    coll_secs = [dict() for _ in range(shards)]

    def leg_time(st, fl):
        conc, solo = 0.0, 0.0
        for (n, lane), v in st.items():
            if lane == "m":
                solo += v
            else:
                conc = max(conc, max(v, fl.get(n, 0.0)) if lane == "main" else v)
        return conc + solo

    for name, c, lane, w, eff, run in items:
        key = (name, lane)
        best = None
        # #10636: a concurrent class goes where it keeps the slowest leg of all where it is, then where its own lane is lightest,
        # so each lane (Darling main, Darling P, Lite) spreads over the legs while the makespan allows it. Taking the leg whose own
        # time grows least stacked every Lite class on the one leg with the least Darling main (a leg that held a heavy P class, no
        # main class and no Lite class ran 52 s of concurrent phase against 232 s on a leg of 194 main classes, CI run 47718357489),
        # and the model is least sure of exactly those legs. An M class adds its whole weight to its leg, so it keeps the leg whose
        # own time grows least.
        cur_max = max(leg_time(state[j], floors[j]) for j in range(shards))
        for i in range(shards):
            st, fl = state[i], floors[i]
            grown = dict(st)
            grown[key] = grown.get(key, 0.0) + eff
            grown_fl, run_now = fl, 0.0
            if run is not None:
                run_now = coll_secs[i].get((name, run[0]), 0.0) + run[1]
                grown_fl = dict(fl, **{name: max(fl.get(name, 0.0), run_now)})
            now = leg_time(grown, grown_fl)
            # #10858: `grown[key]` is the summed weights of the process's classes, not that sum floored at the leg's longest
            # collection. A floored sum is the same number for every class a leg can still take under its floor, so the leg with the
            # lowest floor won every one of them until its sum reached the floor: 30 of 36 classes of near-equal weight went to one
            # leg (CI run 47823617041), and a table error in those classes landed on one leg. The floor still sets the leg's time
            # through `now`.
            cand = (now, leg_time(st, fl), grown[key], i) if lane == "m" else (max(cur_max, now), grown[key], now, i)
            if best is None or cand < best[0]:
                best = (cand, i, run_now)
        i = best[1]
        state[i][key] = state[i].get(key, 0.0) + eff
        if run is not None:
            coll_secs[i][(name, run[0])] = best[2]
            floors[i][name] = max(floors[i].get(name, 0.0), best[2])
        out[name][0][i].append(c)
        out[name][2][i] += w
    return {n: ([sorted(sh) for sh in a], m, l) for n, (a, m, l) in out.items()}, [leg_time(state[j], floors[j]) for j in range(shards)]


def reconcile(classes, assignment):
    """Empty string when the shards hold every class exactly once and nothing else, else the difference."""
    seen = collections.Counter(c for shard in assignment for c in shard)
    want = set(classes)
    dup = sorted(c for c, n in seen.items() if n > 1)
    missing = sorted(want - set(seen))
    extra = sorted(set(seen) - want)
    if not (dup or missing or extra):
        return ""
    return f"duplicated={dup[:5]} missing={missing[:5]} extra={extra[:5]}"


def _lite_pack():
    spec = importlib.util.spec_from_file_location("lite_shard_pack", os.path.join(HERE, "lite-shard-pack.py"))
    mod = importlib.util.module_from_spec(spec)
    sys.dont_write_bytecode = True  # no __pycache__ beside the scripts in a checkout
    spec.loader.exec_module(mod)
    return mod


def without_missing_classes(table, err=None, source="darling-shard-weights.json", declared=None):
    """#5833: the table less every class the test sources no longer declare, each named on one stderr line (stdout is
    the shard's class list). The check is lite-shard-pack.py's, so the two packers judge a stale weight the same way.
    #10636: `source` is the file the table came from, for the warning, and `declared` the scan of the test sources when the
    caller cuts several tables (pack-legs scans both trees once, not once a suite)."""
    mod = _lite_pack()
    kept, warnings = mod.drop_missing_classes(table, mod.declared_class_names() if declared is None else declared, source)
    for line in warnings:
        print(line, file=err or sys.stderr)
    return kept


def _serial_names(tests_dir):
    names, unresolved = _lite_pack().serial_collection_names(tests_dir)
    if unresolved:
        raise SystemExit(f"refresh: could not resolve the collection name of {unresolved}")
    return names


def class_weights(timing_dirs, serial, named=None):
    """{class: mean weight over the runs} from every *.xml under each dir; one dir is one run. A dict given as `named` is filled with
    {class: collection name} for each class that sits in a named collection that is not DisableParallelization (#10699)."""
    per_run = []
    for d in timing_dirs:
        secs = collections.defaultdict(float)
        kind = {}
        paths = sorted(glob.glob(os.path.join(d, "**", "*.xml"), recursive=True)) if os.path.isdir(d) else sorted(glob.glob(d))
        for p in paths:
            try:
                root = ET.parse(p).getroot()
            except (ET.ParseError, OSError):
                continue
            for col in root.iter("collection"):
                name = col.get("name") or ""
                for t in col.iter("test"):
                    cls, raw = t.get("type"), t.get("time")
                    if not cls or raw is None:
                        continue
                    try:
                        s = float(raw)
                    except ValueError:
                        continue
                    if not math.isfinite(s) or s < 0:
                        continue
                    secs[cls] += s
                    if named is not None and name and name not in serial and not name.startswith("Test collection for "):
                        named[cls] = name
                    kind[cls] = CHAIN_WEIGHT if name == CHAIN_COLLECTION else (1.0 if name in serial else 1.0 / PARALLEL_CONCURRENCY)
        if secs:
            per_run.append({c: s * kind[c] for c, s in secs.items()})
    total = collections.defaultdict(list)
    for run in per_run:
        for c, w in run.items():
            total[c].append(w)
    return {c: sum(v) / len(v) for c, v in total.items()}, len(per_run)


def write_table(path, weights, runs, named=None):
    body = ",\n".join("    " + json.dumps(c) + ": " + format(round(weights[c], 2), "g") for c in sorted(weights))
    # #10699: the classes in a named collection (the chain, or another that runs its classes one after another), for the floor of a leg.
    extra = ""
    if named:
        extra = ',\n  "collections": {\n%s\n  }' % ",\n".join("    " + json.dumps(c) + ": " + json.dumps(named[c]) for c in sorted(named) if c in weights)
    text = ('{\n  "note": "Per-class wall-second weights for darling-shard-pack.py (#5669); rebuild with its `refresh` subcommand. '
            'live-postgres classes x %s, DisableParallelization classes x 1, any other class / %s; mean of %d full runs.",\n'
            '  "classes": {\n%s\n  }%s\n}\n') % (CHAIN_WEIGHT, PARALLEL_CONCURRENCY, runs, body, extra)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)
    json.loads(text)


# #10541: the xunit collection each test class sits in, read from the sources, for run-ci-leg.ps1's split of a slice into the
# processes of a leg. A `[Collection(...)]` attribute belongs to the next class or record declared after it with nothing but
# attributes and modifiers between. A class with no attribute takes its base class's, as xunit reads an inherited attribute.
_COLLECTION_USE = re.compile(r"\[\s*(?:Xunit\.)?Collection\(\s*([^)\]]+?)\s*\)\s*\]")
_TYPE_DECL = re.compile(r"\b(?:class|record)\s+([A-Za-z_]\w*)")
_BASE_TYPE = re.compile(r"\s*(?:<[^>{;]*>)?\s*(?:\([^){;]*\))?\s*:\s*([A-Za-z_][\w.]*)")
_CONST = re.compile(r'\bconst\s+string\s+([A-Za-z_]\w*)\s*=\s*"([^"]*)"')


def _source_texts(dirs):
    """The .cs sources under dirs, with every line that starts as a comment blanked: a doc comment quotes attributes.
    The walk is lite-shard-pack.py's source_files, which leaves out a bin or obj folder (build output, which a build writes while
    the scan runs). A source or a folder that cannot be read, or a source that is not valid UTF-8, raises an OSError that names
    it (#10655, #10667): a scan that skipped it would report success without the collections it declares."""
    lite = _lite_pack()
    out = []
    for d in dirs:
        for p in lite.source_files(d):
            out.append(_blank_comments(lite.read_source(p)))
    return out


_LINE_OR_STRING = re.compile(r'@?"(?:[^"\\\n]|\\.)*"|//[^\n]*')


def _blank_comments(text):
    """The text with every comment line blanked, and the trailing `// ...` of a code line cut (#10820): `[Collection("timing")] // a clock; ...`
    put the comment's `;` between the attribute and its class, and the scan took the attribute for one that belongs to no class."""
    return "\n".join("" if ln.lstrip().startswith("//") else _LINE_OR_STRING.sub(lambda m: "" if m.group(0).startswith("//") else m.group(0), ln)
                     for ln in text.split("\n"))


def class_collections(tests_dir):
    """{simple class name: set of collection names} for every class under tests_dir that sits in a named collection, and
    the set of collection expressions it could not resolve (each kept in the map as '?' + the expression). The name is a
    string literal, a `Holder.Member` constant (`const string Member = "..."` in a class Holder, in either test tree, as
    lite-shard-pack.py's serial_collection_names reads it) or a bare `Member` constant of the class the attribute sits on."""
    lite = _lite_pack()
    # #10820: the files the tests project compiles in from outside its folder are its classes too, so a linked [Collection] class gets its row.
    texts = _source_texts([tests_dir]) + [_blank_comments(lite.read_source(p)) for p in lite.project_linked_sources(tests_dir)]
    every = texts + _source_texts([os.path.join(REPO_ROOT, "Darling", "Darling.Tests"), os.path.join(REPO_ROOT, "Lite.Tests")])
    consts = {}
    for text in every:
        decls = [(m.start(), m.group(1)) for m in _TYPE_DECL.finditer(text)]
        for c in _CONST.finditer(text):
            owner = [name for pos, name in decls if pos < c.start()]
            if owner:
                consts.setdefault((owner[-1], c.group(1)), c.group(2))
    direct, bases, unresolved = {}, {}, set()
    for text in texts:
        for d in _TYPE_DECL.finditer(text):
            b = _BASE_TYPE.match(text, d.end())
            if b:
                bases.setdefault(d.group(1), b.group(1).rpartition(".")[2])
        for m in _COLLECTION_USE.finditer(text):
            expr = m.group(1).strip()
            if "\\" in expr or "{" in expr or '""' in expr or "+" in expr:
                continue  # the text of a string that quotes the attribute, not an attribute
            decl = _TYPE_DECL.search(text, m.end())
            if not decl or any(ch in text[m.end():decl.start()] for ch in "{};"):
                continue
            cls = decl.group(1)
            if expr.startswith("global::"):
                expr = expr[len("global::"):]
            if len(expr) >= 2 and expr[0] == expr[-1] == '"':
                name = expr[1:-1]
            else:
                holder, _, member = expr.rpartition(".")
                name = consts.get((holder.rpartition(".")[2] if holder else cls, member))
            if name is None:
                unresolved.add(expr)
                name = "?" + expr
            direct.setdefault(cls, set()).add(name)
    result = {}
    for cls in set(direct) | set(bases):
        seen, cur = set(), cls
        while cur and cur not in direct and cur not in seen:
            seen.add(cur)
            cur = bases.get(cur)
        if cur in direct:
            result[cls] = set(direct[cur])
    return result, unresolved


def arg(args, name, default=None, many=False):
    if name not in args:
        return [] if many else default
    i = args.index(name) + 1
    if not many:
        return args[i] if i < len(args) else default
    out = []
    while i < len(args) and not args[i].startswith("--"):
        out.append(args[i])
        i += 1
    return out


def main(argv):
    if argv[:1] == ["--self-test"]:
        return self_test()
    cmd, args = (argv[0] if argv else ""), argv[1:]
    if cmd == "pack":
        classes_file = arg(args, "--classes")
        try:
            shards, shard = int(arg(args, "--shards", "0")), int(arg(args, "--shard", "-1"))
        except ValueError:
            # #10662: a value that is not a number (`--shard` with no K reads the next option) gets the usage line, not a traceback.
            shards, shard = 0, -1
        if not classes_file or shards < 1 or not 0 <= shard < shards:
            print("pack: --classes FILE --shards N --shard K (0 <= K < N) are required", file=sys.stderr)
            return 2
        with open(classes_file, encoding="utf-8") as f:
            classes = [ln.strip() for ln in f if ln.strip()]
        # #10662: the stale-weight warning names the file the weights came from.
        weights_file = arg(args, "--weights", DEFAULT_WEIGHTS)
        out, method, loads = pack(classes, shards, without_missing_classes(load_table(weights_file), source=os.path.basename(weights_file)))
        problem = reconcile(classes, out)
        if problem:
            print(f"pack: the assignment lost or repeated a class ({problem})", file=sys.stderr)
            return 1
        print(f"# method={method} classes={len(set(classes))} shard_loads={','.join(format(x, '.0f') for x in loads)}")
        for c in out[shard]:
            print(c)
        return 0
    if cmd == "pack-legs":
        # #10623: `# <suite> method=... classes=... shard_loads=... leg_secs=...` (#10636: the modelled seconds of each leg) for each suite, then `<suite><TAB><class>` for every class
        # of shard K. A suite is given by --<suite>-classes FILE with --<suite>-weights FILE and --<suite>-parts FILE (one
        # `class<TAB>P|M` a line, a class it lacks runs in the main process).
        # #10636: --all-shards in place of --shard K prints every shard as `<suite><TAB><K><TAB><class>`, so a dry run of every leg
        # cuts once and not once a leg (the cut is the same on every leg, and each cut scans both test trees).
        all_shards = "--all-shards" in args
        if all_shards and "--shard" in args:
            # #10662: the two output modes are refused together, not one of them taken in silence, and before a number is read, so
            # `--shard --all-shards` (no K) gets this answer and not a traceback.
            print("pack-legs: give --shard K or --all-shards, not both", file=sys.stderr)
            return 2
        try:
            shards, shard = int(arg(args, "--shards", "0")), int(arg(args, "--shard", "-1"))
        except ValueError:
            shards, shard = 0, -1
        if shards < 1 or not (all_shards or 0 <= shard < shards):
            print("pack-legs: --shards N and --shard K (0 <= K < N) or --all-shards are required", file=sys.stderr)
            return 2
        suites, listed, declared = [], {}, None
        for name, merge_p, default_weights in (("darling", False, DEFAULT_WEIGHTS), ("lite", True, os.path.join(HERE, "lite-shard-weights.json"))):
            classes_file = arg(args, f"--{name}-classes")
            if not classes_file:
                continue
            with open(classes_file, encoding="utf-8") as f:
                classes = [ln.strip() for ln in f if ln.strip()]
            parts = {}
            parts_file = arg(args, f"--{name}-parts")
            if parts_file:
                with open(parts_file, encoding="utf-8") as f:
                    for ln in f:
                        cls, _, part = ln.rstrip("\r\n").partition("\t")
                        if cls and part in ("P", "M"):
                            parts[cls] = part
            weights_file = arg(args, f"--{name}-weights", default_weights)
            if declared is None:
                declared = _lite_pack().declared_class_names()
            table = without_missing_classes(load_table(weights_file), source=os.path.basename(weights_file), declared=declared)
            suite = {"name": name, "classes": classes, "table": table, "parts": parts, "merge_p": merge_p}
            if name == "darling":
                # #10699: the collection of each class the main process runs, from the weights file (refresh writes it).
                suite["collections"] = load_collections(weights_file)
            suites.append(suite)
            listed[name] = classes
        if not suites:
            print("pack-legs: --darling-classes FILE and/or --lite-classes FILE are required", file=sys.stderr)
            return 2
        result, leg_secs = pack_legs_timed(suites, shards)
        for s in suites:
            assignment, method, loads = result[s["name"]]
            problem = reconcile(listed[s["name"]], assignment)
            if problem:
                print(f"pack-legs: the {s['name']} assignment lost or repeated a class ({problem})", file=sys.stderr)
                return 1
            print(f"# {s['name']} method={method} classes={len(set(listed[s['name']]))} shard_loads={','.join(format(x, '.0f') for x in loads)} leg_secs={','.join(format(x, '.0f') for x in leg_secs)}")
        for s in suites:
            for k in (range(shards) if all_shards else [shard]):
                for c in result[s["name"]][0][k]:
                    print(f"{s['name']}\t{k}\t{c}" if all_shards else f"{s['name']}\t{c}")
        return 0
    if cmd == "collections":
        # #10541: `use<TAB>Class<TAB>collection` for every class in a named collection ('?' + the expression when the name
        # could not be resolved), then `serial<TAB>name` for every collection declared DisableParallelization = true.
        tests_dir = arg(args, "--tests-dir")
        if not tests_dir or not os.path.isdir(tests_dir):
            print("collections: --tests-dir DIR (an existing test project folder) is required", file=sys.stderr)
            return 2
        try:
            uses, _ = class_collections(tests_dir)
        except OSError as e:
            print(f"collections: cannot read the test source {e.filename}: {e.strerror or e}", file=sys.stderr)
            return 1
        for cls in sorted(uses):
            for name in sorted(uses[cls]):
                print(f"use\t{cls}\t{name}")
        names, unresolved = _lite_pack().serial_collection_names(tests_dir)
        for name in sorted(names):
            print(f"serial\t{name}")
        for expr in sorted(unresolved):
            print(f"serial\t?{expr}")
        return 0
    if cmd == "refresh":
        dirs, out_path = arg(args, "--timings", many=True), arg(args, "--out")
        if not dirs or not out_path:
            print("refresh: --timings DIR [DIR ...] --out FILE are required", file=sys.stderr)
            return 2
        named = {}
        weights, runs = class_weights(dirs, _serial_names(arg(args, "--tests-dir", DEFAULT_TESTS_DIR)), named)
        if not weights:
            print("refresh: no usable timings under the given directories", file=sys.stderr)
            return 1
        write_table(out_path, weights, runs, named)
        print(f"wrote {len(weights)} classes from {runs} run(s) to {out_path}")
        return 0
    print(__doc__)
    return 2


def self_test():
    # Hash fallback matches the cut the PowerShell script made: first four bytes, little endian.
    assert hash_shard("Darling.Tests.Foo", 6) == struct.unpack("<I", hashlib.sha256(b"Darling.Tests.Foo").digest()[:4])[0] % 6
    names = [f"N.C{i}" for i in range(40)]
    table = {n: float(1 + (i * 7) % 13) for i, n in enumerate(names)}
    a, method, loads = pack(names, 4, table)
    assert method == "duration" and reconcile(names, a) == "", (method, reconcile(names, a))
    assert pack(list(reversed(names)), 4, table)[0] == a, "the same class set must give the same assignment in any order"
    assert max(loads) - min(loads) <= max(table.values()), loads
    # A class missing from the table is still assigned exactly once.
    more = names + ["N.NewClass"]
    b, method, _ = pack(more, 4, table)
    assert method == "duration" and reconcile(more, b) == ""
    # #9262: a missing class weighs the mean of its own kind. Three shards, three known live classes at 100 s and many light
    # others: a missing live class weighs 100, so two heavy classes share a shard (load 200). At the table mean (about 28) it would
    # fit beside a light shard's load and the heaviest shard would stay at 100.
    kinds = {f"N.Live{i}LiveTests": 100.0 for i in range(3)}
    kinds.update({f"N.Plain{i}": 1.0 for i in range(8)})
    k, method, kloads = pack(list(kinds) + ["N.NewLiveTests"], 3, kinds)
    assert method == "duration" and reconcile(list(kinds) + ["N.NewLiveTests"], k) == "" and max(kloads) >= 200.0, kloads
    fill = _lite_pack().missing_class_weight({"N.A": 2.0, "N.B": 4.0, "N.CLiveTests": 50.0})
    assert (fill("N.NewLiveTests"), fill("N.New"), _lite_pack().missing_class_weight({})("N.X")) == (50.0, 3.0, 0.0)
    # A skewed kind: the weight is the MEAN of its kind. Live known 1, 1 and 100 (median 1, mean 34), others 2, 4 and 12 (median 4,
    # mean 6): the median would call an unknown live class cheap, and packing adds weights, so the expected cost is the mean.
    skew = _lite_pack().missing_class_weight({"N.XLiveTests": 1.0, "N.YLiveTests": 1.0, "N.ZLiveTests": 100.0,
                                              "N.A": 2.0, "N.B": 4.0, "N.C": 12.0})
    assert (skew("N.NewLiveTests"), skew("N.New")) == (34.0, 6.0), (skew("N.NewLiveTests"), skew("N.New"))
    # Too little coverage, no table, or an all-zero table falls back to the hash cut, and still loses nothing.
    for bad in ({}, {n: 0.0 for n in names}, {names[0]: 5.0}):
        c, method, _ = pack(names, 4, bad)
        assert method == "hash" and reconcile(names, c) == "", method
    # More shards than classes leaves shards empty but never drops a class.
    d, _, _ = pack(names[:3], 6, {n: 1.0 for n in names[:3]})
    assert reconcile(names[:3], d) == "" and sum(1 for s in d if s) == 3
    # The longest class does not share a shard with the next longest while a shard is empty.
    e, _, _ = pack(["A", "B", "C"], 3, {"A": 9.0, "B": 8.0, "C": 1.0})
    assert sorted(len(s) for s in e) == [1, 1, 1]
    # Table loading: a malformed file is no table.
    with tempfile.TemporaryDirectory() as tmp:
        p = os.path.join(tmp, "w.json")
        with open(p, "w", encoding="utf-8") as f:
            f.write("{not json")
        assert load_table(p) == {} and load_table(os.path.join(tmp, "missing.json")) == {}
        write_table(p, {"N.A": 1.234, "N.B": 0.0}, 2)
        assert load_table(p) == {"N.A": 1.23, "N.B": 0.0}
    # class_weights: the chain, a serial collection and a parallel one weigh differently.
    with tempfile.TemporaryDirectory() as tmp:
        with open(os.path.join(tmp, "t.xml"), "w", encoding="utf-8") as f:
            f.write('<assemblies><assembly>'
                    '<collection name="live-postgres"><test type="N.Live" time="10"/></collection>'
                    '<collection name="serial-one"><test type="N.Ser" time="10"/></collection>'
                    '<collection name="other"><test type="N.Par" time="8"/><test type="N.Par" time="2"/></collection>'
                    '</assembly></assemblies>')
        named = {}
        w, runs = class_weights([tmp], {"serial-one"}, named)
        assert runs == 1 and w == {"N.Live": 8.0, "N.Ser": 10.0, "N.Par": 2.5}, w
        # #10699: the chain and another named collection are kept for the floor of a leg, a serial one is not (it is a P or M class).
        assert named == {"N.Live": "live-postgres", "N.Par": "other"}, named
        table_path = os.path.join(tmp, "table.json")
        write_table(table_path, w, runs, named)
        assert load_table(table_path) == {"N.Live": 8.0, "N.Ser": 10.0, "N.Par": 2.5} and load_collections(table_path) == named
    # A weight for a class no test source declares is left out (with its warning line on stderr).
    err = io.StringIO()
    kept = without_missing_classes({"Darling.Tests.DarlingShardPackNoSuchClassTests": 1.0}, err)
    assert kept == {} and err.getvalue().count("DarlingShardPackNoSuchClassTests") == 1, (kept, err.getvalue())
    # #10541 class_collections: a literal, a Holder.Name constant, a global:: prefix, an inherited attribute, and a doc comment
    # or a string that quotes an attribute, which is no attribute.
    with tempfile.TemporaryDirectory() as tmp:
        with open(os.path.join(tmp, "a.cs"), "w", encoding="utf-8") as f:
            f.write('public static class HolderCollection\n{\n    public const string Name = "held";\n}\n'
                    '[Collection("lit")]\n[Trait("Cost", "Slow")]\npublic sealed class LitTests {}\n'
                    '[Collection(global::N.HolderCollection.Name)]\npublic class HeldTests {}\n'
                    'public sealed class DerivedTests : HeldTests {}\n'
                    '/// <c>[Collection("doc")]</c>\npublic sealed class PlainTests { string s = "[Collection(\\"q\\")]"; }\n'
                    '[Collection(Missing.Name)]\npublic sealed class LostTests {}\n')
        uses, unresolved = class_collections(tmp)
        assert uses == {"LitTests": {"lit"}, "HeldTests": {"held"}, "DerivedTests": {"held"}, "LostTests": {"?Missing.Name"}}, uses
        assert unresolved == {"Missing.Name"}, unresolved
    # #10623 pack_legs: every class of every suite lands in exactly one leg, in any input order, and a suite with an unusable
    # table is cut by the hash and stays out of the balance.
    mains = {f"D.Main{i}": float(5 + i) for i in range(12)}
    ps = {f"D.P{i}": 4.0 for i in range(4)}
    ms = {"D.M0": 3.0, "D.M1": 2.0}
    lites = {f"L.C{i}": 2.0 for i in range(6)}
    dtab, kinds = {**mains, **ps, **ms}, {**{c: "P" for c in ps}, **{c: "M" for c in ms}}
    ds = {"name": "darling", "classes": list(dtab), "table": dtab, "parts": kinds, "merge_p": False}
    ls = {"name": "lite", "classes": list(lites), "table": lites, "parts": {}, "merge_p": True}
    res = pack_legs([ds, ls], 3)
    assert reconcile(ds["classes"], res["darling"][0]) == "" and reconcile(ls["classes"], res["lite"][0]) == "", res
    rev = pack_legs([dict(ds, classes=list(reversed(ds["classes"]))), dict(ls, classes=list(reversed(ls["classes"])))], 3)
    assert rev == res, "the same class sets must give the same legs in any order"
    bad = pack_legs([dict(ds, table={}), ls], 3)
    assert bad["darling"][1] == "hash" and bad["lite"][1] == "duration" and reconcile(ds["classes"], bad["darling"][0]) == ""
    print("darling-shard-pack self-test passed")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except OSError as e:
        # #10667: a source the scan cannot read is named on one line, not left to a traceback.
        print(f"darling-shard-pack: cannot read {e.filename}: {e.strerror or e}", file=sys.stderr)
        sys.exit(1)
