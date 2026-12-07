#!/usr/bin/env python3
"""Duration-aware shard assignment for the Lite test matrix, with a proof that it loses no class (#5208).

  lite-shard-pack.py pack      --classes FILE --shards N --out DIR [--timings DIR ...] [--tests-dir DIR] [--classes-source TEXT]
  lite-shard-pack.py reconcile --classes FILE --shards N --out DIR [--classes-source TEXT]
  lite-shard-pack.py backtest  --runs DIR [DIR ...] [--tests-dir DIR]
  lite-shard-pack.py --self-test

`pack` reads the full discovered class list (one class per line) and writes DIR/shard-K.txt for K in
0..N-1. Weights come from xUnit v3 `-xml` result files (sum of <test time> per `type`; a test with no `time`,
or a NaN, infinite or negative one, has no timing). Classes are placed longest-first into the shard with the
least accumulated time; ties break on class name, then shard index, so the same inputs always give the same
assignment. A class that runs one at a time weighs its test seconds; any other class weighs its test seconds
divided by PARALLEL_CONCURRENCY, because that is how many seconds of parallel classes fit in one wall second.
Serial classes are the ones whose xUnit collection is declared `DisableParallelization = true`: the XML names each
class's collection, and the declarations are read from the test sources (`--tests-dir`, default Lite.Tests at
the repo root), so there is no hand-kept list to rot. Every class weighs at least MIN_WEIGHT, so a class whose tests were all skipped still moves a
shard's load and no shard is left empty. A class with no timing history gets the MEAN weight of the known
classes of its own kind (a LiveTests name or any other). When the timings are missing, unreadable, empty, all zero, or cover less than MIN_COVERAGE of the
discovered classes, the assignment falls back to the class-name hash (SHA-256 first byte modulo N), the cut
the workflow used before this script existed. A timed class the test sources no longer declare is left out, with
one warning line each (#5833).

`backtest` replays the model: the DIRs are runs in time order, each holding one xUnit XML per shard. For every run after
the first it weighs that run's shards by the PREVIOUS run's timings and prints modelled against ran, the way the real
cut sees them, with each shard's error and the share of shards within 20 %. It writes nothing and the workflow never
calls it (#5208). When the earlier run's XML carries the `cpu-ms` attachment (Lite.Tests' per-test CPU accountant), it
adds one line: the error a CPU-weighted cut would have had beside the wall-weighted error, both scaled to the run's
total seconds so the unit drops out. `pack` ignores cpu-ms: wall weights still cut the shards.

`reconcile` is the guard: it fails (exit 1) unless the shard files hold every discovered class exactly once
and nothing else, and prints both differences. `pack` runs it before it exits, so a bad packer cannot
produce a green run, and the workflow runs it again on the files each shard actually reads. Its error lines name where
each side came from (--classes-source says which class listing the file holds, #6117).
"""
import collections
import contextlib
import errno
import glob
import hashlib
import io
import math
import os
import re
import sys
import tempfile
import xml.etree.ElementTree as ET

MIN_COVERAGE = 0.8
MIN_WEIGHT = 0.001
# Effective concurrency of the parallel classes in a Lite shard (#5208): least squares over the 36 shard walls of nine
# full dev and train runs (each shard's own parallel and serial seconds against its assembly wall), where
# wall = parallel seconds / 3.56 + serial seconds. A serial class (DisableParallelization collection) runs alone, so
# each of its seconds costs a whole wall second; a parallel class's seconds overlap about 3.56 deep (the assembly
# runs 4 collection threads). The old 3.4 over-predicted by 16 s on average; a free serial multiplier or a fixed
# per-shard cost fits no better than this one constant, so the model keeps its shape. A blend of each class's seconds
# with its test count was tried and dropped: replayed on 13 fresh timing artifacts it beat the plain cut in 78 of 156
# ordered pairs, a coin flip.
# Re-checked against 14 dev runs (`backtest`, #5208): from a shard's OWN seconds the model is 3 % off on average and every
# shard is within 20 %; from the PREVIOUS run's seconds it is 25 % off and 46 % of shards are within 20 %. The gap is the
# weights, not this constant: a class's seconds swing with what runs beside it (one test class took 0.2 s a test in one run
# and 5.6 s a test in another), so no estimator over earlier runs got under about 19 % (median of the last 5, median of all
# the other 13, minimum, trimmed mean, a power or a cap on each weight).
PARALLEL_CONCURRENCY = 3.56
DEFAULT_TESTS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "Lite.Tests")


def read_classes(path):
    with open(path, encoding="utf-8") as f:
        return [ln.strip() for ln in f if ln.strip()]


def load_weights(dirs):
    """Seconds per class from every *.xml under dirs. Returns {} when nothing usable was read."""
    weights = collections.defaultdict(float)
    for d in dirs:
        paths = sorted(glob.glob(os.path.join(d, "**", "*.xml"), recursive=True)) if os.path.isdir(d) else sorted(glob.glob(d))
        for p in paths:
            try:
                root = ET.parse(p).getroot()
            except (ET.ParseError, OSError):
                continue
            for t in root.iter("test"):
                cls = t.get("type")
                raw = t.get("time")
                if not cls or raw is None:
                    continue
                try:
                    secs = float(raw)
                except ValueError:
                    continue
                if not math.isfinite(secs) or secs < 0:
                    continue
                weights[cls] += secs
    return dict(weights)


def load_collections(dirs):
    """{class: xUnit collection name} from every *.xml under dirs (the <collection name> a test sits in)."""
    result = {}
    for d in dirs:
        paths = sorted(glob.glob(os.path.join(d, "**", "*.xml"), recursive=True)) if os.path.isdir(d) else sorted(glob.glob(d))
        for p in paths:
            try:
                root = ET.parse(p).getroot()
            except (ET.ParseError, OSError):
                continue
            for col in root.iter("collection"):
                name = col.get("name")
                if not name:
                    continue
                for t in col.iter("test"):
                    if t.get("type"):
                        result[t.get("type")] = name
    return result


_SERIAL_DEF = re.compile(r"\[\s*(?:Xunit\.)?CollectionDefinition\(\s*([^,)]+?)\s*,\s*DisableParallelization\s*=\s*true\b")


def _raise_walk_error(err):
    """os.walk's onerror: a folder it cannot list stops the scan and names the folder (#10667). glob.glob drops such a folder
    without a word, so the scan would report success without the sources under it."""
    raise err


def source_files(root, top_only=False):
    """The .cs paths under root, sorted, in the one walk every pass of these packers reads sources through (#10667): a bin or obj
    folder is build output (a build writes there while the scan runs, and obj holds generated declarations), so the walk does not
    enter one, and a folder it cannot list raises the OSError, which names the folder. A path that ends in .cs is returned whether it
    is a file or not, as glob's pattern did, so open() names one that cannot be read. top_only lists root's own files. A folder that
    does not exist holds none."""
    if not os.path.isdir(root):
        return []
    found = []
    for here, dirs, files in os.walk(root, onerror=_raise_walk_error):
        found.extend(os.path.join(here, n) for n in files + dirs if n.lower().endswith(".cs"))
        if top_only:
            break
        dirs[:] = [d for d in dirs if d not in ("bin", "obj")]
    return sorted(found)


def read_source(path, errors="strict"):
    """The text of a .cs source. A source that cannot be read, or is not valid UTF-8, raises an OSError that names the file (#10667):
    UnicodeDecodeError is not an OSError, and its own text names no file, so a caller's `except OSError` would miss it and the run
    would stop on a traceback that does not say which source it was reading."""
    try:
        with open(path, encoding="utf-8-sig", errors=errors) as f:
            return f.read()
    except UnicodeDecodeError as e:
        raise OSError(errno.EILSEQ, f"not valid UTF-8 (byte {e.start})", path) from e


def project_linked_sources(tests_dir):
    """The .cs files the project in tests_dir compiles in from outside its folder (#10820), as sorted absolute paths: every
    `<Compile Include="../Darling/Darling.Tests/X.cs" Link="X.cs" />` of a *.csproj directly in tests_dir (the project file writes
    its separators as backslashes, and the path is read with either). A wildcard or an MSBuild property in an Include is skipped (the walk of the folder reads what it
    names), and so is a file inside tests_dir, which the walk of the folder already reads. A named file that does not exist raises
    the OSError that names it: a scan that skipped it would record the collections of a project that does not build."""
    if not os.path.isdir(tests_dir):
        return []
    inside = os.path.normcase(os.path.realpath(tests_dir)) + os.sep
    found = set()
    for proj in sorted(glob.glob(os.path.join(glob.escape(tests_dir), "*.csproj"))):
        # #10834: read as XML, so an Include inside a comment is not an item and a single-quoted one is. The element is matched by its
        # local name (an old-style project file declares the MSBuild namespace on <Project>).
        try:
            root = ET.parse(proj).getroot()
        except (ET.ParseError, ValueError) as e:
            raise OSError(errno.EINVAL, f"not valid XML ({e})", proj) from e
        for elem in root.iter():
            if not isinstance(elem.tag, str) or elem.tag.rsplit("}", 1)[-1] != "Compile":
                continue
            for item in elem.get("Include", "").split(";"):
                item = item.strip()
                if not item.lower().endswith(".cs") or "*" in item or "$(" in item:
                    continue
                path = os.path.normpath(os.path.join(tests_dir, item.replace("\\", "/")))
                if (os.path.normcase(os.path.realpath(path)) + os.sep).startswith(inside):
                    continue
                if not os.path.isfile(path):
                    raise FileNotFoundError(errno.ENOENT, f"linked from {os.path.basename(proj)} but not there", path)
                found.add(path)
    return sorted(found)


def linked_texts():
    """The Darling.Tests sources: Lite.Tests compiles some of them in (ApplicationThemeGuard.cs), so a collection name a
    Lite.Tests declaration takes from a constant there is declared in this tree, not under Lite.Tests."""
    return [read_source(p) for p in source_files(os.path.join(REPO_ROOT, "Darling", "Darling.Tests"), top_only=True)]


def serial_collection_names(tests_dir):
    """Names of the collections declared `[CollectionDefinition(name, DisableParallelization = true)]` (or
    `[Xunit.CollectionDefinition(...)]`) under tests_dir, plus the declarations it could not resolve to a name.
    `name` is a string literal, a `Holder.Member` constant, found as `const string Member = "..."` in a class
    Holder, or a bare `Member` constant, found as `const string Member = "..."` in the class the attribute sits on."""
    texts = [read_source(p) for p in source_files(tests_dir) + project_linked_sources(tests_dir)]  # #10820: and the files the project links in
    names, unresolved, linked = set(), [], None
    for text in texts:
        for m in _SERIAL_DEF.finditer(text):
            expr = m.group(1).strip()
            if "\\" in expr or "{" in expr:
                continue  # the text of an interpolated message string that quotes the attribute, not a declaration
            if len(expr) >= 2 and expr[0] == expr[-1] == '"':
                names.add(expr[1:-1])
                continue
            holder, _, member = expr.rpartition(".")
            found = None
            if not holder:
                # A bare `Name`: the constant of the class the attribute sits on, declared just below it.
                mm = re.search(r"const\s+string\s+" + re.escape(member) + r'\s*=\s*"([^"]*)"', text[m.end():m.end() + 400])
                if mm:
                    found = mm.group(1)
            if holder:
                pat = re.compile(r"\bclass\s+" + re.escape(holder.rpartition(".")[2]) + r"\b[\s\S]{0,400}?const\s+string\s+"
                                 + re.escape(member) + r'\s*=\s*"([^"]*)"')
                if linked is None:
                    linked = linked_texts()
                for t in texts + linked:
                    mm = pat.search(t)
                    if mm:
                        found = mm.group(1)
                        break
            if found is None:
                unresolved.append(expr)
            else:
                names.add(found)
    return names, unresolved


REPO_ROOT = os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
TEST_SOURCE_DIRS = (os.path.join(REPO_ROOT, "Lite.Tests"), os.path.join(REPO_ROOT, "Darling", "Darling.Tests"))
_DECLARATION = re.compile(r"\b(?:class|record|struct)\s+([A-Za-z_]\w*)")


def declared_class_names(dirs=TEST_SOURCE_DIRS):
    """Every class, record and struct name the C# files under DIRS declare (bin and obj left out). Both test projects
    are read, because each compiles some of the other's files in. Empty when no DIR exists."""
    names = set()
    for d in dirs:
        for p in source_files(d):
            # A name is all this pass wants, so a byte that is not UTF-8 is replaced and does not stop the scan.
            names.update(_DECLARATION.findall(read_source(p, errors="replace")))
    return names


def drop_missing_classes(weights, declared, source):
    """#5833: a weight whose class the test sources no longer declare (a deleted or renamed class) is left out, with
    one warning line each, instead of being carried. Returns (kept weights, warning lines); the caller prints the
    lines where its output carries them. A class is matched by its own name (`Ns.Outer+Inner` is `Inner`, and a
    generic arity suffix is ignored). With no declarations to compare against, nothing is dropped."""
    if not declared:
        return dict(weights), []
    kept, warnings = {}, []
    for name in sorted(weights):
        if re.split(r"[.+/]", name)[-1].split("`")[0] in declared:
            kept[name] = weights[name]
        else:
            warnings.append(f"::warning title=Shard weights::{source} has a weight for {name}, a class the test sources "
                            "no longer declare; it is left out")
    return kept, warnings


def hash_shard(name, shards):
    return hashlib.sha256(name.encode("utf-8")).digest()[0] % shards


LIVE_CLASS_SUFFIX = "LiveTests"


def class_kind(name):
    """The kind of a class, from its name alone: "live" when the simple name ends in LiveTests (a class that stands up a
    PostgreSQL store, or a Lite class that reads a real one), else "other". #9262: the two kinds cost very different seconds,
    so a class the weight tables do not know weighs the mean of its own kind, not one number for every class."""
    return "live" if re.split(r"[.+/]", name)[-1].split("`")[0].endswith(LIVE_CLASS_SUFFIX) else "other"


def _mean(values):
    return sum(values) / len(values)


def missing_class_weight(known):
    """A function name -> weight for a class the table does not know (#9262): the MEAN of the known weights of that
    class's kind. A kind with no known class takes the mean of all known weights. With nothing known it weighs 0. The mean,
    not the median: packing adds weights, so the expected cost of an unknown class is the mean, and a few very heavy live
    classes make the median of its kind far too low (Darling table: live median 1.38 s, mean 3.96 s)."""
    by_kind = {}
    for name, w in known.items():
        by_kind.setdefault(class_kind(name), []).append(w)
    overall = _mean(list(known.values())) if known else 0.0
    means = {k: _mean(v) for k, v in by_kind.items()}
    return lambda name: means.get(class_kind(name), overall)


def class_weight(raw, is_serial):
    """Wall-clock cost of a class: a serial class's seconds, or a parallel class's seconds spread over the overlap."""
    return raw if is_serial else raw / PARALLEL_CONCURRENCY


def predicted_walls(assignment, weights, serial):
    """Modelled wall seconds per shard: parallel seconds / PARALLEL_CONCURRENCY + serial seconds. A class with no
    timing counts at the mean of the timed classes of its kind, as `pack` places it (#5208, #9262)."""
    assigned = {c for shard in assignment for c in shard}
    fill = missing_class_weight({c: weights[c] for c in assigned if c in weights})
    return [sum(class_weight(weights[c] if c in weights else fill(c), c in serial) for c in shard) for shard in assignment]


def shard_results(d):
    """[(file name, set of classes, assembly wall seconds)] for every XML under d, one XML per shard. A file that does
    not parse or has no assembly time is skipped."""
    out = []
    for p in sorted(glob.glob(os.path.join(d, "**", "*.xml"), recursive=True)):
        try:
            a = ET.parse(p).getroot().find("assembly")
            wall = float(a.get("time"))
        except (ET.ParseError, OSError, AttributeError, TypeError, ValueError):
            continue
        classes = {t.get("type") for t in a.iter("test") if t.get("type")}
        if classes and math.isfinite(wall) and wall > 0:
            out.append((os.path.basename(p), classes, wall))
    return out


def backtest(run_dirs, serial_names):
    """Rows (run dir, shard file, modelled s, ran s) for each run after the first, modelled from the run before it
    with the weights and serial classes `pack` would have used."""
    rows = []
    for prev, cur in zip(run_dirs, run_dirs[1:]):
        weights = load_weights([prev])
        serial = {c for c, col in load_collections([prev]).items() if col in serial_names}
        shards = shard_results(cur)
        walls = predicted_walls([sorted(cl) for _, cl, _ in shards], weights, serial)
        rows += [(cur, name, pw, wall) for (name, _, wall), pw in zip(shards, walls)]
    return rows


def load_cpu_weights(dirs):
    """Managed CPU seconds per class from the `cpu-ms` attachments in every *.xml under dirs (Lite.Tests' per-test CPU
    accountant, #5208). Returns {} when no test carries one. A missing, junk, NaN, infinite or negative value counts nothing."""
    weights = collections.defaultdict(float)
    for d in dirs:
        paths = sorted(glob.glob(os.path.join(d, "**", "*.xml"), recursive=True)) if os.path.isdir(d) else sorted(glob.glob(d))
        for p in paths:
            try:
                root = ET.parse(p).getroot()
            except (ET.ParseError, OSError):
                continue
            for t in root.iter("test"):
                cls = t.get("type")
                if not cls:
                    continue
                for a in t.iter("attachment"):
                    if a.get("name") != "cpu-ms":
                        continue
                    try:
                        ms = float((a.text or "").strip())
                    except ValueError:
                        break
                    if math.isfinite(ms) and ms >= 0:
                        weights[cls] += ms / 1000.0
                    break
    return dict(weights)


def backtest_cpu(run_dirs, serial_names):
    """Rows (run dir, shard file, cpu-weighted share error, wall-weighted share error) for each run after the first
    whose PREVIOUS run carries cpu-ms. Each model's per-shard loads are scaled so they sum to the run's total ran
    seconds, which takes the unit out (CPU seconds are not wall seconds): what is compared is how well each weight
    predicts a shard's SHARE of the work. The wall model is the one `backtest` uses; the CPU model weighs every class
    at its CPU seconds (a CPU weight has no serial/parallel split), a class with no CPU history at the mean of the rest."""
    rows = []
    for prev, cur in zip(run_dirs, run_dirs[1:]):
        cpu = load_cpu_weights([prev])
        shards = shard_results(cur)
        if not cpu or not shards:
            continue
        assignment = [sorted(cl) for _, cl, _ in shards]
        ran = [wall for _, _, wall in shards]
        serial = {c for c, col in load_collections([prev]).items() if col in serial_names}
        wall_model = predicted_walls(assignment, load_weights([prev]), serial)
        assigned = {c for shard in assignment for c in shard}
        known = [cpu[c] for c in assigned if c in cpu]
        default = sum(known) / len(known) if known else 0.0
        cpu_model = [sum(cpu.get(c, default) for c in shard) for shard in assignment]
        total = sum(ran)
        scaled = []
        for model in (cpu_model, wall_model):
            s = sum(model)
            scaled.append([m * total / s for m in model] if s > 0 else [0.0] * len(model))
        rows += [(cur, name, abs(c - r) / r, abs(w - r) / r) for (name, _, r), c, w in zip(shards, scaled[0], scaled[1])]
    return rows


def pack(classes, shards, weights, serial=frozenset()):
    """Returns (assignment: list of lists, method). Never drops or duplicates a class. `serial` is the set of
    classes that run one at a time; with none, every weight is scaled alike and the cut is the plain sum cut."""
    unique = sorted(set(classes))
    known = {c: weights[c] for c in unique if c in weights}
    usable = bool(unique) and bool(known) and len(known) / len(unique) >= MIN_COVERAGE and sum(known.values()) > 0
    out = [[] for _ in range(shards)]
    if not usable:
        for c in unique:
            out[hash_shard(c, shards)].append(c)
        return out, "hash"
    fill = missing_class_weight(known)
    # The floor makes an empty shard impossible whenever there are at least as many classes as shards: a zero-time
    # class (every test skipped) would otherwise never move a shard's load off zero.
    weight = {c: max(class_weight(known[c] if c in known else fill(c), c in serial), MIN_WEIGHT) for c in unique}
    load = [0.0] * shards
    for c in sorted(unique, key=lambda c: (-weight[c], c)):
        k = min(range(shards), key=lambda i: (load[i], i))
        out[k].append(c)
        load[k] += weight[c]
    return out, "duration"


def reconcile(classes, assignment):
    """Returns a list of problems; empty means the shards are exactly the discovered set, once each."""
    full = set(classes)
    seen = collections.Counter(c for shard in assignment for c in shard)
    missing = sorted(full - set(seen))
    extra = sorted(set(seen) - full)
    dup = sorted(c for c, n in seen.items() if n > 1)
    problems = []
    if missing:
        problems.append(f"{len(missing)} discovered class(es) in NO shard (would never run): " + ", ".join(missing[:50]))
    if extra:
        problems.append(f"{len(extra)} shard class(es) not in the discovered set: " + ", ".join(extra[:50]))
    if dup:
        problems.append(f"{len(dup)} class(es) in more than one shard: " + ", ".join(dup[:50]))
    if not full:
        problems.append("the discovered class set is empty")
    return problems


def write_shards(out, assignment):
    os.makedirs(out, exist_ok=True)
    for k, shard in enumerate(assignment):
        with open(os.path.join(out, f"shard-{k}.txt"), "w", encoding="utf-8", newline="\n") as f:
            f.write("".join(c + "\n" for c in shard))


def read_shards(out, shards):
    result = []
    for k in range(shards):
        p = os.path.join(out, f"shard-{k}.txt")
        result.append(read_classes(p) if os.path.exists(p) else [])
    return result


def run_reconcile(classes, assignment, classes_src=None, shards_src=None, annotate=True):
    """Prints and returns 1 on any problem. classes_src and shards_src say where each side came from (#6117), so a
    disagreement names both. annotate=False prints plain lines: the self-test's deliberate failure must not raise
    a `##[error]` annotation that a reader of the job summary takes for the real failure (#6117)."""
    problems = reconcile(classes, assignment)
    seen = {c for shard in assignment for c in shard}
    where = (f" [class list: {classes_src or 'unnamed'}, {len(set(classes))} classes; "
             f"shard files: {shards_src or 'unnamed'}, {len(seen)} classes in {len(assignment)} shards]")
    for p in problems:
        print(("::error title=Lite shard reconciliation failed::" if annotate else "expected problem: ") + p + where)
    if problems:
        print("RECONCILIATION FAILED: the shard lists are not exactly the discovered class set.")
        return 1
    print(f"reconciled: {len(set(classes))} classes, each in exactly one of {len(assignment)} shards")
    return 0


def arg(args, name, default=None, many=False):
    vals = [args[i + 1] for i, a in enumerate(args) if a == name and i + 1 < len(args)]
    if many:
        return vals
    return vals[-1] if vals else default


def _positional(args):
    """The values after --runs up to the next flag (a shell hands them over as separate arguments)."""
    if "--runs" not in args:
        return []
    out = []
    for a in args[args.index("--runs") + 1:]:
        if a.startswith("--"):
            break
        out.append(a)
    return out


def run_backtest(run_dirs, tests_dir):
    if len(run_dirs) < 2:
        print("backtest needs at least two run directories, oldest first")
        return 2
    serial_names, _ = serial_collection_names(tests_dir)
    rows = backtest(run_dirs, serial_names)
    for d, name, pw, wall in rows:
        print(f"{os.path.basename(os.path.normpath(d))}  {name}: modelled {pw:.0f} s, ran {wall:.0f} s, {(pw - wall) / wall:+.0%}")
    within = sum(1 for _, _, pw, wall in rows if abs(pw - wall) / wall <= 0.2)
    print(f"{len(rows)} shards, {within} within 20% ({within / len(rows):.0%}); mean absolute error "
          f"{sum(abs(pw - wall) / wall for _, _, pw, wall in rows) / len(rows):.1%}" if rows else "no shards to compare")
    cpu_rows = backtest_cpu(run_dirs, serial_names)
    if cpu_rows:
        print(f"CPU-weighted cut (runs that carry cpu-ms, loads scaled to each run's total ran seconds): {len(cpu_rows)} shards; "
              f"mean absolute error {sum(c for _, _, c, _ in cpu_rows) / len(cpu_rows):.1%} on CPU weights, "
              f"{sum(w for _, _, _, w in cpu_rows) / len(cpu_rows):.1%} on wall weights, same shards, same scaling")
    return 0


def main(argv):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if "--self-test" in argv:
        return self_test()
    if not argv or argv[0] not in ("pack", "reconcile", "backtest"):
        print(__doc__)
        return 2
    cmd, rest = argv[0], argv[1:]
    if cmd == "backtest":
        return run_backtest(_positional(rest), arg(rest, "--tests-dir", DEFAULT_TESTS_DIR))
    classes = read_classes(arg(rest, "--classes"))
    shards = int(arg(rest, "--shards"))
    out = arg(rest, "--out")
    classes_src = arg(rest, "--classes-source") or arg(rest, "--classes")
    shards_src = os.path.join(out, "shard-*.txt")
    if cmd == "reconcile":
        return run_reconcile(classes, read_shards(out, shards), classes_src, shards_src)
    timings = arg(rest, "--timings", many=True)
    weights, stale = drop_missing_classes(load_weights(timings), declared_class_names(), "the timing run")
    for line in stale:
        print(line)
    tests_dir = arg(rest, "--tests-dir", DEFAULT_TESTS_DIR)
    serial_names, unresolved = serial_collection_names(tests_dir)
    for u in unresolved:
        print(f"::warning title=Lite shard packer::could not resolve the serial collection name {u}; its classes are weighed as parallel")
    if not serial_names:
        print(f"::warning title=Lite shard packer::no DisableParallelization collection found under {tests_dir}; every class is weighed as parallel")
    serial = {c for c, col in load_collections(timings).items() if col in serial_names}
    if serial_names and not serial:
        print("::warning title=Lite shard packer::serial collections are declared in the sources but no timed class sits in one of them; every class is weighed as parallel")
    assignment, method = pack(classes, shards, weights, serial)
    write_shards(out, assignment)
    load = [sum(weights.get(c, 0.0) for c in s) for s in assignment]
    walls = predicted_walls(assignment, weights, serial)
    print(f"packed {len(set(classes))} classes into {shards} shards by {method}; "
          f"{len(weights)} classes timed; shard sizes {[len(s) for s in assignment]}; "
          f"timed seconds per shard {[round(x) for x in load]}; "
          f"{len(serial)} serial classes, per shard {[sum(1 for c in s if c in serial) for s in assignment]}; "
          f"predicted wall seconds per shard {[round(x) for x in walls]}")
    return run_reconcile(classes, read_shards(out, shards), classes_src, shards_src)


def self_test():
    checks = 0

    def ok(cond, msg):
        nonlocal checks
        checks += 1
        if not cond:
            print("SELF-TEST FAILED: " + msg)
            raise SystemExit(1)

    names = [f"Lite.Tests.C{i:03d}" for i in range(60)]
    # Heavily skewed like the real data: a few classes carry most of the time.
    skew = {n: (600.0 if i < 3 else 30.0 if i < 12 else 0.05) for i, n in enumerate(names)}

    for shards in (1, 2, 3, 4, 7):
        for w in (skew, {}, {n: 1.0 for n in names}):
            a, _ = pack(names, shards, w)
            ok(reconcile(names, a) == [], f"totality {shards} shards")
            ok(sorted(c for s in a for c in s) == sorted(names), "union equals input")
    a1, m1 = pack(names, 4, skew)
    a2, m2 = pack(list(reversed(names)), 4, skew)
    ok(a1 == a2 and m1 == m2 == "duration", "deterministic regardless of input order")
    load = [sum(skew[c] for c in s) for s in a1]
    ok(max(load) - min(load) <= 600.0, "skewed input spreads the three heavy classes")
    ok(len({next(c for c in s if skew[c] == 600.0) for s in a1 if any(skew[c] == 600.0 for c in s)}) == 3, "heavy classes on different shards")

    # A class with no timing history is assigned, not dropped.
    known = {n: skew[n] for n in names[:-2]}
    a, m = pack(names, 4, known)
    ok(m == "duration" and reconcile(names, a) == [], "unknown classes still assigned")
    ok(names[-1] in {c for s in a for c in s}, "the new class is in a shard")

    # Fewer timed classes than shards, the rest at 0 s (every test skipped): the MIN_WEIGHT floor spreads the
    # zero-time classes, so no shard goes empty. Without it the lowest-index empty shard took every one of them.
    many = [f"Lite.Tests.Z{i:03d}" for i in range(100)]
    a, m = pack(many, 4, {n: (900.0 if i < 2 else 0.0) for i, n in enumerate(many)})
    ok(m == "duration" and [len(s) for s in a] == [1, 1, 49, 49], "zero-time classes spread instead of emptying a shard")

    # Missing, empty and drifted timing data fall back to the hash and drop nothing.
    for w in ({}, {"Other.Gone": 5.0}, {n: 1.0 for n in names[:10]}):
        a, m = pack(names, 4, w)
        ok(m == "hash" and reconcile(names, a) == [], "fallback is the hash and total")
        ok(all(c in a[hash_shard(c, 4)] for c in names), "fallback matches the class-name hash cut")
    # All-zero timings (no `time` on any test, or every test skipped) carry no information: hash, not a cut that
    # piles every class onto shard 0.
    a, m = pack(names, 4, {n: 0.0 for n in names})
    ok(m == "hash" and reconcile(names, a) == [], "all-zero timings fall back to the hash")
    with tempfile.TemporaryDirectory() as d:
        with open(os.path.join(d, "bad.xml"), "w") as f:
            f.write("<assemblies><not closed")
        ok(load_weights([d]) == {}, "corrupt xml reads as no data")
        ok(load_weights([os.path.join(d, "missing")]) == {}, "missing dir reads as no data")
        with open(os.path.join(d, "good.xml"), "w") as f:
            f.write('<assemblies><assembly><collection><test type="A" time="1.5"/><test type="A" time="0.5"/>'
                    '<test type="B" time="x"/></collection></assembly></assemblies>')
        ok(load_weights([d]) == {"A": 2.0}, "sums per class, skips unparsable time")
    with tempfile.TemporaryDirectory() as d:
        with open(os.path.join(d, "t.xml"), "w") as f:
            f.write('<a><test type="A"/><test type="B" time="nan"/><test type="C" time="-1"/><test type="D" time="2"/>'
                    '<test type="E" time="inf"/></a>')
        ok(load_weights([d]) == {"D": 2.0}, "no time, NaN, infinite and negative times are not timings")

    # Serial-aware weighting (#5208). Three parallel classes of 1000 s and one of 300 s fix the loads; twelve serial
    # classes of 50 s then all land on the lightest shard under a plain sum cut, where each serial second costs a
    # whole wall second but a parallel one only 1/PARALLEL_CONCURRENCY.
    par = {"Lite.Tests.P0": 1000.0, "Lite.Tests.P1": 1000.0, "Lite.Tests.P2": 1000.0, "Lite.Tests.P3": 300.0}
    ser = {f"Lite.Tests.S{i:02d}": 50.0 for i in range(12)}
    fw = {**par, **ser}
    fc = sorted(fw)
    fs = frozenset(ser)
    plain, _ = pack(fc, 4, fw)
    aware, m = pack(fc, 4, fw, fs)
    ok(m == "duration" and reconcile(fc, aware) == [] and reconcile(fc, plain) == [], "serial fixture packs and reconciles")
    ok(max(sum(1 for c in s if c in fs) for s in plain) >= 10, "fixture: a plain sum cut piles the serial classes on one shard")
    ok(max(sum(1 for c in s if c in fs) for s in aware) <= 6, "serial classes spread: no shard takes more than half of them")
    pw = predicted_walls(plain, fw, fs)
    aw = predicted_walls(aware, fw, fs)
    ok(max(pw) / min(pw) > 1.25, "fixture: the plain sum cut predicts unbalanced walls")
    ok(max(aw) / min(aw) <= 1.25, "serial-aware cut predicts walls within 1.25x")
    ok(max(aw) < max(pw), "serial-aware cut lowers the slowest predicted shard")
    ok(pack(list(reversed(fc)), 4, fw, fs)[0] == aware, "serial-aware cut is deterministic regardless of input order")
    ok(class_weight(34.0, True) == 34.0 and abs(class_weight(34.0, False) - 34.0 / PARALLEL_CONCURRENCY) < 1e-9, "serial weighs full, parallel is divided")
    pw1 = predicted_walls([["Lite.Tests.P", "Lite.Tests.S"]], {"Lite.Tests.P": 356.0, "Lite.Tests.S": 10.0}, frozenset({"Lite.Tests.S"}))
    ok(abs(pw1[0] - (356.0 / PARALLEL_CONCURRENCY + 10.0)) < 1e-9, "wall = parallel seconds / concurrency + serial seconds")
    ok(3.4 < PARALLEL_CONCURRENCY < 3.8, "the concurrency stays inside the range the nine fitted runs support")

    # Collection names from the XML, and serial declarations read from sources (literal and Holder.Name forms).
    with tempfile.TemporaryDirectory() as d:
        with open(os.path.join(d, "t.xml"), "w") as f:
            f.write('<assemblies><assembly><collection name="Gate"><test type="A" time="1"/><test type="B" time="1"/></collection>'
                    '<collection name="Test collection for C (id: 1)"><test type="C" time="1"/></collection></assembly></assemblies>')
        ok(load_collections([d]) == {"A": "Gate", "B": "Gate", "C": "Test collection for C (id: 1)"}, "XML collection names per class")
    with tempfile.TemporaryDirectory() as d:
        with open(os.path.join(d, "x.cs"), "w", encoding="utf-8") as f:
            f.write('[CollectionDefinition("Lit", DisableParallelization = true)]\npublic class A {}\n'
                    '[CollectionDefinition(Holder.Name, DisableParallelization = true)]\npublic class B {}\n'
                    '[CollectionDefinition("Par")]\npublic class C {}\n'
                    '[CollectionDefinition("Off", DisableParallelization = false)]\npublic class D {}\n'
                    'public static class Holder\n{\n    public const string Name = "from-const";\n}\n'
                    '[CollectionDefinition(Missing.Name, DisableParallelization = true)]\npublic class E {}\n'
                    '[Xunit.CollectionDefinition(Name, DisableParallelization = true)]\npublic class F\n{\n    public const string Name = "bare-const";\n}\n')
        cnames, unresolved = serial_collection_names(d)
        ok(cnames == {"Lit", "from-const", "bare-const"} and unresolved == ["Missing.Name"],
           "serial collections: literal, Holder.Member and bare constant resolved, Xunit-qualified attribute read, parallel skipped, unknown reported")
    # The real test sources: every DisableParallelization definition must resolve to a name, or the packer would
    # silently weigh that collection as parallel.
    if os.path.isdir(DEFAULT_TESTS_DIR):
        cnames, unresolved = serial_collection_names(DEFAULT_TESTS_DIR)
        ok(unresolved == [], "every serial collection in Lite.Tests resolves to a name: " + ", ".join(unresolved))
        # The scan must find at least one serial collection; no collection name is hard-coded here, so renaming a
        # collection does not fail the shard-0 job (#5208).
        ok(len(cnames) > 0, "Lite.Tests declares at least one serial collection")

    # Back-test (#5208): run 2's shards are modelled from run 1's seconds. Shard A holds one parallel class (356 s)
    # and one serial class (10 s), so 356 / PARALLEL_CONCURRENCY + 10 against a 120 s wall.
    with tempfile.TemporaryDirectory() as d:
        def shard_xml(path, wall, tests):
            body = "".join(f'<collection name="{col}"><test type="{c}" time="{t}"/></collection>' for c, col, t in tests)
            with open(path, "w") as f:
                f.write(f'<assemblies><assembly time="{wall}">{body}</assembly></assemblies>')
        r1, r2 = os.path.join(d, "r1"), os.path.join(d, "r2")
        os.makedirs(r1)
        os.makedirs(r2)
        shard_xml(os.path.join(r1, "s0.xml"), 99, [("A", "Par", 356.0), ("S", "Ser", 10.0)])
        shard_xml(os.path.join(r1, "s1.xml"), 99, [("B", "Par", 178.0)])
        shard_xml(os.path.join(r2, "s0.xml"), 120.0, [("A", "Par", 1.0), ("S", "Ser", 1.0)])
        shard_xml(os.path.join(r2, "s1.xml"), 40.0, [("B", "Par", 1.0)])
        with open(os.path.join(r2, "broken.xml"), "w") as f:
            f.write("<assemblies><not closed")
        rows = backtest([r1, r2], {"Ser"})
        ok(len(rows) == 2, "back-test skips an unreadable shard file and models one row per shard")
        ok(abs(rows[0][2] - (356.0 / PARALLEL_CONCURRENCY + 10.0)) < 1e-9 and rows[0][3] == 120.0, "back-test models a shard from the previous run's seconds")
        ok(abs(rows[1][2] - 178.0 / PARALLEL_CONCURRENCY) < 1e-9 and rows[1][3] == 40.0, "back-test: the second shard uses its parallel seconds only")
        ok(backtest([r1], {"Ser"}) == [], "back-test of a single run has nothing to compare")
        ok(run_backtest([r1], DEFAULT_TESTS_DIR) == 2, "back-test with one directory is a usage error")

    # CPU back-test (#5208): the previous run's cpu-ms attachments weight a CPU cut; the wall model is scored beside it.
    with tempfile.TemporaryDirectory() as d:
        def cpu_xml(path, wall, tests):
            body = "".join(f'<test type="{c}" time="{t}"><attachments><attachment name="cpu-ms">{ms}</attachment></attachments></test>'
                           for c, t, ms in tests)
            with open(path, "w") as f:
                f.write(f'<assemblies><assembly time="{wall}">{body}</assembly></assemblies>')
        p1, p2, p0 = (os.path.join(d, n) for n in ("p1", "p2", "p0"))
        for x in (p0, p1, p2):
            os.makedirs(x)
        cpu_xml(os.path.join(p1, "s0.xml"), 99, [("A", 30.0, 3000), ("B", 30.0, 1000)])
        cpu_xml(os.path.join(p1, "s1.xml"), 99, [("C", 30.0, 1000)])
        cpu_xml(os.path.join(p2, "s0.xml"), 80.0, [("A", 1.0, 1), ("B", 1.0, 1)])
        cpu_xml(os.path.join(p2, "s1.xml"), 20.0, [("C", 1.0, 1)])
        ok(load_cpu_weights([p1]) == {"A": 3.0, "B": 1.0, "C": 1.0}, "cpu weights are seconds per class")
        crows = backtest_cpu([p1, p2], set())
        ok(len(crows) == 2 and all(c < 1e-9 for _, _, c, _ in crows), "CPU weights 4:1 predict the 80:20 split exactly")
        ok(all(w > 0.1 for _, _, _, w in crows), "the wall model (2:1) misses the same split")
        with open(os.path.join(p0, "s0.xml"), "w") as f:
            f.write('<assemblies><assembly time="50"><test type="A" time="1"/><test type="C" time="1"><attachments>'
                    '<attachment name="cpu-ms">junk</attachment></attachments></test></assembly></assemblies>')
        ok(load_cpu_weights([p0]) == {} and backtest_cpu([p0, p2], set()) == [], "runs without usable cpu-ms back-test nothing")

    # The guard must FAIL when a class is withheld, duplicated or invented. `names` is the 60-class list from the top
    # of the self-test; the checks below must run on it, not on collection names (#5208 review F1).
    ok(len(names) == 60, "self-test class list intact")
    a, _ = pack(names, 4, skew)
    withheld = [list(s) for s in a]
    gone = withheld[2].pop()
    p = reconcile(names, withheld)
    ok(len(p) == 1 and gone in p[0] and "NO shard" in p[0], "withheld class is reported by name")
    with tempfile.TemporaryDirectory() as d, open(os.path.join(d, "c.txt"), "w") as f:
        f.write("\n".join(names) + "\n")
        f.flush()
        write_shards(d, withheld)
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = run_reconcile(read_classes(f.name), read_shards(d, 4), "listing 2 (re-listed)", "the cut's shard files", annotate=False)
        shown = buf.getvalue()
        ok(rc == 1, "reconcile exits 1 when a class is withheld")
        ok("##[error]" not in shown and "::error" not in shown, "the self-test's deliberate failure raises no error annotation")
        ok("listing 2 (re-listed)" in shown and "the cut's shard files" in shown and gone in shown, "a disagreement names both sides and the class")
        print("--- the expected failure, printed plain (a class was deliberately withheld) ---")
        print(shown.rstrip())
        print("--- end expected failure ---")
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            run_reconcile(read_classes(f.name), read_shards(d, 4))
        ok("::error title=Lite shard reconciliation failed::" in buf.getvalue(), "the real run still raises the error annotation")
        write_shards(d, a)
        ok(run_reconcile(read_classes(f.name), read_shards(d, 4)) == 0, "reconcile passes on the real pack")
    dup = [list(s) for s in a]
    dup[0].append(dup[1][0])
    ok(any("more than one" in x for x in reconcile(names, dup)), "duplicate detected")
    inv = [list(s) for s in a]
    inv[0].append("Invented.Class")
    ok(any("not in the discovered" in x for x in reconcile(names, inv)), "invented class detected")
    ok(reconcile([], [[], []]) != [], "empty discovered set fails")

    # A weight for a class the sources no longer declare is left out with one warning line; a nested or generic
    # class is matched by its own name, and with nothing declared to compare against nothing is dropped.
    kept, warned = drop_missing_classes({"Lite.Tests.Kept": 1.0, "Lite.Tests.Outer+Inner": 2.0, "Lite.Tests.Box`1": 3.0,
                                         "Lite.Tests.Gone": 4.0}, {"Kept", "Inner", "Box"}, "the table")
    ok(sorted(kept) == ["Lite.Tests.Box`1", "Lite.Tests.Kept", "Lite.Tests.Outer+Inner"], "only the missing class is dropped")
    ok(len(warned) == 1 and "Lite.Tests.Gone" in warned[0] and warned[0].startswith("::warning "), "one warning line names it")
    ok(drop_missing_classes({"Lite.Tests.Gone": 4.0}, set(), "the table") == ({"Lite.Tests.Gone": 4.0}, []),
       "no declarations: nothing dropped")
    with tempfile.TemporaryDirectory() as d:
        os.makedirs(os.path.join(d, "Sub"))
        os.makedirs(os.path.join(d, "obj"))
        with open(os.path.join(d, "Sub", "A.cs"), "w", encoding="utf-8") as f:
            f.write("public sealed class ATests { private sealed record Row(int X); }\ninternal struct Pair { }\n")
        with open(os.path.join(d, "obj", "G.cs"), "w", encoding="utf-8") as f:
            f.write("public class GeneratedTests { }\n")
        ok(declared_class_names([d, os.path.join(d, "missing")]) == {"ATests", "Row", "Pair"},
           "the source scan reads class, record and struct declarations and skips obj")

    print(f"self-test: {checks} assertions passed")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except OSError as e:
        # #10667: a source the scan cannot read is named on one line, not left to a traceback.
        print(f"lite-shard-pack: cannot read {e.filename}: {e.strerror or e}", file=sys.stderr)
        sys.exit(1)
