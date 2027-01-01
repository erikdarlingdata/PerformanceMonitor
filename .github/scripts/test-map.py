#!/usr/bin/env python3
"""The test-class map producer (#5459 change 4, slice 3).  Standard library only.

nightly.yml's `test-map-shard` jobs run the whole Darling.Tests and Lite.Tests suites under AltCover, a few
shards each, and its `test-map` job joins the shards into `test-map.json.gz`, the file ci-select.py's
`map_select()` reads (schema 1, documented there).  Three subcommands:

  cut           Cut a runner class listing (`-list classes/json`) into shards by class-name hash, exactly as
                build.yml's Darling PostgreSQL shards do (SHA-256 of the UTF-8 name, first four bytes as a
                little-endian uint32, modulo the shard count), then into command-line-sized chunks.  Writes
                `listed.txt` (this shard's classes) and `chunk-<n>.txt` (one class per line).
  shard-report  Turn one shard's AltCover OpenCover reports (one per chunk) and xunit reports into
                `shard.json`: per class the repo files its tests visited, its test seconds, its test and skip
                counts.  Reports are unioned, so a retry or a second chunk adds, never replaces.
  build         Join every shard's `shard.json` with what the test sources say and write the map:
                  classes:{suite:{Class:{own, files, seconds}}}   suite `darling` or `lite`, simple class name
                  text_patterns:{Class:[globs] or "tree"}
                `files` holds what coverage saw plus the type-name rule (a type named in the test source maps
                to the file that declares it, unless more than --max-ident-files files declare that name).
                `text_patterns` holds the path and tool-name literals of the test source, and "tree" for a class
                that walks the whole checkout as text.  Coverage cannot see a class that only reads text, a
                const, or a reflected description; these rules are what keeps such a class from being a hole.

Nothing here talks to a server, and nothing here fails a build: the workflow treats every error as "no map".
"""

from __future__ import annotations

import argparse
import fnmatch
import glob
import gzip
import hashlib
import importlib.util
import json
import os
import posixpath
import re
import struct
import subprocess
import sys
import xml.etree.ElementTree as ET
from datetime import datetime, timezone

SCHEMA = 1
HERE = os.path.dirname(os.path.abspath(__file__))
SUITE_DIRS = {"darling": "Darling/Darling.Tests", "lite": "Lite.Tests"}
SUITE_BY_NAME = {"Darling.Tests": "darling", "Lite.Tests": "lite", "darling": "darling", "lite": "lite"}
CLASS_DECL = re.compile(r"^[ \t]*(?:(?:public|internal|private|protected|sealed|static|abstract|partial|unsafe)\s+)*class\s+(\w+)",
                        re.M)
TYPE_DECL = re.compile(r"\b(?:class|struct|enum|record|interface)\s+([A-Z]\w*)")
GUARD_MARKER = re.compile(r"Trait\(\s*\"Stage\"\s*,\s*\"Guard\"\s*\)")
TEXT_READ = re.compile(r"File\.ReadAll|RepoRoot|ReadAllText|ReadLines\(|ReadRepoFile|RepoFile")
STRING = r'"(?:[^"\\\n]|\\.)*"'
LITERAL = re.compile(STRING)
RUN = re.compile(STRING + r"(?:\s*,\s*" + STRING + r")+")
PATHLIKE = re.compile(r"^[\w.\-*]+(?:/[\w.\-*]+)*/?$")
TOOL_NAME = re.compile(r"^[a-z][a-z0-9]*(?:_[a-z0-9]+)+$")
IDENT = re.compile(r"\b[A-Z][A-Za-z0-9_]{2,}\b")
FILE_EXT = {"cs", "js", "css", "xaml", "sql", "ps1", "yml", "yaml", "json", "html", "csproj", "props", "targets",
            "md", "xml", "sh", "py", "jsonl", "psm1", "psd1", "txt", "config", "svg", "resx", "mjs", "conf", "ini", "cmd", "bat"}
MAX_BASENAME_MATCHES = 25
MAX_TOOL_FILES = 6
MEMBER_REF = re.compile(r"\b([A-Z][A-Za-z0-9_]{2,})\.([A-Z][A-Za-z0-9_]{2,})\b")
REFERENCE = re.compile(r"\b([A-Z][A-Za-z0-9_]{2,})\b(?=(?:\.([A-Z][A-Za-z0-9_]{2,})\b)?)")  # a name, and the member after it
MAX_MEMBER_FILES = 5 # `Type.Member` of a partial type: the files that declare the member, when there are this few
MAX_NAMED_PARTIALS = 12
COLLECTION_ATTR = re.compile(r'\[\s*Collection\(\s*"([^"]+)"')
# A C# comment, matched in reading order so a `//` line holding `/*` is one line comment. String and char literals match first and
# are kept, because a `"/*"` in a string would otherwise open a comment that swallows the rest of the file (#10401: that hid the
# [Collection] of ViewerRecommendationsLivePostgresTests, 37000 characters later).
COMMENT_OR_LITERAL = re.compile(r'@"(?:[^"]|"")*"|"(?:[^"\\\n]|\\.)*"|\'(?:[^\'\\\n]|\\.)\'|/\*.*?\*/|//[^\n]*', re.S)
# A xunit collection shares one fixture (the live-store tests share the store's schema setup). The fixture's set-up
# runs once and a coverage run credits it to the one test that happened to start it, so most members never "visit"
# the files it ran. A file that more than this share of a collection's classes visited was therefore run by the
# fixture, and every member depends on it (#5459: a PgMigrations.cs change broke 389 classes, 8 of them unmapped).
COLLECTION_SHARE = 0.5
COLLECTION_MIN_MEMBERS = 5
# The Darling store's setup (#10401). The spread above made a change to a store setup file select most of the suite: the
# files the shared store fixture ran, and the ones every live class reaches through its own clone of the migrated store,
# became an edge for every member, though almost none of them test them. For the `live-postgres` collection the builder
# now treats such a file as plumbing: a class keeps a plumbing file only when its test source names the file's types or
# members (the type-name and `Type.Member` rules, which is what "this class's own tests call setup code" looks like in
# source). Every other member loses the edge, and BOOTSTRAP_CLASSES take every plumbing file in their place. A class
# outside the collection (an own-store class, which migrates its own database) keeps what coverage saw: it calls the
# setup for itself, and a replay that dropped those edges too missed a failing class (DarlingStoreMeasureReadinessLiveTests).
#   PLUMBING_SHARE: a file more than this share of the collection's classes reached by coverage is plumbing. The
#     fixture's own files (PgMigrations.cs, the connection and TLS helpers) are over 0.5, and the rest of what setup
#     reaches (TimescaleSupport.cs, its partials, the whole collector catalog) is over 0.2.
PLUMBING_SHARE = 0.2
#   PLUMBING_REF_SHARE: part 2. Naming a plumbing file's type kept the edge, and most live classes name one for set-up:
#     875 of 1041 call `PgMigrations.MigrateAsync` (a no-op on the clone of the migrated template, #7097), 417 call
#     `CollectionIdGenerator.Next`, 269 `ServerIdHelper.GetDeterministicHashCode`, and 1028 carry a `[Fact]` that is also
#     the analysis model `Fact`, 796 have `VALUES` in a SQL string that is also a type of PgIoStatsCollector.cs. A reference
#     (`Type` or `Type.Member`) that more than this share of the collection's classes make is therefore shared set-up or a name
#     that collides with a type, and a class keeps a plumbing file only through a reference fewer classes make
#     (`PgMigrations.Scripts`, 77 classes, is a ladder test). On the nightly 47150481127 shards these five are the only
#     references over 0.2 that reach a plumbing file, the next is 0.19, so any share from 0.2 to 0.25 selects the same edges.
PLUMBING_REF_SHARE = 0.2
PLUMBING_COLLECTIONS = ("live-postgres",)
# What proves a fresh store builds and migrates: the template build and the empty-store ladder, the climb from a released
# build's store, the catalog-name check that failed 531 classes behind the fixture, the fixture's own test, and the live
# Timescale setup. A change
# that breaks the store setup for every live class breaks these first, so the pull request fails on its own run (#5459:
# a PgMigrations.cs change broke 389 classes, 8 of them without a map edge). Keep this list small and fixed. build_map
# fails when one of them is not in the Darling map (renamed, a Guard class, never ran) and the rule drops an edge: a
# missing bootstrap class would leave nothing to run for a setup change.
BOOTSTRAP_CLASSES = ("CollectorTableCatalogShadowTests", "MigrationUpgradeLadderLiveTests",
                     "ScratchPostgresTemplateLiveTests", "TimescaleSupportTests")
PLUMBING_SUITES = ("darling",)
# Classes that keep a wide Darling text pattern (#5876). Before the fix every class of a test file that spelled
# `ReadRepoFile("Darling", ...)` got `Darling/**`: 685 classes, so a one-file test change selected about 650 of them.
# These classes failed on pull requests whose change the narrower map did not select (`ci-select.py --replay --map`
# on the failure corpus shows the misses), most often live-store collisions with a sibling test file, so they keep a
# wider pattern until a replay shows they can lose it.
#   KEEP_DARLING_PRODUCT: every product project under `Darling/` (the product files a change touched).
#   KEEP_DARLING_TREE: all of `Darling/`, test project included (the failing change was a sibling test file).
KEEP_DARLING_PRODUCT = frozenset({
    "AlertReadFailureSurfaceTests", "AvailabilityGroupsTabRefreshTests", "DarlingDeployRollbackRetentionTests",
    "PgTargetAnomalyTests", "PgTargetQueriesTests", "PgTargetWaitTests", "QueryStoreTopDailyRungTests",
    "RetiredBaselineAggregateLiveTests", "ViewerEventDataStartTests",
})
KEEP_DARLING_TREE = frozenset({
    "DailySummaryNotCarriedLiveTests", "DarlingMissingCredentialMessageTests", "IntervalHonestHourlyRollupLiveTests",
    "MaterializationHoleRepairTests", "McpZeroIsAMeasurementTests", "PgTargetBlockingTests", "PgTargetSessionsTests",
    "PgTargetTempTests",
})
# Static strings (#14544). A field initializer runs once per process, so coverage credits it to the first class that touches the type.
# Every class seen in the file gets the files its static strings are built from, unless more classes than this were seen in it: the
# store's migration list is visited by nearly every live class, and its edges would select most of the suite.
MAX_STATIC_TEXT_CLASSES = 300
STATIC_STRING = re.compile(r"\bstatic\s+(?:readonly\s+)?string\??\s+\w+\s*(?:\{\s*get;\s*\}\s*)?=(?![>=])")
# A string member an initializer can use by its bare name: a method, a property or a field, up to its parameters, body or value.
STRING_MEMBER = re.compile(r"\b(?:static(?:\s+readonly)?|const)\s+string\??\s+(\w+)\s*(?:\{\s*get;\s*\}\s*)?(?=\(|\{|=(?!=))")
TYPE_USE = re.compile(r"\b([A-Z]\w*)(?=\s*\.\s*[A-Z])")
NAME_USE = re.compile(r"(?<![\w.])(?:(\w+)\s*\.\s*)?([A-Za-z_]\w*)")  # a name, and the type before it
CODE_STOP = re.compile(r"""//[^\n]*|/\*.*?(?:\*/|\Z)|'(?:[^'\\\n]|\\.[^'\n]*)'|[$@]*"+|[{}]""", re.S)
ESCAPED_STOP = re.compile(r'\\.|"|\n|\{+', re.S)  # in a "..." string
VERBATIM_STOP = re.compile(r'"+|\{+')  # in a @"..." or raw string
BRACKET = re.compile(r"[(){}\[\];]")
BRACE = re.compile(r"[{}]")
BODY_START = re.compile(r"[{;]")
BLOCK_BODY = re.compile(r"\s*\{")
MAX_OVERFLOW_FILES = 60  # a class that would be a hole may take the files of a type declared in more files than the cap
# A repo path written in a comment or doc cref (`Lite/Analysis/AnomalyDetector.cs:120`): the author names the file the
# class pins, so a change to it selects the class (#5459 slice 4, the Darling/Lite twin pairs).
COMMENT_PATH = re.compile(r"(?<![\w./\-])((?:[\w.\-]+/)+[\w\-]+\.[A-Za-z][A-Za-z0-9]{0,7})\b")
TEST_DIR = re.compile(r"(^|/)[\w.]*Tests?/")
# A WPF resource address: `pack://application:,,,/<assembly>;component/<path>`, the scheme optional.
PACK_URI = re.compile(r"([\w.]+);component/([^\"\s<]*)")
# A repo path with a part put together at run time: `$"Lite/Themes/{name}Theme.xaml"`.
BUILT_PATH = re.compile(r'\$"([\w.\-]+/[^"\s]*\{[^"\s]*\.(\w+))"')
MARKUP_SOURCE = re.compile(r'\bSource\s*=\s*"([^"]+\.xaml)"')
TEST_METHOD = re.compile(r"\[\s*(?:\w*Fact|\w*Theory)\b")
SKIP_DIRS = ("bin/", "obj/", "node_modules/")


def norm(path: str) -> str:
    return path.replace("\\", "/")


def _probe():
    sys.dont_write_bytecode = True  # the checkout is not a place for a __pycache__
    spec = importlib.util.spec_from_file_location("altcover_probe", os.path.join(HERE, "altcover-probe.py"))
    mod = importlib.util.module_from_spec(spec)
    sys.modules.setdefault("altcover_probe", mod)
    spec.loader.exec_module(mod)
    return mod


def simple_name(full: str) -> str:
    return re.split(r"[.+/]", full)[-1]


def read_listing(path: str) -> list[str]:
    with open(path, encoding="utf-8-sig") as handle:
        text = handle.read()
    return json.loads(text[text.index("["):text.rindex("]") + 1])


# ---------------------------------------------------------------------------------------------------------
# cut
# ---------------------------------------------------------------------------------------------------------

def shard_of(name: str, total: int) -> int:
    """build.yml's cut: BitConverter.ToUInt32 of the first four SHA-256 bytes is little-endian."""
    return struct.unpack("<I", hashlib.sha256(name.encode("utf-8")).digest()[:4])[0] % total


def chunk_names(names: list[str], budget: int) -> list[list[str]]:
    chunks: list[list[str]] = []
    current: list[str] = []
    length = 0
    for name in names:
        cost = len("-class") + 1 + len(name) + 1
        if current and length + cost > budget:
            chunks.append(current)
            current, length = [], 0
        current.append(name)
        length += cost
    if current:
        chunks.append(current)
    return chunks


def cmd_cut(args) -> int:
    classes = read_listing(args.list)
    if not classes:
        print("the class listing returned no classes", file=sys.stderr)
        return 1
    mine = [c for c in classes if shard_of(c, args.shards) == args.shard]
    if not mine:
        print("shard %d selected zero of %d classes" % (args.shard, len(classes)), file=sys.stderr)
        return 1
    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, "listed.txt"), "w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(mine) + "\n")
    chunks = chunk_names(mine, args.budget)
    for number, chunk in enumerate(chunks, 1):
        with open(os.path.join(args.out, "chunk-%d.txt" % number), "w", encoding="utf-8", newline="\n") as handle:
            handle.write("\n".join(chunk) + "\n")
    print("shard %d of %d: %d of %d classes in %d chunk(s)" % (args.shard, args.shards, len(mine), len(classes), len(chunks)))
    return 0


# ---------------------------------------------------------------------------------------------------------
# shard-report
# ---------------------------------------------------------------------------------------------------------

def xunit_stats(paths: list[str]) -> dict[str, list[float]]:
    """{class: [seconds, tests, skipped, failed]} summed over the reports."""
    out: dict[str, list[float]] = {}
    for path in paths:
        if not os.path.exists(path):
            continue
        for _, el in ET.iterparse(path, events=("end",)):
            if el.tag != "test":
                continue
            row = out.setdefault((el.get("type") or "").replace("/", "+"), [0.0, 0, 0, 0])
            try:
                row[0] += float(el.get("time") or 0)
            except ValueError:
                pass
            row[1] += 1
            result = (el.get("result") or "").lower()
            row[2] += result == "skip"
            row[3] += result == "fail"
            el.clear()
    return out


def cmd_shard_report(args) -> int:
    probe = _probe()
    listed = [ln.strip() for ln in open(args.listed, encoding="utf-8") if ln.strip()]
    wanted = {c.replace("/", "+") for c in listed}
    ctx: dict[str, set[str]] = {}
    for report in args.report:
        if not os.path.exists(report):
            print("missing report " + report, file=sys.stderr)
            continue
        files, _stats, _totals, _prefix = probe.parse_report(report, args.root)
        for cls, found in files.items():
            ctx.setdefault(cls, set()).update(found)
    stats = xunit_stats(args.xml)
    classes = {}
    for cls in sorted(wanted):
        row = stats.get(cls, [0.0, 0, 0, 0])
        classes[cls] = {"files": sorted(ctx.get(cls, ())), "seconds": round(row[0], 3), "tests": int(row[1]),
                        "skipped": int(row[2]), "failed": int(row[3]), "seen": cls in ctx}
    out = {"suite": SUITE_BY_NAME.get(args.suite, args.suite), "shard": args.shard, "tests_exit": args.tests_exit,
           "listed": sorted(wanted), "classes": classes}
    with open(args.out, "w", encoding="utf-8", newline="\n") as handle:
        json.dump(out, handle, separators=(",", ":"))
    seen = sum(1 for c in classes.values() if c["seen"])
    print("%s shard %s: %d classes listed, %d with a test context, %d with files" % (
        out["suite"], args.shard, len(classes), seen, sum(1 for c in classes.values() if c["files"])))
    return 0


# ---------------------------------------------------------------------------------------------------------
# build
# ---------------------------------------------------------------------------------------------------------

def tracked_files(root: str, listing: str | None) -> list[str]:
    if listing:
        with open(listing, encoding="utf-8") as handle:
            return sorted({norm(ln.strip()) for ln in handle if ln.strip()})
    out = subprocess.run(["git", "-C", root, "ls-files", "-z"], capture_output=True, check=True).stdout.decode("utf-8")
    return sorted({norm(p) for p in out.split("\0") if p})


def read_text(root: str, rel: str) -> str:
    try:
        with open(os.path.join(root, rel), encoding="utf-8-sig", errors="replace") as handle:
            return handle.read()
    except OSError:
        return ""


def unescape(literal: str) -> str:
    return literal[1:-1].replace("\\\\", "/").replace('\\"', '"')


def _glob_hits(pattern: str, tracked: list[str]) -> list[str]:
    return [f for f in tracked if fnmatch.fnmatchcase(f, pattern) or fnmatch.fnmatchcase(f, "*/" + pattern)]


class Repo:
    """What the checkout holds: tracked paths, type declarations and tool-name literals."""

    def __init__(self, root: str, tracked: list[str]):
        self.root = root
        self.tracked = [f for f in tracked if not f.startswith(SKIP_DIRS) and "/obj/" not in f and "/bin/" not in f]
        self.tracked_set = set(self.tracked)
        self.top_dirs = {f.split("/", 1)[0] for f in self.tracked if "/" in f}
        self.dirs: set[str] = set()  # every directory that holds a tracked file, as a path from the root
        for f in self.tracked:
            parts = f.split("/")[:-1]
            for i in range(1, len(parts) + 1):
                self.dirs.add("/".join(parts[:i]))
        self.memo: dict[tuple[str, bool], list[str]] = {}
        self.partials: dict[str, list[str]] = {}  # `Dir/Foo.cs` -> the `Dir/Foo.<Area>.cs` files beside it
        for f in self.tracked:
            stem = f.rsplit("/", 1)[-1][:-3] if f.endswith(".cs") else ""
            if "." in stem:
                main = f.rsplit("/", 1)[0] + "/" + stem.split(".", 1)[0] + ".cs" if "/" in f else stem.split(".", 1)[0] + ".cs"
                if main in self.tracked_set:
                    self.partials.setdefault(main, []).append(f)
        # #7027: a page module split into a folder of the same name (`pages/server-tabs.js` and `pages/server-tabs/*.js`)
        # reads joined through RepoFile.ReadRepoFile, so the folder's files select what the main file selects.
        # Any `<dir>/<name>/x.js` with a tracked `<dir>/<name>.js` beside it counts, by name, so a later split needs no list here;
        # a folder of a module RepoFile does not join (pages/finops/) selects a few more classes, which is safe.
        for f in self.tracked:
            if f.endswith(".js") and f.count("/") >= 2:
                folder_path = f.rsplit("/", 1)[0]
                if folder_path + ".js" in self.tracked_set:
                    self.partials.setdefault(folder_path + ".js", []).append(f)
        self.by_basename: dict[str, list[str]] = {}
        for f in self.tracked:
            self.by_basename.setdefault(f.rsplit("/", 1)[-1], []).append(f)
        self.types: dict[str, set[str]] = {}
        self.tools: dict[str, set[str]] = {}
        self.cs_words: dict[str, frozenset[str]] = {}  # the identifiers of each .cs file, for the `Type.Member` rule
        for f in self.tracked:
            if not f.endswith(".cs"):
                continue
            text = read_text(root, f)
            self.cs_words[f] = frozenset(re.findall(r"\w+", text))
            for name in TYPE_DECL.findall(text):
                self.types.setdefault(name, set()).add(f)
            if not TEST_DIR.search(f):
                for lit in LITERAL.findall(text):
                    inner = lit[1:-1]
                    if len(inner) >= 6 and TOOL_NAME.match(inner):
                        self.tools.setdefault(inner, set()).add(f)

    def tree_patterns(self, top: str) -> list[str]:
        """A source that names a top-level directory and reads text may read anything under it. A directory that holds
        a test project (`Darling/` holds `Darling/Darling.Tests`) gives one pattern per product child, so that the
        pattern does not select the class for every change to a test file (#5876); any other directory is `top/**`."""
        kids = sorted(d for d in self.dirs if d.startswith(top + "/") and d.count("/") == 1)
        product = [d for d in kids if not TEST_DIR.search(d + "/")]
        if not product or len(product) == len(kids):
            return [top + "/**"]
        return [d + "/**" for d in product]

    def resolve(self, candidate: str, reads_text: bool) -> list[str]:
        """Patterns for a path-like literal of a test source; empty when it names nothing in the checkout."""
        key = (candidate, reads_text)
        if key not in self.memo:
            hits = self._resolve(candidate, reads_text)
            # A test that reads `Foo.cs` reads its `Foo.<Area>.cs` partial files too (#7025: RepoFile.ReadRepoFile joins
            # them), so a change to a partial selects the same classes a change to `Foo.cs` does.
            more = [p for h in hits for p in self.partials.get(h, ())]
            self.memo[key] = list(dict.fromkeys(hits + more))
        return self.memo[key]

    def _resolve(self, candidate: str, reads_text: bool) -> list[str]:
        c = candidate.strip("/")
        if not c or c in (".", "..") or not PATHLIKE.match(candidate):
            return []
        if "*" in c:
            return [c] if _glob_hits(c, self.tracked) else []
        if c in self.tracked_set:
            return [c]
        suffix = [f for f in self.by_basename.get(c.rsplit("/", 1)[-1], []) if f.endswith("/" + c)]
        if suffix:
            return suffix[:MAX_BASENAME_MATCHES] if len(suffix) <= MAX_BASENAME_MATCHES else []
        if "/" not in c:
            if c.rsplit(".", 1)[-1] in FILE_EXT and "." in c:
                hits = self.by_basename.get(c, [])
                return hits if 0 < len(hits) <= MAX_BASENAME_MATCHES else []
            return self.tree_patterns(c) if reads_text and c in self.top_dirs else []
        return [c + "/**"] if c in self.dirs else []


def analyze_source(text: str, repo: Repo, own_file: str, own_types: set[str]) -> dict:
    """What one test source file says about the files it depends on."""
    reads = bool(TEXT_READ.search(text))
    literals = [unescape(m) for m in LITERAL.findall(text)]
    candidates = list(literals)
    candidates += [m for m in COMMENT_PATH.findall(text) if m.rsplit(".", 1)[-1] in FILE_EXT]
    run_use: dict[str, int] = {}  # a bare directory name -> how many times a run that resolves to files already names it
    for run in RUN.findall(text):
        parts = [unescape(x) for x in LITERAL.findall(run)]
        if all(PATHLIKE.match(p) for p in parts):
            joined = "/".join(p.strip("/") for p in parts)
            candidates.append(joined)
            if repo.resolve(joined, reads):
                for p in parts:
                    run_use[p] = run_use.get(p, 0) + 1
    patterns: dict[str, None] = {}
    bare_glob = False
    for cand in dict.fromkeys(candidates):
        cand = cand.replace("\\", "/")
        if "*" in cand and "/" not in cand.strip("/") and PATHLIKE.match(cand):
            bare_glob = True  # `*.cs`, `*`: a search pattern that names no place, so it cannot narrow a tree walk
            continue
        # `ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "Mcp", "X.cs")` names the file through the run;
        # its first segment alone is not a read of the whole `Darling/` tree (#5876). A bare name that is used on its
        # own anywhere else in the source (`Path.Combine(root, "Darling")`) still resolves to its tree.
        if "/" not in cand.strip("/") and run_use.get(cand, 0) and run_use[cand] >= literals.count(cand):
            continue
        for pat in repo.resolve(cand, reads):
            if pat != own_file:
                patterns[pat] = None
    tools = 0
    for lit in dict.fromkeys(literals):
        if len(lit) >= 6 and TOOL_NAME.match(lit):
            hits = repo.tools.get(lit, set())
            if 0 < len(hits) <= MAX_TOOL_FILES:
                for f in sorted(hits):
                    patterns[f] = None
                    tools += 1
    walks = reads and "AllDirectories" in text
    built = [p for p in built_path_patterns(text, repo) if p != own_file]
    return {"patterns": list(dict.fromkeys(list(patterns) + pack_patterns(text, repo) + built)), "reads_text": reads,
            "walks_tree": walks, "tool_hits": tools,
            # A class that walks directories as text and names no place to walk, or only a bare wildcard, reads the tree.
            "tree": walks and (bare_glob or not patterns)}


def pack_patterns(text: str, repo: Repo) -> list[str]:
    """The markup files a source loads by WPF resource address. Coverage never sees a .xaml file, so this is the only edge
    from a theme to the tests that draw with it. An interpolated part (`Themes/{name}Theme.xaml`) becomes a wildcard."""
    found: dict[str, None] = {}
    for assembly, path in PACK_URI.findall(text):
        path = re.sub(r"\{[^{}]*\}", "*", path)
        if "{" in path:  # an expression that holds a quote ends the match early: keep the folder
            path = path[:path.index("{")].rsplit("/", 1)[0]
        for project in repo.by_basename.get(assembly + ".csproj", []):
            folder = project.rsplit("/", 1)[0] + "/" if "/" in project else ""
            for pat in repo.resolve(folder + path, False):
                found[pat] = None
    return list(found)


def helper_packs(root: str, repo: Repo, test_dir: str, product: dict[str, list[str]], max_files: int) -> dict[str, list[str]]:
    """Source file -> the markup it loads for a class that names it: the product files of `product` (a property that hands
    out the address, `ThemeManager.SharedStylesUri`) and the suite's shared helpers, which pass on what those give them."""
    out = dict(product)
    for f in repo.tracked:
        if f.startswith(test_dir + "/") and f.endswith(".cs"):
            text = read_text(root, f)
            if TEST_METHOD.search(text):
                continue
            pats = pack_patterns(text, repo)
            for named in sorted(type_files(text, repo, f, set(TYPE_DECL.findall(text)), max_files)):
                pats += product.get(named, [])
            if pats:
                out[f] = list(dict.fromkeys(pats))
    return out


def markup_links(root: str, repo: Repo) -> dict[str, set[str]]:
    """Markup file -> every markup file it merges, directly or through another (`<ResourceDictionary Source="..."/>`)."""
    direct: dict[str, set[str]] = {}
    for f in repo.tracked:
        if not f.endswith(".xaml"):
            continue
        for source in MARKUP_SOURCE.findall(read_text(root, f)):
            hits = pack_patterns(source, repo) if ";component/" in source else [posixpath.normpath(posixpath.join(posixpath.dirname(f), source))]
            direct.setdefault(f, set()).update(h for h in hits if h in repo.tracked_set and h != f)
    out: dict[str, set[str]] = {}
    for f in direct:
        seen: set[str] = set()
        todo = [f]
        while todo:
            for nxt in direct.get(todo.pop(), ()):
                if nxt not in seen:
                    seen.add(nxt)
                    todo.append(nxt)
        out[f] = seen
    return out


def built_path_patterns(text: str, repo: Repo) -> list[str]:
    """The repo files a source names by a path with an interpolated part, as a wildcard under a named top folder."""
    found: dict[str, None] = {}
    for path, ext in BUILT_PATH.findall(text):
        path = re.sub(r"\{[^{}]*\}", "*", path)
        if "{" not in path and ext in FILE_EXT and path.split("/", 1)[0] in repo.top_dirs:
            for pat in repo.resolve(path, False):
                found[pat] = None
    return list(found)


def type_name_files(name: str, repo: Repo, own_file: str, max_files: int) -> set[str]:
    """The files one type name maps to, by the type-name rule."""
    files = repo.types.get(name)
    if files and len(files) <= max_files:
        return set(files)
    if files:
        # A partial type declared in many files: the files named after it (`Foo.cs`, `Foo.Plans.cs`) are the ones
        # a test that names the type most plausibly pins; the rest come only through coverage or `Type.Member`.
        named = {f for f in files if f.rsplit("/", 1)[-1].startswith(name + ".") and f != own_file}
        return named if len(named) <= MAX_NAMED_PARTIALS else {f for f in named if f.endswith("/" + name + ".cs")}
    return set()


def type_files(text: str, repo: Repo, own_file: str, own_types: set[str], max_files: int) -> set[str]:
    """The type-name rule: a type named in the test source maps to the file(s) declaring it."""
    found: set[str] = set()
    for name in set(IDENT.findall(text)):
        if name not in own_types:
            found |= type_name_files(name, repo, own_file, max_files)
    found.discard(own_file)
    return found


def member_name_files(typ: str, member: str, repo: Repo, own_file: str, max_files: int) -> set[str]:
    """The files one `Type.Member` maps to, by the member rule (empty unless Type is a partial type declared in more than
    `max_files` files)."""
    files = repo.types.get(typ)
    if not files or len(files) <= max_files:
        return set()
    hits = {f for f in files if f != own_file and member in repo.cs_words.get(f, ())}
    return hits if 0 < len(hits) <= MAX_MEMBER_FILES else set()


def member_files(text: str, repo: Repo, own_file: str, max_files: int) -> set[str]:
    """`Type.Member` where Type is a partial type declared in more than `max_files` files: the files of Type that
    mention Member, when that is at most MAX_MEMBER_FILES. A test that pins a const SQL string of a partial class
    (`ViewerDataService.CollectionHealthSql`) runs no code in it, so coverage never sees the file."""
    found: set[str] = set()
    for typ, member in set(MEMBER_REF.findall(text)):
        found |= member_name_files(typ, member, repo, own_file, max_files)
    return found


def _string_holes(text: str, start: int, opening: str) -> tuple[str, int]:
    """The code in the interpolation holes of the string that `opening` (its prefix and quotes) starts, and where it ends."""
    dollars, quotes, verbatim = opening.count("$"), opening.count('"'), "@" in opening
    raw = quotes >= 3 and not verbatim
    i = start + (len(opening) if raw else opening.index('"') + 1)
    stop = VERBATIM_STOP if raw or verbatim else ESCAPED_STOP
    out = [" "]
    while m := stop.search(text, i):
        i, run = m.end(), m.group()
        if run[0] == '"':
            if len(run) >= quotes if raw else len(run) % 2:  # an even run in a verbatim string is escaped quotes
                return "".join(out), i
        elif run == "\n":
            return "".join(out), i
        elif run[0] == "{" and dollars and (len(run) >= dollars if raw else len(run) % 2):
            hole, i = _code(text, i, True)
            out.append("(" + hole + ") ")
    return "".join(out), len(text)


def _code(text: str, i: int = 0, hole: bool = False) -> tuple[str, int]:
    """C# text without comments and string text, the code of interpolation holes kept. A `hole` ends at its closing brace."""
    out: list[str] = []
    depth = 0
    while m := CODE_STOP.search(text, i):
        out.append(text[i:m.start()])
        i, token = m.end(), m.group()
        if token == "{":
            depth += 1
            out.append(token)
        elif token == "}":
            if hole and depth == 0:
                return "".join(out), i
            depth -= 1
            out.append(token)
        elif token[0] in "/'":
            out.append(" ")
        else:
            part, i = _string_holes(text, m.start(), token)
            out.append(part)
    out.append(text[i:])
    return "".join(out), len(text)


def _member_text(code: str, start: int, method: bool = False) -> str:
    """The expression from `start` to its `;`, the block that starts there, or, for a `method` (start at its parameter list), its
    parameters and body."""
    depth, block = 0, code.startswith("{", start)
    for m in BRACKET.finditer(code, start):
        c = m.group()
        if c in "({[":
            depth += 1
        elif c == ";":
            if depth == 0:
                return code[start:m.start()]
        else:
            depth -= 1
            if depth < 0 or (depth == 0 and block):
                return code[start:m.end()]
            if depth == 0 and method:
                method, block = False, bool(BLOCK_BODY.match(code, m.end()))
    return code[start:]


def _type_spans(code: str) -> list[tuple[int, int, str]]:
    """(start, end, name) of each type body in comment-free code."""
    pairs: dict[int, int] = {}
    stack: list[int] = []
    for m in BRACE.finditer(code):
        if m.group() == "{":
            stack.append(m.start())
        elif stack:
            pairs[stack.pop()] = m.start()
    spans = []
    for m in TYPE_DECL.finditer(code):
        body = BODY_START.search(code, m.end())
        if body and body.group() == "{":
            spans.append((body.start(), pairs.get(body.start(), len(code)), m.group(1)))
    return spans


def static_text_files(repo: Repo) -> dict[str, set[str]]:
    """{product .cs file: the other product files whose members its static string initializers use} (#14544).
    Static string methods, properties and fields of the same type are followed, in its partial files too. Another type's file is not followed."""
    parsed: dict[str, tuple[str, list[tuple[int, int, str]], dict[tuple[str, str], list[int]]]] = {}
    projects = {f.rpartition("/")[0] for f in repo.tracked if f.endswith(".csproj")}

    def parse(rel: str):
        if rel not in parsed:
            code, _ = _code(read_text(repo.root, rel))
            spans = _type_spans(code)
            members: dict[tuple[str, str], list[int]] = {}
            for m in STRING_MEMBER.finditer(code):
                inside = [s for s in spans if s[0] < m.start() < s[1]]
                if inside:
                    members.setdefault((max(inside)[2], m.group(1)), []).append(m.end())
            parsed[rel] = code, spans, members
        return parsed[rel]

    def project(rel: str) -> str:
        folder = rel.rpartition("/")[0]
        while folder and folder not in projects:
            folder = folder.rpartition("/")[0]
        return folder

    product = {name: {f for f in files if not TEST_DIR.search(f)} for name, files in repo.types.items()}
    found: dict[str, set[str]] = {}
    for rel in repo.tracked:
        if not rel.endswith(".cs") or TEST_DIR.search(rel) or not STATIC_STRING.search(read_text(repo.root, rel)):
            continue
        code, spans, _ = parse(rel)
        home = project(rel)
        parts: dict[str, list[str]] = {}  # type -> the files of this project that declare it
        todo = [(_member_text(code, m.end()), {name for start, end, name in spans if start < m.start() < end})
                for m in STATIC_STRING.finditer(code)]
        hits: set[str] = set()
        seen: set[tuple[str, str]] = set()
        while todo:
            part, types = todo.pop()
            for name in set(TYPE_USE.findall(part)):
                files = product.get(name, set())
                if len(files) <= MAX_MEMBER_FILES:
                    hits |= files
            for owner, name in set(NAME_USE.findall(part)):
                if owner and owner not in types:
                    continue
                for typ in types:
                    if (typ, name) in seen:
                        continue
                    seen.add((typ, name))
                    if typ not in parts:
                        parts[typ] = [f for f in sorted(product.get(typ, ())) if project(f) == home]
                    for f in parts[typ]:
                        other, _, members = parse(f)
                        for start in members.get((typ, name), ()):
                            hits.add(f)
                            todo.append((_member_text(other, start, other[start] == "("), types))
        hits.discard(rel)
        if hits:
            found[rel] = hits
    return found


def reference_files(text: str, repo: Repo, own_file: str, own_types: set[str], max_files: int) -> dict[str, set[str]]:
    """What each reference of a test source maps to: {`Type` or `Type.Member`: the files it names}. Its values together
    are type_files() | member_files(), so the key says which reference named a file (#10401: a reference most of a
    collection makes is set-up, see PLUMBING_REF_SHARE). A `Type` that is also followed by a member somewhere has a
    key for each, `Type` standing for the uses with no member."""
    pairs = set(MEMBER_REF.findall(text))
    out: dict[str, set[str]] = {}
    by_name: dict[str, set[str]] = {}
    for m in REFERENCE.finditer(text):
        name, member = m.groups()
        found: set[str] = set()
        if name not in own_types:
            if name not in by_name:
                by_name[name] = type_name_files(name, repo, own_file, max_files)
            found |= by_name[name]
        if member and (name, member) in pairs:
            found |= member_name_files(name, member, repo, own_file, max_files)
        found.discard(own_file)
        if found:
            out.setdefault(name + "." + member if member else name, set()).update(found)
    return out


def overflow_type_files(text: str, repo: Repo, own_file: str, own_types: set[str], max_files: int) -> set[str]:
    """Files of the types the type-name rule dropped for being declared in more than `max_files` files (partial
    classes). Only a class that would otherwise be a hole takes them: more files, never fewer."""
    found: set[str] = set()
    for name in set(IDENT.findall(text)):
        if name in own_types:
            continue
        files = repo.types.get(name)
        if files and len(files) > max_files:
            found |= files
    found.discard(own_file)
    return found


def test_references(root: str, repo: Repo) -> dict[str, set[str]]:
    """Test class name -> the test source files that name it (another file than its own). A class named in a test
    file is pinned by it, so a change to that file selects the class: the Darling and Lite twin tests name each other
    in crefs and comments, and a sibling class in the same live store is named by the class that extends it."""
    decl_files: dict[str, set[str]] = {}
    texts: dict[str, str] = {}
    for rel in repo.tracked:
        if not rel.endswith(".cs") or not any(rel.startswith(d + "/") for d in SUITE_DIRS.values()):
            continue
        text = read_text(root, rel)
        texts[rel] = text
        for cls in CLASS_DECL.findall(text):
            decl_files.setdefault(cls, set()).add(rel)
    refs: dict[str, set[str]] = {}
    for rel, text in texts.items():
        for name in set(IDENT.findall(text)):
            own = decl_files.get(name)
            if own and rel not in own:
                refs.setdefault(name, set()).add(rel)
    return refs


def xaml_siblings(path: str, repo: Repo) -> set[str]:
    """`Foo.xaml.cs` and generated `Foo.g.cs` stand for `Foo.xaml`: a change to the markup changes what they run."""
    out: set[str] = set()
    if path.endswith(".xaml.cs"):
        if path[:-3] in repo.tracked_set:
            out.add(path[:-3])
    elif path.endswith((".g.cs", ".g.i.cs")):
        stem = path.rsplit("/", 1)[-1].split(".g", 1)[0]
        out.update(repo.by_basename.get(stem + ".xaml", []))
    return out


def load_shards(directory: str) -> dict[str, list[dict]]:
    shards: dict[str, list[dict]] = {}
    for path in sorted(glob.glob(os.path.join(directory, "**", "shard*.json"), recursive=True)):
        with open(path, encoding="utf-8") as handle:
            data = json.load(handle)
        shards.setdefault(data["suite"], []).append(data)
    return shards


def class_collections(text: str) -> dict[str, set[str]]:
    """{class: {xunit collection names}} for the classes declared in one source file: the [Collection("x")] attributes
    written between the previous member's end and the class declaration."""
    out: dict[str, set[str]] = {}
    # A comment that says the class is NOT `[Collection("live-postgres")]` (the `/* #1776 own-store: ... */` marker, or a `//` or
    # `///` line) is no membership (#10401). Comments are blanked over the whole file, keeping the offsets, before the window is cut:
    # cut first, a 800 character window can start inside a block comment and keep its tail.
    blanked = COMMENT_OR_LITERAL.sub(lambda c: c.group(0) if c.group(0)[0] in "@\"'" else re.sub(r"[^\n]", " ", c.group(0)), text)
    for m in CLASS_DECL.finditer(text):
        window = blanked[max(0, m.start() - 800):m.start()]
        window = window[max(window.rfind("}"), window.rfind(";")) + 1:]
        out[m.group(1)] = set(COLLECTION_ATTR.findall(window))
    return out


def shared_fixture_files(files_by_class: dict[str, set[str]], collections_by_class: dict[str, set[str]],
                         never: set[str], share: float = COLLECTION_SHARE,
                         min_members: int = COLLECTION_MIN_MEMBERS) -> dict[str, set[str]]:
    """Files each class of a big xunit collection must also depend on: the ones more than `share` of the collection's
    classes visited (see COLLECTION_SHARE). `never` holds files that cannot be a shared dependency (a test class's own
    file). Returns {class: files to add}. A collection under `min_members` classes adds nothing: a small collection's
    overlap is its tests' own, not a fixture's."""
    members: dict[str, list[str]] = {}
    for cls, names in collections_by_class.items():
        for name in names:
            members.setdefault(name, []).append(cls)
    out: dict[str, set[str]] = {}
    for classes in members.values():
        if len(classes) < min_members:
            continue
        seen: dict[str, int] = {}
        for cls in classes:
            for f in files_by_class.get(cls, ()):
                seen[f] = seen.get(f, 0) + 1
        shared = {f for f, n in seen.items() if n / len(classes) > share and f not in never}
        for cls in classes:
            add = shared - files_by_class.get(cls, set())
            if add:
                out.setdefault(cls, set()).update(add)
    return out


def plumbing_edges(coverage: dict[str, set[str]], files: dict[str, set[str]], named: dict[str, set[str]],
                   collections_by_class: dict[str, set[str]], has_pattern: set[str],
                   bootstrap: tuple[str, ...] = BOOTSTRAP_CLASSES, share: float = PLUMBING_SHARE,
                   plumbing_collections: tuple[str, ...] = PLUMBING_COLLECTIONS, min_members: int = COLLECTION_MIN_MEMBERS,
                   refs: "dict[str, dict[str, set[str]]] | None" = None, ref_share: float = PLUMBING_REF_SHARE,
                   ) -> "tuple[dict[str, set[str]], dict[str, set[str]], set[str]]":
    """The store-setup edges to drop and to add (#10401). Returns ({class: files to drop}, {class: files to add}, plumbing).

    `coverage` is what each class's tests visited, `files` every file the class maps to (coverage plus the files its
    source names), `named` the files its test source names (type and member rules), `collections_by_class` its xunit
    collections, and `has_pattern` the classes with a text pattern. A class left with no product file and no pattern
    would be a hole nothing selects, so it keeps what it has.
    A file is plumbing when more than `share` of the classes of one of `plumbing_collections` (of at least `min_members`
    classes) visited it. A member loses a plumbing file it visited unless its source names it. A class outside those
    collections is not touched. A bootstrap class gains every plumbing file, so a change to a setup file always runs the
    classes that prove a fresh store builds and migrates.
    `refs` is each class's references ({`Type` or `Type.Member`: the files it names}, reference_files()). With it, a
    member also loses a plumbing file that only the collection's shared references name: one that more than `ref_share` of
    its classes make is set-up, not a test of the file (see PLUMBING_REF_SHARE). Without it, naming a file keeps it."""
    members: dict[str, list[str]] = {}
    for cls, names in collections_by_class.items():
        if cls in coverage:
            for name in names:
                if name in plumbing_collections:
                    members.setdefault(name, []).append(cls)
    plumbing: dict[str, set[str]] = {}  # class -> plumbing files of the collections it belongs to
    shared: dict[str, set[str]] = {}  # class -> the references more than `ref_share` of its collections' classes make
    every: set[str] = set()
    for classes in members.values():
        if len(classes) < min_members:
            continue
        seen: dict[str, int] = {}
        for cls in classes:
            for f in coverage[cls]:
                seen[f] = seen.get(f, 0) + 1
        hot = {f for f, n in seen.items() if n / len(classes) > share and not TEST_DIR.search(f)}
        every |= hot
        made: dict[str, int] = {}
        for cls in classes:
            for key in (refs or {}).get(cls, ()):
                made[key] = made.get(key, 0) + 1
        common = {key for key, n in made.items() if n / len(classes) > ref_share}
        for cls in classes:
            plumbing.setdefault(cls, set()).update(hot)
            shared.setdefault(cls, set()).update(common)
    drop: dict[str, set[str]] = {}
    for cls, hot in plumbing.items():
        gone = {f for f in hot if f in coverage[cls] and f not in named.get(cls, ())}
        if refs is not None:
            # A file named only through shared references (`PgMigrations.MigrateAsync`, a `[Fact]`) is set-up. A file no
            # reference reaches is left alone: that cannot be a name the references list.
            reached: set[str] = set()
            specific: set[str] = set()
            for key, named_files in refs.get(cls, {}).items():
                reached |= named_files & hot
                if key not in shared[cls]:
                    specific |= named_files & hot
            gone |= (reached - specific) & files[cls]
        if gone and cls not in bootstrap:
            if cls in has_pattern or any(not TEST_DIR.search(f) for f in files[cls] - gone):
                drop[cls] = gone
    add = {cls: every - coverage[cls] for cls in bootstrap if cls in coverage and every - coverage[cls]}
    return drop, add, every


def build_map(root: str, tracked: list[str], shards: dict[str, list[dict]], sha: str, built_at: str, tool: str,
              max_ident_files: int) -> tuple[dict, dict]:
    """Returns (the map, the facts the summary prints)."""
    repo = Repo(root, tracked)
    refs = test_references(root, repo)
    suites = {}
    patterns_out: dict[str, "list[str] | str"] = {}
    used: set[str] = set()
    facts = {"suites": {}, "holes": [], "skipped_all": [], "unlisted_contexts": 0}
    merged_markup = markup_links(root, repo)
    product_packs = {f: pats for f in repo.tracked if f.endswith(".cs") and not TEST_DIR.search(f)
                     and (pats := pack_patterns(read_text(root, f), repo))}
    visitors: dict[str, list[tuple[str, str]]] = {}  # file -> the (suite, class) pairs coverage saw in it
    for suite, test_dir in SUITE_DIRS.items():
        parts = shards.get(suite, [])
        if not parts:
            raise SystemExit("no shard reports for suite " + suite)
        # simple name -> merged coverage over every shard / retry that reported it
        merged: dict[str, dict] = {}
        for part in parts:
            for full, row in part["classes"].items():
                m = merged.setdefault(simple_name(full), {"files": set(), "seconds": 0.0, "tests": 0, "skipped": 0,
                                                          "seen": False})
                m["files"].update(row["files"])
                m["seconds"] = max(m["seconds"], row["seconds"])  # a retry re-runs the class: keep the longer, not the sum
                m["tests"] = max(m["tests"], row["tests"])
                m["skipped"] = max(m["skipped"], row["skipped"])
                m["seen"] = m["seen"] or row["seen"]
        packs = helper_packs(root, repo, test_dir, product_packs, max_ident_files)
        sources: dict[str, dict] = {}  # simple class name -> {own files, ident files, patterns...}
        for rel in repo.tracked:
            if not rel.startswith(test_dir + "/") or not rel.endswith(".cs"):
                continue
            text = read_text(root, rel)
            decls = CLASS_DECL.findall(text)
            if not decls:
                continue
            own_types = set(TYPE_DECL.findall(text))
            guard = bool(GUARD_MARKER.search(text))
            info = analyze_source(text, repo, rel, own_types)
            idents = type_files(text, repo, rel, own_types, max_ident_files) | member_files(text, repo, rel, max_ident_files)
            refs_of = reference_files(text, repo, rel, own_types, max_ident_files) if suite in PLUMBING_SUITES else {}
            over = overflow_type_files(text, repo, rel, own_types, max_ident_files)
            colls = class_collections(text)
            for cls in decls:
                s = sources.setdefault(cls, {"own": set(), "ident": set(), "patterns": {}, "tree": False, "guard": False,
                                             "overflow": set(), "collections": set(), "refs": {}})
                for key, named_files in refs_of.items():
                    s["refs"].setdefault(key, set()).update(named_files)
                s["collections"] |= colls.get(cls, set())
                s["own"].add(rel)
                s["ident"] |= idents
                s["overflow"] |= over
                s["guard"] = s["guard"] or guard
                s["tree"] = s["tree"] or info["tree"]
                for pat in info["patterns"] + [p for f in sorted(idents) for p in packs.get(f, ())]:
                    s["patterns"][pat] = None
        entries: dict[str, dict] = {}
        coverage: dict[str, set[str]] = {}
        named: dict[str, set[str]] = {}
        covered = holes = guards = 0
        for cls, m in sorted(merged.items()):
            src = sources.get(cls)
            files: set[str] = set()
            for f in m["files"]:
                f = norm(f)
                if f in repo.tracked_set:
                    files.add(f)
                    files |= xaml_siblings(f, repo)
                else:
                    files |= xaml_siblings(f, repo)
            own = sorted(src["own"]) if src else []
            ident = set(src["ident"]) if src else set()
            coverage[cls] = files - set(own)  # what the tests visited, before the files the source names are added
            named[cls] = ident
            for f in coverage[cls]:
                visitors.setdefault(f, []).append((suite, cls))
            files |= ident
            files |= {x for f in files for x in merged_markup.get(f, ())}
            files -= set(own)
            pats: "list[str] | str" = []
            if src and not src["guard"]:
                named_by = sorted(refs.get(cls, set()) - set(own))
                pats = "tree" if src["tree"] else list(dict.fromkeys(list(src["patterns"]) + named_by))
                if pats != "tree" and cls in KEEP_DARLING_TREE:
                    pats.append("Darling/**")
                elif pats != "tree" and cls in KEEP_DARLING_PRODUCT:
                    pats += repo.tree_patterns("Darling")
                # A class that would be a hole (no product file, no pattern) takes the files of the partial types it
                # names, however many there are; past the cap it reads the tree. More files, never fewer.
                if not pats and not any(not TEST_DIR.search(f) for f in files) and src["overflow"]:
                    if len(src["overflow"]) <= MAX_OVERFLOW_FILES:
                        files |= src["overflow"] - set(own)
                    else:
                        pats = "tree"
            used.update(files)
            used.update(own)
            entry = {"own": own, "files": sorted(files), "seconds": round(m["seconds"], 3)}
            entries[cls] = entry
            if pats:
                key = patterns_out.get(cls)
                if pats == "tree" or key == "tree":
                    patterns_out[cls] = "tree"
                else:
                    patterns_out[cls] = sorted(set(pats) | set(key or []))
            # A test method's own body and the shared test helpers are always visited; only a product file counts.
            has_cov = any(not TEST_DIR.search(f) for f in files)
            if src and src["guard"]:
                guards += 1
            elif has_cov or pats:
                covered += 1
            else:
                holes += 1
                facts["holes"].append((suite, cls, "every test skipped" if m["tests"] and m["skipped"] == m["tests"]
                                       else "no test context" if not m["seen"] else "no product file"))
            if m["tests"] and m["skipped"] == m["tests"]:
                facts["skipped_all"].append((suite, cls))
        all_own = {f for e in entries.values() for f in e["own"]}
        in_play = {c for c in entries if c in sources and not sources[c]["guard"]}
        collections_by_class = {c: sources[c]["collections"] for c in in_play}
        if suite in PLUMBING_SUITES:
            # The live store's setup files are plumbing, not an edge for every class that ran them (#10401, see PLUMBING_SHARE).
            # The spread still serves every other collection, so it runs first, on the collections the plumbing rule leaves out.
            others = {c: names - set(PLUMBING_COLLECTIONS) for c, names in collections_by_class.items()}
            before = {c: set(e["files"]) for c, e in entries.items()}
            shared = shared_fixture_files(before, others, all_own)
            # The plumbing rule is about the store's product setup files. The test project's shared helpers (the scratch
            # sweep, the cleanup, the fixture's own file) are another matter: a change to one still reaches every live
            # class, so a plumbing collection keeps the spread for test files only (#10401).
            live = {c: names & set(PLUMBING_COLLECTIONS) for c, names in collections_by_class.items()}
            for cls, extra in shared_fixture_files({c: {f for f in fs if TEST_DIR.search(f)} for c, fs in before.items()},
                                                   live, all_own).items():
                shared.setdefault(cls, set()).update(extra)
            for cls, extra in shared.items():
                entries[cls]["files"] = sorted(set(entries[cls]["files"]) | extra)
                used.update(extra)
            drop, add, plumbing = plumbing_edges({c: coverage[c] for c in in_play}, {c: set(entries[c]["files"]) for c in in_play},
                                                 {c: named[c] for c in in_play}, collections_by_class,
                                                 {c for c in in_play if patterns_out.get(c)},
                                                 refs={c: sources[c]["refs"] for c in in_play})
            # A bootstrap class the map lacks (renamed, made a Guard class, never ran) would leave the setup edges dropped
            # with nothing to run in their place, the #5459 hole. No map is the safe side: every pull request runs FULL.
            # A suite where the rule dropped no edge (no live-postgres collection, as in a small test checkout) has no hole.
            missing = [c for c in BOOTSTRAP_CLASSES if c not in in_play]
            if drop and missing:
                raise SystemExit("bootstrap class missing from the %s suite: %s (BOOTSTRAP_CLASSES in test-map.py)"
                                 % (suite, ", ".join(missing)))
            for cls, gone in drop.items():
                entries[cls]["files"] = sorted(set(entries[cls]["files"]) - gone)
            for cls, extra in add.items():
                entries[cls]["files"] = sorted(set(entries[cls]["files"]) | extra)
            facts["plumbing"] = {"files": len(plumbing), "dropped_edges": sum(len(g) for g in drop.values()),
                                 "classes_losing": len(drop), "bootstrap": sorted(add)}
        else:
            # A class of a big xunit collection depends on what the collection's fixture ran (see COLLECTION_SHARE).
            shared = shared_fixture_files({c: set(e["files"]) for c, e in entries.items()}, collections_by_class, all_own)
            for cls, extra in shared.items():
                entries[cls]["files"] = sorted(set(entries[cls]["files"]) | extra)
                used.update(extra)
        suites[suite] = entries
        facts["suites"][suite] = {"classes": len(entries), "covered": covered, "guard": guards, "holes": holes,
                                  "shards": len(parts), "tests_exit": [p.get("tests_exit") for p in parts],
                                  "listed": sum(len(p["listed"]) for p in parts)}
    # After the plumbing rule, so that these edges do not count as coverage. A file no class reaches stays out: a change to it runs
    # everything, which these edges would narrow.
    static_edges = 0
    for rel, built_from in static_text_files(repo).items():
        classes = visitors.get(rel, [])
        if len(classes) <= MAX_STATIC_TEXT_CLASSES:
            for suite, cls in classes:
                old = set(suites[suite][cls]["files"])
                new = old | (built_from & used)
                static_edges += len(new) - len(old)
                suites[suite][cls]["files"] = sorted(new)
    facts["static_text_edges"] = static_edges
    universe = sorted(used)
    index = {f: i for i, f in enumerate(universe)}
    for entries in suites.values():
        for e in entries.values():
            own = [index[f] for f in e["own"]]
            e["own"] = own[0] if len(own) == 1 else own
            e["files"] = [index[f] for f in e["files"]]
    result = {"schema": SCHEMA, "sha": sha, "built_at": built_at, "tool": tool, "files": universe, "classes": suites,
              "text_patterns": dict(sorted(patterns_out.items()))}
    # Product .cs files no class reaches: a change to one makes the PR gate run everything (FULL), which is the safe answer.
    known = set(universe)
    unreached = [f for f in repo.tracked if f.endswith(".cs") and f not in known and not TEST_DIR.search(f)]
    facts["unreached_product_files"] = len(unreached)
    facts["tracked_cs"] = sum(1 for f in repo.tracked if f.endswith(".cs"))
    return result, facts


def summary_text(test_map: dict, facts: dict, gz_bytes: int, raw_bytes: int) -> str:
    lines = ["### Test map", "",
             "sha `%s`, built %s, tool `%s`." % (test_map["sha"][:10], test_map["built_at"], test_map["tool"]), "",
             "| suite | shards | classes listed | in the map | covered | Guard | holes |", "|---|---|---|---|---|---|---|"]
    for suite, f in facts["suites"].items():
        lines.append("| %s | %d | %d | %d | %d | %d | %d |" % (suite, f["shards"], f["listed"], f["classes"], f["covered"],
                                                               f["guard"], f["holes"]))
    patterns = test_map["text_patterns"]
    lines += ["", "- files in the universe: %d (of %d tracked .cs files; %d product .cs files no class reaches, so a change to "
              "one is a FULL run)" % (len(test_map["files"]), facts["tracked_cs"], facts["unreached_product_files"]),
              "- text patterns: %d classes (%d read the whole tree)" % (len(patterns), sum(1 for v in patterns.values() if v == "tree")),
              "- size: %d bytes gzip, %d bytes raw" % (gz_bytes, raw_bytes),
              "- classes whose every test skipped: %d" % len(facts["skipped_all"]),
              "- holes (no files and no pattern): %d" % len(facts["holes"])]
    if "static_text_edges" in facts:
        lines.append("- static string edges added: %d" % facts["static_text_edges"])
    plumbing = facts.get("plumbing")
    if plumbing:
        lines.append("- live store plumbing: %d files, %d edges dropped from %d classes; bootstrap classes %s" % (
            plumbing["files"], plumbing["dropped_edges"], plumbing["classes_losing"], ", ".join(BOOTSTRAP_CLASSES)))
    if facts["holes"]:
        lines += ["", "<details><summary>holes</summary>", ""]
        lines += ["- %s %s (%s)" % hole for hole in facts["holes"][:200]]
        lines += ["", "</details>"]
    return "\n".join(lines) + "\n"


def cmd_build(args) -> int:
    root = os.path.abspath(args.root)
    tracked = tracked_files(root, args.tracked)
    shards = load_shards(args.shards)
    for item in args.expect:
        suite, _, count = item.partition("=")
        have = sorted({p["shard"] for p in shards.get(suite, [])})
        if have != list(range(int(count))):
            print("suite %s: expected shards 0..%d, found %s - no map written" % (suite, int(count) - 1, have),
                  file=sys.stderr)
            return 1
    built_at = args.built_at or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    test_map, facts = build_map(root, tracked, shards, args.sha, built_at, args.tool, args.max_ident_files)
    raw = json.dumps(test_map, separators=(",", ":")).encode("utf-8")
    with open(args.out, "wb") as handle:
        handle.write(gzip.compress(raw, 9, mtime=0))
    size = os.path.getsize(args.out)
    text = summary_text(test_map, facts, size, len(raw))
    if args.summary:
        with open(args.summary, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
    print(text)
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    sub = ap.add_subparsers(dest="command", required=True)
    cut = sub.add_parser("cut")
    cut.add_argument("--list", required=True)
    cut.add_argument("--shards", type=int, required=True)
    cut.add_argument("--shard", type=int, required=True)
    cut.add_argument("--budget", type=int, default=30000)
    cut.add_argument("--out", required=True)
    cut.set_defaults(func=cmd_cut)
    rep = sub.add_parser("shard-report")
    rep.add_argument("--suite", required=True)
    rep.add_argument("--shard", type=int, required=True)
    rep.add_argument("--root", required=True)
    rep.add_argument("--listed", required=True)
    rep.add_argument("--report", action="append", default=[])
    rep.add_argument("--xml", action="append", default=[])
    rep.add_argument("--tests-exit", type=int, default=0)
    rep.add_argument("--out", required=True)
    rep.set_defaults(func=cmd_shard_report)
    bld = sub.add_parser("build")
    bld.add_argument("--root", required=True)
    bld.add_argument("--shards", required=True, help="a folder holding every shard.json (searched recursively)")
    bld.add_argument("--sha", required=True)
    bld.add_argument("--built-at")
    bld.add_argument("--tool", default="altcover")
    bld.add_argument("--tracked", help="a file listing the tracked paths (default: git ls-files)")
    bld.add_argument("--expect", action="append", default=[], help="suite=count: refuse to build unless shards 0..count-1 all reported")
    bld.add_argument("--max-ident-files", type=int, default=5)
    bld.add_argument("--out", required=True)
    bld.add_argument("--summary")
    bld.set_defaults(func=cmd_build)
    args = ap.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
