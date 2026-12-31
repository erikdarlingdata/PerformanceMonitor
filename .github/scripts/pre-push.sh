#!/usr/bin/env bash
# pre-push.sh: a local copy of the gates CI runs first on a pull request, in three stages (a documentation-only diff runs fewer, below). Run it from the worktree
# root BEFORE EVERY PUSH (bash .github/scripts/pre-push.sh). It prints result lines only ([FAIL], Total:) and ends
# with one GATE GREEN / GATE RED / GATE STOP line. GATE GREEN means these three stages passed; CI decides the rest (#5833).
#   1. Debug build of both test projects (Darling.Tests, Lite.Tests).
#   2. The whole Stage=Guard trait of both suites with -failSkips: exactly CI's guard-tests job.
#   3. The test classes this diff needs: the classes CI's test map selects (ci-select.py map-select over the newest
#      nightly test-map artifact, cached under PRE_PUSH_CACHE; FULL whenever a keep-full file changed, as in CI)
#      UNION every class in a test file that names a CHANGED SYMBOL (a member or type declared on a +/- line of the
#      diff, or the hunk's enclosing declaration, or an added file's type). A name is taken only from a line that STARTS
#      with a declaration modifier (after any attributes), so a call line holding an async/static lambda is no
#      declaration, and the test projects' own private members are skipped, since a private member is visible only in
#      its own class (#11196). Every class of each added or modified test file is selected directly. Symbols are added in
#      order of how many test files name them; once the union would pass the cap the rest are dropped and listed, since
#      a symbol named by most of the suite is the suite (the laptop never runs a full suite: CI decides).
#   CI's FULL answer from map-select (a keep-full file changed) counts as a whole-suite selection too (#6336): the gate
#   ends in GATE STOP, as it does over PRE_PUSH_MAX_CLASSES. It used to fall back to the symbol set there and report GREEN
#   on a few hundred classes while CI ran them all (#6309: 146 classes).
#   Stage 2 already ran every Stage=Guard class, so stage 3 leaves them out: map-select gets --guard-stage-separate and
#   the symbol set drops the classes of `-list classes/json -trait Stage=Guard` (#5894). A diff of documentation files
#   only selects just the classes that read a changed document as text (CI's docs fast path runs no test for it) and
#   the gate prints why (#10035). The gate decides that FIRST: with no such class it ends in GATE GREEN with no build and no
#   Guard stage; with some it skips the Guard stage (and so leaves no Guard class out of the selection), builds only the
#   project that holds a selected class and runs them. With no map it asks ci-select's decide() (guard_run false) the same.
#   A map older than the newest nightly's is named in the `map:` header line with both run ids.
#   A run that wanted the map and could not use one (none fetched or cached, or map-select failed) never ends in GATE GREEN
#   when the diff changes a file that is no test file and no document by CI's own rule: it ends in GATE STOP (exit 3), since the
#   symbol set misses the callers of a changed file and the file-set sweeps (#11366). When the nightly run list cannot be read
#   (no gh, no login, offline) the newest cached map under PRE_PUSH_CACHE is used and the `map:` line says so.
#   The map and the symbol scan both name a class by its simple name; the runner's -class filter matches only the
#   full name and runs nothing for any other (Total: 0, exit 0), so every name is resolved against the build's own
#   class listing (-list classes/json), exactly as CI's shard scripts do, and run in batches under the command-line
#   limit (#5868).
# Flags: --dry-run (steps 1-2 skipped; step 3 lists the classes and each batch's class count and length, resolved
# against an existing Debug build when there is one), --skip-build, --no-map (symbol set only).
# Environment: PRE_PUSH_CAP (test-file cap of the symbol set, default 250); PRE_PUSH_MAX_CLASSES (the most classes of
# one project the laptop runs, default 400: above it the selection is the whole suite, a STOP); PRE_PUSH_ARG_BUDGET
# (the characters of -class arguments per batch, default 30000, as CI's run-darling-pg-shard.ps1); PRE_PUSH_SELECTION
# (a map-select selection JSON used instead of the nightly map, for replays and the script's tests); PRE_PUSH_MAP (a test-map
# file, test-map.json.gz, used instead of fetching one: for a box with no GitHub login, #11366); PRE_PUSH_CACHE
# (test-map cache, default pre-push-cache in the repository's common .git directory, which every worktree shares and
# git never commits); PRE_PUSH_STOP_SUBSET_CAP (the most classes per suite the stop subset runs, default 25, #11389).
# PRE_PUSH_SKIP_CLASSES (a file path, unset by default, #11409): one simple class name per line, blank lines and # comment lines allowed.
# The classes a machine cannot pass (WPF layout tests need an interactive desktop, so they fail falsely over a remote shell with no
# desktop). A listed class is dropped from the selection before batching and is left out of the two Stage=Guard runs with the runner's
# -class- option; the gate prints "not run here (PRE_PUSH_SKIP_CLASSES): <full name>" per class and a count, and the class runs on a
# desktop or in CI. A listed class that was not selected prints nothing; with the variable unset nothing changes. A path that is no file is a GATE RED.
# Outcomes: GATE GREEN (exit 0). GATE RED (exit 1): a build, a run or a class listing failed, or a run reported
# Total: 0 (it matched nothing, which the runner does not count as a failure). GATE STOP (exit 3): the selection is
# the whole suite (over PRE_PUSH_MAX_CLASSES, or CI's map answers FULL), which the laptop never runs, or no test map could be
# used for a diff of more than tests and documents (#11366); the Guard stage still ran, and a red in it wins over the stop.
# A whole-suite STOP (over PRE_PUSH_MAX_CLASSES or FULL, not the no-map stop) still runs a capped subset of the most specific classes
# before it stops (#11389): ci-select.py stop-subset gives, per suite and in this order, the classes of a changed test file, the
# map's classes whose text patterns match a changed file (a class that names one exactly first, then a "tree" class that enumerates
# only a folder holding one), the map's classes that cover a changed product file (a class whose name carries the distinctive words
# of a changed file's name first, then the fewest covered files), then the classes that name a changed symbol (local-classes order). A class is taken once, at most
# PRE_PUSH_STOP_SUBSET_CAP per suite (default 25, 0 turns the subset off), and Stage=Guard classes are left out (stage 2 ran them).
# A failed class in the subset is a GATE RED. A green subset still ends in GATE STOP, after one line that names the subset size per
# suite and the cap. Three classes CI ran first because the stop ran none: StorageCommandTimeoutTests and
# RetentionCollectionYieldLiveTests (#11386), ComparisonWindowUtcTests (#11383).
# A selected class that ran no test at all (0 passed, 0 failed, 0 skipped) is a GATE RED as well (#11349).
# Each selected batch also writes the runner's XML results; after the batches the gate writes class-counts.txt in its log
# folder (one line per class: full name, passed, failed, skipped), prints its path, one line per class with a failure, one per
# class that ran no test and an info line per class whose tests were all skipped. A class that passed has no line, so nobody
# reruns the classes one by one to show each ran (#11349).
# PRE_PUSH_SHOW_CLASSES (an extended regex, unset by default) also prints, right after the summary line, every class-counts.txt
# line whose class name matches it, as "  [class-counts] <line>", so a caller whose log folder is on another machine can show its
# own classes were selected and ran. A regex that matches no line prints "  [class-counts] not selected: <regex>": information,
# not a RED. With the variable unset the output is unchanged (#11349).
# A diff that adds a line with [McpServerTool(Name = under Lite/ or Darling/ (test projects aside) also runs that suite's classes with
# the trait Covers=AllMcpTools, which go through every registered tool (#14113). They run on a GATE STOP and after a red Guard stage too, outside the stop subset's
# cap, and a failure or a run of no test is a GATE RED. PRE_PUSH_SKIP_CLASSES applies. One "all-tools classes:" line per suite.
# Live classes in the selection skip without a rig; the Skipped count is printed so you see it.
set -uo pipefail
DRY=0; BUILD=1; MAP=1; CAP=${PRE_PUSH_CAP:-250}; MAXC=${PRE_PUSH_MAX_CLASSES:-400}; BUDGET=${PRE_PUSH_ARG_BUDGET:-30000}
for a in "$@"; do case "$a" in --dry-run) DRY=1;; --skip-build) BUILD=0;; --no-map) MAP=0;; *) echo "unknown flag $a"; exit 2;; esac; done
root=$(git rev-parse --show-toplevel 2>/dev/null) || { echo "GATE RED: not inside a git worktree"; exit 1; }
cd "$root" || exit 1
[ -f .github/scripts/ci-select.py ] || { echo "GATE RED: $root has no .github/scripts/ci-select.py"; exit 1; }
# In a linked worktree .git is a file, so the default lives in the common .git directory, not "$root/.git".
gitdir=$(cd "$(git rev-parse --git-common-dir)" && pwd) || { echo "GATE RED: no .git directory found"; exit 1; }
CACHE="${PRE_PUSH_CACHE:-$gitdir/pre-push-cache}"; mkdir -p "$CACHE" || { echo "GATE RED: cannot create $CACHE"; exit 1; }
SCRATCH=$(mktemp -d "${TMPDIR:-/tmp}/pre-push.XXXXXX")
DARLING=Darling/Darling.Tests/Darling.Tests.csproj
LITE=Lite.Tests/Lite.Tests.csproj
TESTDIRS="Darling/Darling.Tests Lite.Tests"
red=()

run_suite() { # run_suite <label> <what> <project> <args...>: prints result lines, records a red on failure
  local label=$1 what=$2 proj=$3; shift 3
  local out="$SCRATCH/$label.log"
  dotnet run --project "$proj" -c Debug --no-build -- "$@" > "$out" 2>&1
  local rc=$?
  grep -E '\[FAIL\]|Total: ' "$out" | sed "s/^/  [$label] /" | cut -c1-200
  if [ $rc -ne 0 ]; then red+=("$label (exit $rc; log $out)"); return; fi
  # #5868: a filter that matches nothing exits 0 with Total: 0, so exit 0 alone is not a pass.
  local total; total=$(grep -oE 'Total: [0-9]+' "$out" | tail -n 1 | grep -oE '[0-9]+')
  if [ -z "$total" ] || [ "$total" -eq 0 ]; then
    echo "  [$label] $what ran 0 tests: the filter matched nothing"
    red+=("$label $what ran 0 tests (log $out)")
  fi
}

# 3. the classes this diff needs. The diff and the selection come first, since a documentation-only diff decides what
# the build and the Guard stage do (#10035).
git fetch -q origin dev 2>/dev/null
base=$(git merge-base origin/dev HEAD) || { echo "GATE RED: no merge base with origin/dev"; exit 1; }
git diff --no-renames --name-only "$base" HEAD > "$SCRATCH/changed.txt"
echo "diff: $(wc -l < "$SCRATCH/changed.txt" | tr -d ' ') changed files since merge base ${base:0:9}"

# Initialised empty: under set -u a declared but unassigned array is unbound, and an empty selection read as GATE RED.
declare -A want_d=() want_l=()
full_why=""   # set when CI's map answers FULL for a suite (#6336)
nomap=0       # set when the map was wanted and none could be used (#11366)
if [ $MAP -eq 1 ]; then
  # PRE_PUSH_SELECTION replaces the nightly map and map-select (a replay, or the script's own tests)
  mapfile=${PRE_PUSH_SELECTION:-}; ids=""; pinned=${PRE_PUSH_MAP:-}; cached_fb=0
  if [ -n "$mapfile" ]; then
    cp "$mapfile" "$SCRATCH/selection.json" || { echo "GATE RED: cannot read PRE_PUSH_SELECTION $mapfile"; exit 1; }
  elif [ -n "$pinned" ]; then
    # #11366: a map file named by the caller, for a box with no GitHub login: no gh call at all
    [ -f "$pinned" ] || { echo "GATE RED: cannot read PRE_PUSH_MAP $pinned"; exit 1; }
    mapfile=$pinned
  else
    ids=$(gh api "repos/erikdarlingdata/PerformanceMonitor/actions/workflows/nightly.yml/runs?status=success&per_page=8" \
      --jq '.workflow_runs[] | select(.event == "schedule" or .event == "workflow_dispatch") | .id' 2>/dev/null)
  fi
  newest=""; for id in $ids; do newest=$id; break; done
  for id in $ids; do
    if [ -f "$CACHE/map-$id/test-map.json.gz" ]; then mapfile="$CACHE/map-$id/test-map.json.gz"; break; fi
    if gh run download "$id" -n test-map -D "$CACHE/map-$id" > /dev/null 2>&1 && [ -f "$CACHE/map-$id/test-map.json.gz" ]; then
      mapfile="$CACHE/map-$id/test-map.json.gz"; break
    fi
    rm -rf "$CACHE/map-$id"
  done
  # #11366: with the run list empty (no gh, no login, offline) the newest cached map by numeric run id is the best map there is
  if [ -z "$mapfile" ] && [ -z "$ids" ]; then
    best=-1
    for f in "$CACHE"/map-*/test-map.json.gz; do
      [ -f "$f" ] || continue
      n=$(basename "$(dirname "$f")"); n=${n#map-}
      case "$n" in ''|*[!0-9]*) continue;; esac
      if [ "$n" -gt "$best" ]; then best=$n; mapfile=$f; cached_fb=1; fi
    done
  fi
  if [ -z "$mapfile" ]; then
    echo "map: no nightly test-map artifact could be fetched; symbol set only"; nomap=1
  elif [ -z "${PRE_PUSH_SELECTION:-}" ] && ! timeout 120 python .github/scripts/ci-select.py map-select --map "$mapfile" --event pull_request --base-ref dev \
        --guard-stage-separate --base "$base" --files-from "$SCRATCH/changed.txt" --out "$SCRATCH/selection.json" > "$SCRATCH/map-select.log" 2>&1; then
    echo "map: map-select failed (log $SCRATCH/map-select.log); symbol set only"; nomap=1
  else
    # #5894: name the map (run id, build time) and say so when a newer nightly exists that could not be used
    maplabel=$(basename "$(dirname "$mapfile")")
    if [ -z "${PRE_PUSH_SELECTION:-}" ]; then
    built=$(python -c 'import gzip, json, sys
try:
    print(json.load(gzip.open(sys.argv[1], "rt", encoding="utf-8")).get("built_at", "unknown"))
except Exception:
    print("unknown")' "$mapfile" 2>/dev/null)
    stale=""; mapid=$(basename "$(dirname "$mapfile")"); mapid=${mapid#map-}
    if [ -n "$newest" ] && [ -z "${PRE_PUSH_SELECTION:-}" ] && [ "$mapid" != "$newest" ]; then stale=" (STALE: nightly run $newest is newer and its map could not be fetched, so a class added since $built shows as a new class)"; fi
    if [ -n "$pinned" ]; then
      maplabel=$(basename "$mapfile"); echo "map: PRE_PUSH_MAP $mapfile, built $built"
    elif [ $cached_fb -eq 1 ]; then
      echo "map: cached nightly run $mapid, built $built; the nightly list could not be read, so a newer map may exist"
    else
      echo "map: nightly run $mapid, built $built$stale"
    fi
    fi
    if [ -f "$SCRATCH/selection.json" ] && python -c 'import json, sys; sys.exit(0 if json.load(open(sys.argv[1])).get("docs_only") is True else 1)' "$SCRATCH/selection.json"; then
      echo "map: $(python -c 'import json, sys; print(json.load(open(sys.argv[1])).get("reason", ""))' "$SCRATCH/selection.json")"
      # #10035: the Guard stage does not run for this diff, so a Guard class that reads a changed document as text is not
      # left out of the selection as "run in the guard stage": ask again without --guard-stage-separate
      if [ -z "${PRE_PUSH_SELECTION:-}" ] && timeout 120 python .github/scripts/ci-select.py map-select --map "$mapfile" --event pull_request --base-ref dev           --base "$base" --files-from "$SCRATCH/changed.txt" --out "$SCRATCH/selection-docs.json" > "$SCRATCH/map-select-docs.log" 2>&1; then
        mv "$SCRATCH/selection-docs.json" "$SCRATCH/selection.json"
      fi
    fi
    for suite in darling lite; do
      python .github/scripts/ci-select.py map-keep --selection "$SCRATCH/selection.json" --suite $suite > "$SCRATCH/keep-$suite.txt" 2>&1
      if head -n1 "$SCRATCH/keep-$suite.txt" | grep -qE '^SELECTED [0-9]+$'; then
        # python prints CRLF on Windows: an empty selection is a lone CR line, which is no class name
        while read -r c; do c=${c%$'\r'}; [ -n "$c" ] && { if [ $suite = darling ]; then want_d["$c"]=map; else want_l["$c"]=map; fi; }; done < <(tail -n +2 "$SCRATCH/keep-$suite.txt")
        echo "map: $maplabel, $suite $(head -n1 "$SCRATCH/keep-$suite.txt")"
      elif head -n1 "$SCRATCH/keep-$suite.txt" | grep -q '^FULL'; then
        # #6336: FULL is CI's own answer (a keep-full file changed): CI runs the whole suite, so this is a whole-suite
        # selection, a STOP. It used to fall through to the symbol set here and report GREEN on a few hundred classes.
        full_why="${full_why:-$suite: $(head -n1 "$SCRATCH/keep-$suite.txt" | cut -c1-140)}"
        echo "map: $suite $(head -n1 "$SCRATCH/keep-$suite.txt" | cut -c1-140); the whole suite"
      else
        echo "map: $suite $(head -n1 "$SCRATCH/keep-$suite.txt" | cut -c1-140); symbol set only"; nomap=1
      fi
    done
  fi
fi

# #10035: a diff of documentation files only. CI's docs fast path runs no test for it (decide(): guard_run is false), so the
# Guard stage and the build wait on what the selection holds. The map's own answer says docs_only; with no map (none could be
# fetched, map-select failed, --no-map) ci-select's decide() says it from the changed files, by the same rule CI applies.
docs_only=0
if [ -f "$SCRATCH/selection.json" ]; then
  python -c 'import json, sys; sys.exit(0 if json.load(open(sys.argv[1])).get("docs_only") is True else 1)' "$SCRATCH/selection.json" && docs_only=1
elif [ -s "$SCRATCH/changed.txt" ]; then
  mapfile -t changed_files < "$SCRATCH/changed.txt"
  timeout 120 python .github/scripts/ci-select.py decide --event pull_request "${changed_files[@]}" > "$SCRATCH/decide.json" 2>/dev/null     && python -c 'import json, sys; sys.exit(0 if json.load(open(sys.argv[1])).get("guard_run") is False else 1)' "$SCRATCH/decide.json" && docs_only=1
  [ $docs_only -eq 1 ] && echo "map: documentation-only diff by CI's own file rules (no selection to name a class that reads a document as text)"
fi

# the changed symbols: declarations on +/- lines and hunk headers of the diff, plus added files' type names
STOP='public|private|protected|internal|static|const|readonly|override|virtual|abstract|sealed|async|partial|record|class|enum|interface|struct|event|delegate|function|export|new|return|var|string|int|long|bool|double|void|if|else|while|for|foreach|using|get|set|init|value|true|false|null|this|base|typeof|nameof|default|params|await|switch|case|throw|catch|try|lock|yield|where|select|from|Task|List|Dictionary|Func|Action|Exception|Guid|DateTime|TimeSpan|Equals|ToString|GetHashCode|Dispose|Main'
# #11196: a name is taken only from a line that STARTS with a declaration modifier (after any attributes). The old filter matched
# the word anywhere, so `await WithStoreAsync(async (postgres, _, ct) =>` counted and named its callee. A test project's diff also
# drops its private declarations: a private member is visible only in its own class, so the other test files that name it name
# their own member (WithStoreAsync, SeedAsync, Label and the like, 100 to 190 files each, which filled the cap). A shared helper's
# public or internal member still selects the classes that use it. Product files keep every modifier.
MOD='public|private|protected|internal|static|const|readonly|override|virtual|abstract|sealed|async|partial|record|class|enum|interface|struct|event|delegate|function|export'
diff_lines() { grep -E '^[+-][^+-]' "$1" | sed 's/^[+-]//'; grep -E '^@@' "$1" | sed -E 's/^@@[^@]*@@ ?//'; }
# #14051: a call after `=>` or `=`, or a word of a SQL text, declares nothing, so neither gives a name. A one-line `{ }` body is still read.
# After the first single `=` two things still declare a name: a further declarator (`const int Low = 1, High = 9;`) and a record's
# further property (`record Range(int Low = 1, int High = 9)`). A method's later parameter does not: no test class is found by it.
declared_part() {
  sed -E 's/^[[:space:]]*(\[[^]]*\][[:space:]]*)*//; s/"([^"\\]|\\.)*"//g; s/".*$//; s/=>.*$/=>/' | awk '
    !match($0, /[^=!<>]=([^=>]|$)/) { print; next }
    { kept = substr($0, 1, RSTART + 1); rest = substr($0, RSTART + 2)
      later = (kept ~ /(^|[ \t])record[ \t]/ ? ",[^,=]*[^A-Za-z0-9_,=]" : ",[ \t]*") "[A-Za-z_][A-Za-z0-9_]*[ \t]*=([^=>]|$)"
      while (match(rest, later)) {
        part = substr(rest, RSTART, RLENGTH); rest = substr(rest, RSTART + RLENGTH)
        match(part, /[A-Za-z_][A-Za-z0-9_]*[ \t]*=/); kept = kept " " substr(part, RSTART, RLENGTH)
      }
      print kept }'
}
git diff --no-renames -U0 "$base" HEAD -- '*.cs' '*.js' '*.xaml' ':!Darling/Darling.Tests' ':!Lite.Tests' > "$SCRATCH/diff.txt"
git diff --no-renames -U0 "$base" HEAD -- 'Darling/Darling.Tests/*.cs' 'Lite.Tests/*.cs' > "$SCRATCH/diff-tests.txt"
{ diff_lines "$SCRATCH/diff.txt"; diff_lines "$SCRATCH/diff-tests.txt" | grep -vE "^\s*(\[[^]]*\]\s*)*(($MOD)\s+)*private\b"; } \
  | grep -vE '^\s*(//|\*|/\*)' \
  | grep -E "^\s*(\[[^]]*\]\s*)*($MOD)\b" | declared_part \
  | grep -oE '\b[A-Za-z_][A-Za-z0-9_]*\s*(\(|\{|=|;|=>|<[A-Za-z0-9_, ]*>\s*\()' | sed -E 's/\s*(\(|\{|=|;|=>|<.*)$//' \
  | grep -vE "^($STOP)$" | grep -E '^.{4,}$' > "$SCRATCH/names.txt"
git diff --no-renames --name-only --diff-filter=A "$base" HEAD -- '*.cs' | sed -E 's#.*/##; s/\.xaml\.cs$//; s/\.cs$//' >> "$SCRATCH/names.txt"
sort -u -o "$SCRATCH/names.txt" "$SCRATCH/names.txt"
nnames=$(wc -l < "$SCRATCH/names.txt" | tr -d ' ')
files=""
if [ "$nnames" -gt 0 ]; then
  # one pass: every (test file, symbol) pair; then symbols in ascending order of files named, unioned under the cap
  grep -rwoF --include='*.cs' --exclude-dir=bin --exclude-dir=obj -f "$SCRATCH/names.txt" $TESTDIRS 2>/dev/null | sort -u > "$SCRATCH/pairs.txt"
  awk -F: -v cap="$CAP" -v out="$SCRATCH/files.txt" -v dropped="$SCRATCH/dropped.txt" '
    { n[$2]++; f[$2] = f[$2] SUBSEP $1 }
    END {
      m = 0; for (s in n) { order[++m] = s }
      for (i = 1; i <= m; i++) for (j = i + 1; j <= m; j++) if (n[order[j]] < n[order[i]] || (n[order[j]] == n[order[i]] && order[j] < order[i])) { t = order[i]; order[i] = order[j]; order[j] = t }
      total = 0; stop = 0
      for (i = 1; i <= m; i++) {
        s = order[i]; k = split(f[s], arr, SUBSEP); add = 0
        for (x = 2; x <= k; x++) if (!(arr[x] in seen)) add++
        if (!stop && total + add > cap) stop = 1
        if (stop) { print s " (" n[s] " files)" > dropped; nd++; continue }
        for (x = 2; x <= k; x++) if (!(arr[x] in seen)) { seen[arr[x]] = 1; print arr[x] > out; total++ }
        kept = kept " " s
      }
      printf "symbols: %d named by a test file, %d kept (%d test files):%s\n", m, m - nd, total, kept
    }' "$SCRATCH/pairs.txt" | cut -c1-400
  [ -s "$SCRATCH/dropped.txt" ] && echo "symbols dropped (over the $CAP-file cap, each named by most of the suite): $(tr '\n' ';' < "$SCRATCH/dropped.txt" | cut -c1-300)"
  files=$(cat "$SCRATCH/files.txt" 2>/dev/null)
fi
# #11196: every class of each added or modified test file is selected directly, outside the cap. With a test map, map-select already
# selects them. Without one (no artifact, map-select failed, --no-map) an edited test class was selected only through its own symbols,
# and the private-member skip above removes the names that did it.
changed_tests=$(git diff --no-renames --name-only --diff-filter=AM "$base" HEAD -- 'Darling/Darling.Tests/*.cs' 'Lite.Tests/*.cs')
if [ -n "$changed_tests" ]; then files=$(printf '%s\n%s\n' "$files" "$changed_tests" | sed '/^$/d' | sort -u); fi
if [ -n "$files" ]; then
  # ONE awk pass over the kept files for "<file>\t<namespace>.<class>" (a grep per file is minutes on MSYS)
  echo "$files" | xargs -d '\n' -s 28000 awk '
      FNR == 1 { ns = "" }
      /^namespace[ \t]+[A-Za-z0-9_.]+/ { ns = $2; sub(/[;{].*$/, "", ns) }
      /^[ \t]*(public|internal)?[ \t]*((sealed|static|partial|abstract)[ \t]+)*class[ \t]+[A-Za-z0-9_]+/ {
        for (i = 1; i <= NF; i++) if ($i == "class") { c = $(i + 1); sub(/[^A-Za-z0-9_].*$/, "", c); print FILENAME "\t" (ns == "" ? "" : ns ".") c; break }
      }' 2>/dev/null | sort -u > "$SCRATCH/classes.txt"
  while IFS=$'\t' read -r f full; do
    [ -n "$full" ] || continue
    case "$f" in Lite.Tests/*) want_l["${full##*[.+/]}"]=sym;; *) want_d["${full##*[.+/]}"]=sym;; esac
  done < "$SCRATCH/classes.txt"
fi
# #10035: a documentation-only diff with no class reading a changed file as text needs no build and no test: CI's docs fast path runs none.
if [ $docs_only -eq 1 ] && [ ${#want_d[@]} -eq 0 ] && [ ${#want_l[@]} -eq 0 ]; then
  docs_green="documentation-only diff, no class reads a changed file as text (CI's docs fast path runs no test)"
  if [ $DRY -eq 1 ]; then echo "GATE DRY-RUN: $docs_green: the gate ends GATE GREEN with no build"; exit 0; fi
  echo "GATE GREEN: $docs_green"; exit 0
fi
# 1a. locked-mode restore (#11126): CI restores every project with --locked-mode, and a plain build restores without it, so a
# lock file that no longer matches its package graph (NU1004) built green here and went red in CI. A diff that touches a package
# file runs the restore CI runs. The WPF smoke harness is outside the solution and Windows-only, so CI alone checks it.
if [ $BUILD -eq 1 ] && grep -qE '(^|/)Directory\.Packages\.props$|\.csproj$|(^|/)packages\.lock\.json$' "$SCRATCH/changed.txt"; then
  if [ $DRY -eq 1 ]; then
    echo "restore: would run locked mode (a package file changed)"
  else
    if ! dotnet restore PerformanceMonitor.sln --locked-mode --nologo -v q > "$SCRATCH/restore.log" 2>&1; then
      grep -E 'error NU|error [A-Z]+[0-9]+' "$SCRATCH/restore.log" | sort -u | head -n 10 | cut -c1-200
      echo "If the errors above are NU1004, a lock file is out of step with its package graph: regenerate with 'dotnet restore PerformanceMonitor.sln --force-evaluate' and, on Windows, 'dotnet restore tools/ui-smoke-wpf/UiSmokeWpf.csproj --force-evaluate' (the WPF smoke harness is outside the solution, so the first command does not rewrite its lock file), and commit every packages.lock.json they rewrite. Do not remove --locked-mode: the lock files are the only pin on the transitive closure, and the props diff does not show it moving. Any other error is not a lock file mismatch, and regenerating does not clear it."
      echo "GATE RED: locked-mode restore failed (log $SCRATCH/restore.log)"; exit 1
    fi
    echo "restore: locked mode clean (a package file changed)"
  fi
fi
list_classes() { # list_classes <project> <outfile> [runner filter...]: one full class name per line, from the runner's -list classes/json
  local proj=$1 out=$2; shift 2
  dotnet run --project "$proj" -c Debug --no-build -- -list classes/json "$@" > "$out.raw" 2>&1 || return 1
  python -c '
import json, sys
rows = [l for l in open(sys.argv[1], encoding="utf-8", errors="replace") if l.lstrip().startswith("[")]
names = json.loads(rows[0]) if len(rows) == 1 else []
open(sys.argv[2], "w", encoding="utf-8", newline="\n").write("".join(n + "\n" for n in names))
sys.exit(0 if names else 1)' "$out.raw" "$out"
}

# #11409: PRE_PUSH_SKIP_CLASSES names the classes this machine cannot pass. SCRATCH/skip.txt holds the simple names.
skip_total=0; : > "$SCRATCH/skip.txt"
if [ -n "${PRE_PUSH_SKIP_CLASSES:-}" ]; then
  [ -f "$PRE_PUSH_SKIP_CLASSES" ] || { echo "GATE RED: PRE_PUSH_SKIP_CLASSES is not a file: $PRE_PUSH_SKIP_CLASSES"; exit 1; }
  sed -e 's/\r$//' -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' "$PRE_PUSH_SKIP_CLASSES" | grep -vE '^(#|$)' > "$SCRATCH/skip.txt" || true
fi
skip_gone() { # skip_gone <file of full names or simple names> <out>: the lines whose simple name (split on [.+/]) is listed, one per line, to <out>
  awk 'NR == FNR { skip[$0] = 1; next } { k = $0; sub(/.*[.+\/]/, "", k); if (k in skip) print }' "$SCRATCH/skip.txt" "$1" > "$2"
}
skip_say() { # skip_say <file of removed full names>: the gate's line per removed class, and the running count
  [ -s "$1" ] || return 0
  sed 's/^/not run here (PRE_PUSH_SKIP_CLASSES): /' "$1"
  skip_total=$((skip_total + $(wc -l < "$1" | tr -d ' ')))
}

# 1. build
# A documentation-only diff (#10035) builds only the project that holds a selected class, and runs no Guard stage.
if [ $DRY -eq 0 ] && [ $BUILD -eq 1 ]; then
  projs=("$DARLING" "$LITE")
  if [ $docs_only -eq 1 ]; then projs=(); [ ${#want_d[@]} -gt 0 ] && projs+=("$DARLING"); [ ${#want_l[@]} -gt 0 ] && projs+=("$LITE"); fi
  for p in "${projs[@]}"; do
    if ! dotnet build "$p" -c Debug --nologo -v q > "$SCRATCH/build.log" 2>&1; then
      grep -E 'error [A-Z]+[0-9]+' "$SCRATCH/build.log" | sort -u | head -n 10 | cut -c1-200
      echo "GATE RED: build of $p failed (log $SCRATCH/build.log)"; exit 1
    fi
  done
  echo "build: ${#projs[@]} test project(s) built (Debug)"
fi

# 2. the whole Guard stage of both suites, as CI's guard-tests job runs it
if [ $docs_only -eq 1 ]; then
  echo "guard: skipped, documentation-only diff (CI's docs fast path runs no Guard stage)"
elif [ $DRY -eq 0 ]; then
  echo "guard: Stage=Guard of both suites"
  # #11409: a listed class in the Guard trait is left out with the runner's -class- (the full name, from the Guard listing)
  for suite in darling lite; do
    if [ $suite = darling ]; then proj=$DARLING; else proj=$LITE; fi
    gx=()
    if [ -s "$SCRATCH/skip.txt" ]; then
      if list_classes "$proj" "$SCRATCH/guardall-$suite.txt" -trait Stage=Guard; then
        skip_gone "$SCRATCH/guardall-$suite.txt" "$SCRATCH/guardskip-$suite.txt"
        skip_say "$SCRATCH/guardskip-$suite.txt"
        while IFS= read -r c; do gx+=(-class- "$c"); done < "$SCRATCH/guardskip-$suite.txt"
      else
        # the stage fails open: with no listing there is no full name to exclude, so a listed Guard class runs here
        echo "PRE_PUSH_SKIP_CLASSES: the Guard listing of $suite failed, so listed Guard classes run in this stage"
      fi
    fi
    run_suite "guard-$suite" "Stage=Guard" "$proj" -trait Stage=Guard -failSkips "${gx[@]}"
  done
fi

# #5868: the runner's -class filter takes a full name, and a simple name matches nothing (Total: 0, exit 0), so every
# selected name is resolved against the build's own class listing, keyed by the simple name split on [.+/] as
# test-map.py, ci-select.py and run-darling-pg-shard.ps1 key it. A name with no test class in the listing (a helper
# class of a symbol file, a class the map holds but this build no longer has) is counted, not run.
declare -A sel_n=() miss_n=() list_failed=(); resolved=1; guard_out=""
for suite in darling lite; do
  if [ $suite = darling ]; then proj=$DARLING; keys=("${!want_d[@]}"); else proj=$LITE; keys=("${!want_l[@]}"); fi
  : > "$SCRATCH/keys-$suite.txt"; : > "$SCRATCH/selected-$suite.txt"; : > "$SCRATCH/unlisted-$suite.txt"
  sel_n[$suite]=0; miss_n[$suite]=0
  [ ${#keys[@]} -gt 0 ] || continue
  printf '%s\n' "${keys[@]}" | sort > "$SCRATCH/keys-$suite.txt"
  if ! list_classes "$proj" "$SCRATCH/listing-$suite.txt"; then
    if [ $DRY -eq 1 ]; then
      # no Debug build to list: the batches below are cut from the simple names, so their lengths run short
      resolved=0; cp "$SCRATCH/keys-$suite.txt" "$SCRATCH/selected-$suite.txt"
    else
      list_failed[$suite]=1
      echo "  [classes-$suite] the class listing of $proj failed (log $SCRATCH/listing-$suite.txt.raw)"
      red+=("classes-$suite class listing failed (log $SCRATCH/listing-$suite.txt.raw)")
    fi
  else
    awk -v miss="$SCRATCH/unlisted-$suite.txt" '
      NR == FNR { want[$0] = 1; next }
      { k = $0; sub(/.*[.+\/]/, "", k); if (k in want) { print; hit[k] = 1 } }
      END { for (w in want) if (!(w in hit)) print w > miss }' "$SCRATCH/keys-$suite.txt" "$SCRATCH/listing-$suite.txt" \
      | sort -u > "$SCRATCH/selected-$suite.txt"
    # #5894: stage 2 ran every Stage=Guard class of the suite, so one named by a changed symbol must not run again
    : > "$SCRATCH/guardlist-$suite.txt"
    if [ $docs_only -eq 0 ] && list_classes "$proj" "$SCRATCH/guardlist-$suite.txt" -trait Stage=Guard && [ -s "$SCRATCH/guardlist-$suite.txt" ]; then
      grep -vxFf "$SCRATCH/guardlist-$suite.txt" "$SCRATCH/selected-$suite.txt" > "$SCRATCH/selected-$suite.nog" || true
      guard_out="$guard_out $suite $(( $(wc -l < "$SCRATCH/selected-$suite.txt") - $(wc -l < "$SCRATCH/selected-$suite.nog") ))"
      mv "$SCRATCH/selected-$suite.nog" "$SCRATCH/selected-$suite.txt"
    fi
  fi
  sel_n[$suite]=$(wc -l < "$SCRATCH/selected-$suite.txt" | tr -d ' ')
  miss_n[$suite]=$(wc -l < "$SCRATCH/unlisted-$suite.txt" | tr -d ' ')
done
[ -n "$guard_out" ] && echo "guard-stage classes left out of the selection (stage 2 ran them):$guard_out"
echo "classes: darling ${sel_n[darling]}, lite ${sel_n[lite]} (selected names: darling ${#want_d[@]}, lite ${#want_l[@]}; symbols: $nnames candidates; lists in $SCRATCH)"
if [ $resolved -eq 0 ]; then
  echo "classes: not resolved, no Debug build to list (simple names; build once for the real batches)"
elif [ $((miss_n[darling] + miss_n[lite])) -gt 0 ]; then
  echo "unlisted: darling ${miss_n[darling]}, lite ${miss_n[lite]} selected names are no test class of this build (e.g. $(cat "$SCRATCH/unlisted-darling.txt" "$SCRATCH/unlisted-lite.txt" | sort | head -n 5 | tr '\n' ' ' | cut -c1-160))"
fi

# #5868: the laptop never runs a full suite, so a selection the size of the suite is a STOP, never a GREEN.
stop=0; stop_why=""
if [ "${sel_n[darling]}" -gt "$MAXC" ] || [ "${sel_n[lite]}" -gt "$MAXC" ]; then stop=1; stop_why="over PRE_PUSH_MAX_CLASSES=$MAXC in one project"; fi
# #6336: CI's FULL answer is the whole suite whatever size the symbol set is
if [ -n "$full_why" ]; then stop=1; stop_why="CI's test map answers FULL ($full_why)"; fi

# #11366: the map was wanted and none could be used (none fetched or cached, map-select failed). The symbol set alone misses the
# classes that reach a change through a caller and the sweeps that read a folder as text, so a diff of anything but tests and
# documents must not end in GATE GREEN. Test files are the paths CI's _TEST_PROJECT_FILE matches plus the script tests; what is left
# is asked of decide(), which calls a diff of documents only the same way CI does. --no-map is the caller's own choice: no STOP.
nomap_stop=0
if [ $nomap -eq 1 ] && [ $docs_only -eq 0 ]; then
  grep -vE '(^|/)[^/]*Tests/|^\.github/scripts/tests/' "$SCRATCH/changed.txt" > "$SCRATCH/changed-src.txt"
  if [ -s "$SCRATCH/changed-src.txt" ]; then
    mapfile -t src_files < "$SCRATCH/changed-src.txt"
    if ! { timeout 120 python .github/scripts/ci-select.py decide --event pull_request "${src_files[@]}" > "$SCRATCH/decide-src.json" 2>/dev/null \
        && python -c 'import json, sys; sys.exit(0 if json.load(open(sys.argv[1])).get("guard_run") is False else 1)' "$SCRATCH/decide-src.json"; }; then
      nomap_stop=1
    fi
  fi
fi

# #11389: a whole-suite STOP still runs the most specific classes it can, capped per suite: ci-select's stop-subset (a changed test
# file's classes, the map's text-pattern classes, the map's classes that cover a changed product file, the symbol classes). It takes
# the place of the whole-suite selection below, resolved against the build's own class listing like any selection. The no-map STOP
# (nomap_stop, without a size or FULL stop) keeps running its symbol set as before.
SUBCAP=${PRE_PUSH_STOP_SUBSET_CAP:-25}; subset_on=0; declare -A sub_n=([darling]=0 [lite]=0)
if [ $stop -eq 1 ] && [ "$SUBCAP" -gt 0 ]; then
  if timeout 300 python .github/scripts/ci-select.py stop-subset --base "$base" --cap "$SUBCAP" ${mapfile:+--map "$mapfile"} > "$SCRATCH/subset.tsv" 2> "$SCRATCH/subset.log"; then
    subset_on=1
    for suite in darling lite; do
      if [ $suite = darling ]; then proj=$DARLING; else proj=$LITE; fi
      awk -F'\t' -v s=$suite '$1 == s { sub(/\r$/, "", $2); print $2 }' "$SCRATCH/subset.tsv" | sort -u > "$SCRATCH/keys-$suite.txt"
      # the subset replaces the suite's selection and its unlisted names
      : > "$SCRATCH/selected-$suite.txt"; : > "$SCRATCH/unlisted-$suite.txt"
      if [ -s "$SCRATCH/keys-$suite.txt" ]; then
        # #11395: a suite whose own selection was empty was never listed, and a bare name matches no class of the runner's -class
        # filter (a run of no test, RED by #11349). List it now, as the selection above does. A listing that failed there is already RED.
        if [ ! -s "$SCRATCH/listing-$suite.txt" ] && [ -z "${list_failed[$suite]:-}" ] && ! list_classes "$proj" "$SCRATCH/listing-$suite.txt"; then
          if [ $DRY -eq 1 ]; then
            resolved=0; cp "$SCRATCH/keys-$suite.txt" "$SCRATCH/selected-$suite.txt"
          else
            list_failed[$suite]=1
            echo "  [classes-$suite] the class listing of $proj failed (log $SCRATCH/listing-$suite.txt.raw)"
            red+=("classes-$suite class listing failed (log $SCRATCH/listing-$suite.txt.raw)")
          fi
        elif [ -s "$SCRATCH/listing-$suite.txt" ]; then
          # a key with no class in the listing is counted as unlisted, never run as a bare name
          awk -v miss="$SCRATCH/unlisted-$suite.txt" '
            NR == FNR { want[$0] = 1; next }
            { k = $0; sub(/.*[.+\/]/, "", k); if (k in want) { print; hit[k] = 1 } }
            END { for (w in want) if (!(w in hit)) print w > miss }' "$SCRATCH/keys-$suite.txt" "$SCRATCH/listing-$suite.txt" | sort -u > "$SCRATCH/selected-$suite.txt"
        fi
      fi
      sub_n[$suite]=$(wc -l < "$SCRATCH/selected-$suite.txt" | tr -d ' ')
      miss_n[$suite]=$(wc -l < "$SCRATCH/unlisted-$suite.txt" | tr -d ' ')
    done
    if [ $resolved -eq 1 ] && [ $((miss_n[darling] + miss_n[lite])) -gt 0 ]; then
      echo "stop subset unlisted: darling ${miss_n[darling]}, lite ${miss_n[lite]} names are no test class of this build, not run (e.g. $(cat "$SCRATCH/unlisted-darling.txt" "$SCRATCH/unlisted-lite.txt" | sort | head -n 5 | tr '\n' ' ' | cut -c1-160))"
    fi
    grep -E '^stop-subset: (darling|lite) ' "$SCRATCH/subset.log" | cut -c1-200
  else
    echo "stop subset: ci-select stop-subset failed (log $SCRATCH/subset.log); the gate stops with the Guard stage only"
  fi
fi

# #14113: a diff that adds an MCP tool runs the suite's Covers=AllMcpTools classes, whatever the selection is. They leave the
# selection, so none runs twice.
tool_suites=()
adds_tool() { git diff --no-renames -U0 "$base" HEAD -- "$@" | grep -E '^\+' | grep -F '[McpServerTool(Name =' > /dev/null; }
adds_tool 'Darling/*.cs' ':!Darling/Darling.Tests' && tool_suites+=(darling)
adds_tool 'Lite/*.cs' && tool_suites+=(lite)
for suite in ${tool_suites[@]+"${tool_suites[@]}"}; do
  if [ $suite = darling ]; then proj=$DARLING; else proj=$LITE; fi
  if ! list_classes "$proj" "$SCRATCH/alltools-$suite.txt" -trait Covers=AllMcpTools; then
    rm -f "$SCRATCH/alltools-$suite.txt"
    if [ $DRY -eq 0 ]; then
      echo "  [alltools-$suite] no class of $proj was listed for Covers=AllMcpTools (log $SCRATCH/alltools-$suite.txt.raw)"
      red+=("alltools-$suite class listing failed (log $SCRATCH/alltools-$suite.txt.raw)")
    fi
    continue
  fi
  grep -vxFf "$SCRATCH/alltools-$suite.txt" "$SCRATCH/selected-$suite.txt" > "$SCRATCH/selected-$suite.rest" || true
  mv "$SCRATCH/selected-$suite.rest" "$SCRATCH/selected-$suite.txt"
  skip_gone "$SCRATCH/alltools-$suite.txt" "$SCRATCH/skiptools-$suite.txt"
  if [ -s "$SCRATCH/skiptools-$suite.txt" ]; then
    grep -vxFf "$SCRATCH/skiptools-$suite.txt" "$SCRATCH/alltools-$suite.txt" > "$SCRATCH/alltools-$suite.kept" || true
    mv "$SCRATCH/alltools-$suite.kept" "$SCRATCH/alltools-$suite.txt"
    skip_say "$SCRATCH/skiptools-$suite.txt"
  fi
done

# #11409: the classes this machine cannot pass are dropped from the final selection (the symbol and map selection above, or the stop
# subset that replaced it), matched on the simple name, so what the batches below run and class-counts.txt reports leave them out
if [ -s "$SCRATCH/skip.txt" ]; then
  for suite in darling lite; do
    skip_gone "$SCRATCH/selected-$suite.txt" "$SCRATCH/skipsel-$suite.txt"
    if [ -s "$SCRATCH/skipsel-$suite.txt" ]; then
      grep -vxFf "$SCRATCH/skipsel-$suite.txt" "$SCRATCH/selected-$suite.txt" > "$SCRATCH/selected-$suite.kept" || true
      mv "$SCRATCH/selected-$suite.kept" "$SCRATCH/selected-$suite.txt"
      skip_say "$SCRATCH/skipsel-$suite.txt"
    fi
  done
fi
if [ $skip_total -gt 0 ]; then
  echo "PRE_PUSH_SKIP_CLASSES: $skip_total listed class(es) not run here (run them on a desktop or in CI)"
fi
if [ $skip_total -gt 0 ] || [ ${#tool_suites[@]} -gt 0 ]; then
  # every count the gate prints below is the classes that ran: recount the kept selection (the stop subset's, or the whole one's)
  for suite in darling lite; do
    kept=$(wc -l < "$SCRATCH/selected-$suite.txt" | tr -d ' ')
    if [ $subset_on -eq 1 ]; then sub_n[$suite]=$kept; else sel_n[$suite]=$kept; fi
  done
fi

# batches cut by the length of their -class arguments, under the command-line limit (32,767 characters on Windows)
for suite in darling lite; do
  rm -f "$SCRATCH"/batch-$suite-*.txt
  [ -s "$SCRATCH/selected-$suite.txt" ] || continue
  awk -v budget="$BUDGET" -v pre="$SCRATCH/batch-$suite-" '
    BEGIN { b = 1 }
    { cost = length("-class") + 1 + length($0) + 1
      if (n > 0 && len + cost > budget) { close(pre b ".txt"); b++; len = 0; n = 0 }
      print > (pre b ".txt"); len += cost; n++ }' "$SCRATCH/selected-$suite.txt"
done
nbatch=0; declare -a result_pairs=()
run_batches() { # run_batches <suite> <project>: every batch of the suite, even after one fails
  local suite=$1 proj=$2 i nb f c len x; local -a names args
  nb=$(ls "$SCRATCH"/batch-$suite-*.txt 2>/dev/null | wc -l | tr -d ' ')
  for ((i = 1; i <= nb; i++)); do
    f="$SCRATCH/batch-$suite-$i.txt"; mapfile -t names < "$f"; args=(); len=0
    for c in "${names[@]}"; do args+=(-class "$c"); len=$((len + 8 + ${#c})); done
    nbatch=$((nbatch + 1))
    if [ $DRY -eq 1 ]; then
      echo "  [classes-$suite] batch $i of $nb: ${#names[@]} classes, $len characters of -class arguments"
    else
      # #11349: the runner's own results (xUnit XML, one test element per test with its class and result) give every class's
      # counts, so nobody reruns the classes one by one to show each ran; class_report reads them after the batches
      x="$SCRATCH/results-classes-$suite-$i.xml"; result_pairs+=("$f" "$x")
      run_suite "classes-$suite-$i" "batch $i of $nb (${#names[@]} classes)" "$proj" "${args[@]}" -result-xml "$x"
    fi
  done
}

run_all_tools() { # run_all_tools: the Covers=AllMcpTools classes of each suite whose app got a tool (#14113)
  local suite proj f x n was started c; local -a names args
  for suite in ${tool_suites[@]+"${tool_suites[@]}"}; do
    if [ $suite = darling ]; then proj=$DARLING; else proj=$LITE; fi
    f="$SCRATCH/alltools-$suite.txt"; n=its; [ -f "$f" ] && n=$(wc -l < "$f" | tr -d ' ')
    if [ $DRY -eq 1 ]; then
      echo "all-tools classes: $suite would run $n Covers=AllMcpTools classes (the diff adds an MCP tool)"; continue
    fi
    [ -f "$f" ] || continue # its listing failed, which is already RED
    if [ "$n" -eq 0 ]; then echo "all-tools classes: $suite 0 run, all listed in PRE_PUSH_SKIP_CLASSES"; continue; fi
    mapfile -t names < "$f"; args=(); for c in "${names[@]}"; do args+=(-class "$c"); done
    x="$SCRATCH/results-alltools-$suite.xml"; result_pairs+=("$f" "$x"); was=${#red[@]}; started=$SECONDS
    run_suite "alltools-$suite" "Covers=AllMcpTools ($n classes)" "$proj" "${args[@]}" -result-xml "$x"
    echo "all-tools classes: $suite $n $([ ${#red[@]} -eq $was ] && echo passed || echo FAILED) in $((SECONDS - started)) s (the diff adds an MCP tool)"
  done
}

# #11349: one line per selected class (full name, passed, failed, skipped) in a file under the gate's log folder, summed from the
# batches' result XML by element and attribute. Standard output gets the path, each class with a failure, each class that ran no
# test at all (RED, as a batch with Total: 0 is, #5868) and an info line for a class whose tests were all skipped (a timing harness
# without its variable). A class that passed has no line. A failure and a no-test kind print at most 25 lines each (a batch that ran
# nothing would name every class of it) and the info kind five, since the live classes skip without a rig: the file holds them all.
class_report() {
  local file="$SCRATCH/class-counts.txt" report
  # the path is printed from here: python on Windows would show its own spelling of $SCRATCH
  report=$(python -c '
import os, re, sys, xml.etree.ElementTree as ET
sys.stdout.reconfigure(newline="\n")
out, none_out = sys.argv[1], sys.argv[2]
pairs = list(zip(sys.argv[3::2], sys.argv[4::2]))
counts, missing = {}, []
for names_file, xml_file in pairs:
    names = [l.strip() for l in open(names_file, encoding="utf-8") if l.strip()]
    try:
        root = ET.parse(xml_file).getroot()
    except (OSError, ET.ParseError):
        missing.append(xml_file)
        continue
    batch = {n: [0, 0, 0] for n in names}
    for t in root.iter("test"):
        slot = {"Pass": 0, "Fail": 1, "Skip": 2}.get(t.get("result"))
        if slot is not None and t.get("type") in batch:
            batch[t.get("type")][slot] += 1
    counts.update(batch)
with open(out, "w", encoding="utf-8", newline="\n") as f:
    for n in sorted(counts):
        f.write("%s passed=%d failed=%d skipped=%d\n" % ((n,) + tuple(counts[n])))
none = [n for n in sorted(counts) if counts[n] == [0, 0, 0]]
open(none_out, "w", encoding="utf-8", newline="\n").write("".join(n + "\n" for n in none))
tot = [sum(c[i] for c in counts.values()) for i in range(3)]
print("(%d classes: %d passed, %d failed, %d skipped)" % (len(counts), tot[0], tot[1], tot[2]))
def show(label, rows, cap):
    for r in rows[:cap]:
        print("  [class-counts] " + label + r)
    if len(rows) > cap:
        print("  [class-counts] ... %d more of: %s, see the file" % (len(rows) - cap, label.strip(": ")))
show_re = os.environ.get("PRE_PUSH_SHOW_CLASSES")
if show_re:
    try:
        hit = [n for n in sorted(counts) if re.search(show_re, n)]
    except re.error as e:
        print("  [class-counts] PRE_PUSH_SHOW_CLASSES is not a valid regex: %s" % e)
        hit = None
    if hit is not None:
        for n in hit:
            print("  [class-counts] %s passed=%d failed=%d skipped=%d" % ((n,) + tuple(counts[n])))
        if not hit:
            print("  [class-counts] not selected: " + show_re)
show("FAILED: ", ["%s: %d passed, %d failed, %d skipped" % ((n,) + tuple(counts[n])) for n in sorted(counts) if counts[n][1] > 0], 25)
show("RAN NO TEST: ", none, 25)
# the live classes skip without a rig and are dozens of lines on a gate run with no SQL Server, so this kind prints five
show("info, all skipped: ", ["%s: %d skipped" % (n, counts[n][2]) for n in sorted(counts) if counts[n][0] == 0 and counts[n][1] == 0 and counts[n][2] > 0], 5)
for m in missing:
    print("  [class-counts] no results file %s (its run ended before writing one)" % m)
' "$file" "$SCRATCH/class-none.txt" "${result_pairs[@]}")
  echo "class counts: $file $(printf '%s\n' "$report" | head -n 1)"
  printf '%s\n' "$report" | tail -n +2
  if [ -s "$SCRATCH/class-none.txt" ]; then
    red+=("class-counts $(wc -l < "$SCRATCH/class-none.txt" | tr -d ' ') selected class(es) ran no test (e.g. $(head -n 1 "$SCRATCH/class-none.txt" | tr -d '\r'); list in $file)")
  fi
}

stopline="GATE STOP: selection is the whole suite (darling ${sel_n[darling]}, lite ${sel_n[lite]}): run the brief's classes; CI decides"
if [ -n "$full_why" ]; then stopline="GATE STOP: selection is the whole suite (CI's map answers FULL): run the brief's classes; CI decides"; fi
nomap_line="GATE STOP: no test map, so callers of the changed files and file-set sweeps were not selected; run the brief's classes, CI decides"
if [ $DRY -eq 1 ]; then
  sed 's/^/  darling: /' "$SCRATCH/selected-darling.txt"
  sed 's/^/  lite: /' "$SCRATCH/selected-lite.txt"
  run_batches darling "$DARLING"; run_batches lite "$LITE"; run_all_tools
  if [ $stop -eq 1 ]; then echo "$stopline ($stop_why; dry run, nothing built or run)"; exit 3; fi
  if [ $nomap_stop -eq 1 ]; then echo "$nomap_line (dry run, nothing built or run)"; exit 3; fi
  echo "GATE DRY-RUN: nothing built or run"; exit 0
fi
# a red Guard stage or listing already decides the gate; a STOP runs no selected class but its stop subset (#11389)
if [ ${#red[@]} -eq 0 ] && { [ $stop -eq 0 ] || [ $subset_on -eq 1 ]; }; then
  run_batches darling "$DARLING"; run_batches lite "$LITE"
fi
# #14113: these run after a red as well, so one run names every place a new tool still needs an entry
run_all_tools
[ ${#result_pairs[@]} -gt 0 ] && class_report

if [ ${#red[@]} -gt 0 ]; then echo "GATE RED: ${red[*]}"; exit 1; fi
if [ $stop -eq 1 ]; then
  if [ $subset_on -eq 1 ]; then
    echo "stop subset: darling ${sub_n[darling]}, lite ${sub_n[lite]} classes passed (cap $SUBCAP per suite, PRE_PUSH_STOP_SUBSET_CAP)"
    echo "$stopline ($stop_why; only the stop subset ran; logs $SCRATCH)"
  else
    echo "$stopline ($stop_why; no selected class ran; logs $SCRATCH)"
  fi
  exit 3
fi
# #11366: after RED and the whole-suite STOP, so a red wins; the symbol set's classes above did run
if [ $nomap_stop -eq 1 ]; then echo "$nomap_line"; exit 3; fi
if [ $docs_only -eq 1 ]; then echo "GATE GREEN: documentation-only diff, no Guard stage, and ${sel_n[darling]}+${sel_n[lite]} classes that read a changed file as text in $nbatch batches passed (logs $SCRATCH)"; exit 0; fi
echo "GATE GREEN: guard stage of both suites and ${sel_n[darling]}+${sel_n[lite]} selected classes in $nbatch batches passed (logs $SCRATCH)"; exit 0
