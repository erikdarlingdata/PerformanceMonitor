#!/usr/bin/env bash
# pre-push-test.sh: behavior tests of .github/scripts/pre-push.sh (#5868). Run from the repository root:
#   bash .github/scripts/tests/pre-push-test.sh
# Each case copies the gate into a throwaway git repository, puts a fake `dotnet` first on PATH (it lists the classes
# it is told to, prints the Total it is told to, and records every call), hands the gate a test-map selection through
# PRE_PUSH_SELECTION, and checks the gate's last line, its exit code and the calls it made. No real build or test run.
# CI does not run this file; run it after any change to pre-push.sh. Needs bash, git and python. PRE_PUSH_TEST_GATE
# names another copy of the gate to test (to watch a reverted fix fail).
set -uo pipefail
src=$(git rev-parse --show-toplevel) || exit 1
work=$(mktemp -d "${TMPDIR:-/tmp}/pre-push-test.XXXXXX")
fails=0
unset PRE_PUSH_MAP

# the fake dotnet: `build` passes; `run` answers -list from FAKE_LIST_<suite>, -trait with FAKE_GUARD_TOTAL and -class
# with FAKE_CLASS_TOTAL, and appends its argument list (after --) to FAKE_LOG
mkdir -p "$work/bin"
cat > "$work/bin/dotnet" <<'FAKE'
#!/usr/bin/env bash
[ "$1" = build ] && { echo "build $2" >> "$FAKE_LOG"; exit 0; }
suite=darling; case "$*" in *Lite.Tests*) suite=lite;; esac
while [ $# -gt 0 ] && [ "$1" != -- ]; do shift; done; shift
# #11349: a -class run is told where to write the runner's XML (-result-xml <file>); the pair is left out of the logged
# call, so the call checks stay about the classes, and is recorded in $FAKE_LOG.xml
shown=(); xml=""; reqs=(); prev=""
for a in "$@"; do
  if [ "$prev" = -result-xml ]; then xml=$a; prev=$a; continue; fi
  [ "$a" = -result-xml ] || shown+=("$a")
  [ "$prev" = -class ] && reqs+=("$a")
  prev=$a
done
echo "$suite ${shown[*]}" >> "$FAKE_LOG"
if [ -n "$xml" ]; then
  echo "$suite $xml" >> "$FAKE_LOG.xml"
  # one test element per test of each requested class, like the real runner: FAKE_RESULTS holds "<suite> <class> <result> <count>"
  # lines (no such line: the class ran no test); without FAKE_RESULTS every requested class runs one passing test
  { echo '<assemblies><assembly name="Fake.Tests.dll">'
    for c in "${reqs[@]}"; do
      if [ -n "${FAKE_RESULTS:-}" ]; then
        awk -v s="$suite" -v c="$c" '$1 == s && $2 == c { for (i = 0; i < $4; i++) printf "<test type=\"%s\" method=\"M%d\" result=\"%s\" />\n", c, i, $3 }' "$FAKE_RESULTS"
      else
        printf '<test type="%s" method="M0" result="Pass" />\n' "$c"
      fi
    done
    echo '</assembly></assemblies>'; } > "$xml"
fi
case "$1" in
  -list) case "$*" in
           *"-trait Stage=Guard"*) g="FAKE_GUARD_LIST_${suite^^}"; [ -n "${!g:-}" ] && cat "${!g}";;
           *"-trait Covers=AllMcpTools"*) t="FAKE_TOOL_LIST_${suite^^}"; [ -n "${!t:-}" ] && cat "${!t}";;
           *) if [ $suite = darling ]; then cat "$FAKE_LIST_DARLING"; else cat "$FAKE_LIST_LITE"; fi;;
         esac;;
  -trait) echo "  Fake.Tests  Total: ${FAKE_GUARD_TOTAL:-7}, Errors: 0, Failed: 0";;
  -class) echo "  Fake.Tests  Total: ${FAKE_CLASS_TOTAL:-3}, Errors: 0, Failed: 0"; exit "${FAKE_CLASS_RC:-0}";;
esac
exit 0
FAKE
chmod +x "$work/bin/dotnet"
# the fake gh: no GitHub login, so the nightly run list is empty and nothing downloads (#11366); keeps the cases off the network
printf '#!/usr/bin/env bash\nexit 1\n' > "$work/bin/gh"; chmod +x "$work/bin/gh"

# a repository with the gate, both test folders, and one commit past origin/dev that changes no .cs file
repo="$work/repo"
mkdir -p "$repo/.github/scripts" "$repo/Darling/Darling.Tests" "$repo/Lite.Tests"
cp "${PRE_PUSH_TEST_GATE:-$src/.github/scripts/pre-push.sh}" "$repo/.github/scripts/pre-push.sh"
cp "$src/.github/scripts/ci-select.py" "$repo/.github/scripts/"
# ci-select's decide() reads these (the gate asks it whether a diff is documentation-only when it has no map, #10035)
mkdir -p "$repo/.github/workflows"
cp "$src/.github/workflows/build.yml" "$repo/.github/workflows/"
cp "$src/.github/darling-paths-filter.yml" "$src/.github/lite-paths-filter.yml" "$src/.github/darling-tree-paths-filter.yml" "$repo/.github/"
echo 'namespace Darling.Tests; public class AlphaTests { }' > "$repo/Darling/Darling.Tests/AlphaTests.cs"
echo 'namespace Lite.Tests; public class BetaTests { }' > "$repo/Lite.Tests/BetaTests.cs"
g() { git -C "$repo" -c user.name=pre-push-test -c user.email=pre-push-test@example.invalid "$@"; }
g init -q && g add -A && g commit -qm base && g update-ref refs/remotes/origin/dev HEAD
echo change > "$repo/notes.txt"; g add notes.txt && g commit -qm change

# run_gate <case> <selection json> <darling listing json> <lite listing json> [args...]: the gate's output in $out, exit in $rc
# NO_SEL=1 leaves PRE_PUSH_SELECTION empty, so the gate looks for a map itself (#11366); CACHE_DIR names another cache
run_gate() {
  local name=$1; shift
  printf '%s\n' "$1" > "$work/$name-selection.json"
  printf '%s\n' "$2" > "$work/$name-list-darling.json"
  printf '%s\n' "$3" > "$work/$name-list-lite.json"
  shift 3
  local sel="$work/$name-selection.json"; [ -n "${NO_SEL:-}" ] && sel=""
  : > "$work/$name-calls.log"; rm -f "$work/$name-calls.log.xml"
  out=$(cd "$repo" && PATH="$work/bin:$PATH" FAKE_LOG="$work/$name-calls.log" \
    FAKE_LIST_DARLING="$work/$name-list-darling.json" FAKE_LIST_LITE="$work/$name-list-lite.json" \
    PRE_PUSH_SELECTION="$sel" PRE_PUSH_CACHE="${CACHE_DIR:-$work/cache}" bash .github/scripts/pre-push.sh "$@" 2>&1)
  rc=$?
  calls="$work/$name-calls.log"
}
check() { # check <case> <description> <condition result 0/1>
  if [ "$3" -eq 0 ]; then echo "PASS $1: $2"; else echo "FAIL $1: $2"; printf "%s
" "$out" | tail -n 6 | sed "s/^/    /"; [ -s "${calls:-/dev/null}" ] && sed "s/^/    call: /" "$calls" | head -n 8; fails=$((fails + 1)); fi
}
last() { printf '%s\n' "$out" | tail -n 1; }

sel_small='{"full": false, "selected": {"darling": ["AlphaTests", "NestedTests", "HelperOnly"], "lite": ["BetaTests"]}}'
list_d='["Darling.Tests.AlphaTests", "Darling.Tests.Outer+NestedTests", "Darling.Tests.UnselectedTests"]'
list_l='["Lite.Tests.BetaTests"]'

# 1. the defect: every selected-class batch reports Total: 0 and exits 0. The gate must be RED and name the batch.
FAKE_CLASS_TOTAL=0 run_gate zero "$sel_small" "$list_d" "$list_l" --skip-build
check zero "exit 1" $([ $rc -eq 1 ]; echo $?)
check zero "last line is GATE RED" $(last | grep -q '^GATE RED: '; echo $?)
check zero "names the batch and its class count" $(printf '%s\n' "$out" | grep -qF '[classes-darling-1] batch 1 of 1 (2 classes) ran 0 tests'; echo $?)

# 2. the control: the same selection with real totals is GREEN, and the runner gets full names, nested ones included
FAKE_CLASS_TOTAL=3 run_gate green "$sel_small" "$list_d" "$list_l" --skip-build
check green "exit 0 and GATE GREEN" $([ $rc -eq 0 ] && last | grep -q '^GATE GREEN: '; echo $?)
check green "darling batch is the two full names" $(grep -qxF 'darling -class Darling.Tests.AlphaTests -class Darling.Tests.Outer+NestedTests' "$calls"; echo $?)
check green "lite batch is the full name" $(grep -qxF 'lite -class Lite.Tests.BetaTests' "$calls"; echo $?)
check green "the helper class is counted as unlisted, not run" $(printf '%s\n' "$out" | grep -q '^unlisted: darling 1, lite 0 '; echo $?)

# 2b. #11349: each batch is told to write the runner's XML, and a class that passed adds no line to standard output
check green "every class batch got a -result-xml path (one darling, one lite)" $([ "$(grep -c . "$calls.xml" 2>/dev/null)" -eq 2 ]; echo $?)
check green "a class that passed adds no class-counts line" $(! printf '%s\n' "$out" | grep -q '^  \[class-counts\]'; echo $?)
cc=$(printf '%s\n' "$out" | sed -n 's/^class counts: \(.*\) ([0-9]* classes: .*/\1/p')
check green "the gate names the per-class file" $([ -n "$cc" ] && [ -f "$cc" ]; echo $?)
check green "the file holds each run class once with its counts" $([ "$(sort "$cc" | tr '\n' '|')" = 'Darling.Tests.AlphaTests passed=1 failed=0 skipped=0|Darling.Tests.Outer+NestedTests passed=1 failed=0 skipped=0|Lite.Tests.BetaTests passed=1 failed=0 skipped=0|' ]; echo $?)

# 2c. #11349: counts per class. Alpha has 5 passed, 1 failed and 2 skipped tests, so the runner exits 1 as it does for a failed test.
# The file holds each class's counts, standard output names the class with the failure, and the gate is RED by the exit code
printf '%s\n' 'darling Darling.Tests.AlphaTests Pass 5' 'darling Darling.Tests.AlphaTests Fail 1' 'darling Darling.Tests.AlphaTests Skip 2' \
  'darling Darling.Tests.Outer+NestedTests Pass 3' 'lite Lite.Tests.BetaTests Pass 2' > "$work/results-counts.txt"
FAKE_RESULTS="$work/results-counts.txt" FAKE_CLASS_RC=1 run_gate counts "$sel_small" "$list_d" "$list_l" --skip-build
cc=$(printf '%s\n' "$out" | sed -n 's/^class counts: \(.*\) ([0-9]* classes: .*/\1/p')
check counts "the gate names the per-class file with the summed counts" $(printf '%s\n' "$out" | grep -qF '(3 classes: 10 passed, 1 failed, 2 skipped)'; echo $?)
check counts "the file holds the right counts per class" $([ -f "$cc" ] && [ "$(sort "$cc" | tr '\n' '|')" = 'Darling.Tests.AlphaTests passed=5 failed=1 skipped=2|Darling.Tests.Outer+NestedTests passed=3 failed=0 skipped=0|Lite.Tests.BetaTests passed=2 failed=0 skipped=0|' ]; echo $?)
check counts "the class with a failure has its own line" $(printf '%s\n' "$out" | grep -qxF '  [class-counts] FAILED: Darling.Tests.AlphaTests: 5 passed, 1 failed, 2 skipped'; echo $?)
check counts "no line for a class that passed" $(! printf '%s\n' "$out" | grep '^  \[class-counts\]' | grep -qE 'Outer\+NestedTests|BetaTests'; echo $?)
check counts "GATE RED (the runner's exit code)" $([ $rc -eq 1 ] && last | grep -q '^GATE RED: '; echo $?)

# 2d. #11349: a class that ran no test at all (here the nested class) is named and turns the gate RED, though every batch's
# own total is above 0 and the runner exits 0, as a batch with Total: 0 does (#5868)
printf '%s\n' 'darling Darling.Tests.AlphaTests Pass 2' 'lite Lite.Tests.BetaTests Pass 1' > "$work/results-none.txt"
FAKE_RESULTS="$work/results-none.txt" run_gate none "$sel_small" "$list_d" "$list_l" --skip-build
cc=$(printf '%s\n' "$out" | sed -n 's/^class counts: \(.*\) ([0-9]* classes: .*/\1/p')
check none "exit 1 and GATE RED" $([ $rc -eq 1 ] && last | grep -q '^GATE RED: '; echo $?)
check none "the class that ran no test has its own line" $(printf '%s\n' "$out" | grep -qxF '  [class-counts] RAN NO TEST: Darling.Tests.Outer+NestedTests'; echo $?)
check none "the RED line names the class count and the file" $(last | grep -qF "class-counts 1 selected class(es) ran no test (e.g. Darling.Tests.Outer+NestedTests; list in $cc)"; echo $?)
check none "the file holds the class with zero counts" $([ -f "$cc" ] && grep -qxF 'Darling.Tests.Outer+NestedTests passed=0 failed=0 skipped=0' "$cc"; echo $?)
check none "the class that ran tests has no line" $(! printf '%s\n' "$out" | grep '^  \[class-counts\]' | grep -q 'AlphaTests\|BetaTests'; echo $?)

# 2e. #11349: a class whose tests were all skipped (a timing harness without its variable) is an info line, not RED
printf '%s\n' 'darling Darling.Tests.AlphaTests Pass 2' 'darling Darling.Tests.Outer+NestedTests Skip 4' 'lite Lite.Tests.BetaTests Pass 1' > "$work/results-skip.txt"
FAKE_RESULTS="$work/results-skip.txt" run_gate skipall "$sel_small" "$list_d" "$list_l" --skip-build
cc=$(printf '%s\n' "$out" | sed -n 's/^class counts: \(.*\) ([0-9]* classes: .*/\1/p')
check skipall "exit 0 and GATE GREEN" $([ $rc -eq 0 ] && last | grep -q '^GATE GREEN: '; echo $?)
check skipall "the all-skipped class has an info line" $(printf '%s\n' "$out" | grep -qxF '  [class-counts] info, all skipped: Darling.Tests.Outer+NestedTests: 4 skipped'; echo $?)
check skipall "the file holds its skipped count" $([ -f "$cc" ] && grep -qxF 'Darling.Tests.Outer+NestedTests passed=0 failed=0 skipped=4' "$cc"; echo $?)
check skipall "no RAN NO TEST line" $(! printf '%s\n' "$out" | grep -q 'RAN NO TEST'; echo $?)

# 2f. #11349: the dry run runs nothing, so it writes no result file and prints no class counts
run_gate dryres "$sel_small" "$list_d" "$list_l" --skip-build --dry-run
check dryres "the dry run prints no class counts and asks for no XML" $([ $rc -eq 0 ] && ! printf '%s\n' "$out" | grep -q 'class counts' && [ ! -e "$calls.xml" ]; echo $?)

# 2g. #11349: PRE_PUSH_SHOW_CLASSES (an extended regex) prints the matching class-counts lines on standard output, so a caller whose
# log folder is on another machine can show its classes ran. The class lines come right after the summary line. norm drops the
# log folder from the summary line, which differs per run, so two runs compare
norm() { printf '%s\n' "$1" | sed -e 's/^class counts: .* (\([0-9]* classes\)/class counts: FILE (\1/' -e 's/pre-push\.[A-Za-z0-9]\{6\}/pre-push.X/g'; }
printf '%s\n' 'darling Darling.Tests.AlphaTests Pass 5' 'darling Darling.Tests.AlphaTests Fail 1' 'darling Darling.Tests.AlphaTests Skip 2' \
  'darling Darling.Tests.Outer+NestedTests Pass 3' 'lite Lite.Tests.BetaTests Pass 2' > "$work/results-show.txt"
FAKE_RESULTS="$work/results-show.txt" FAKE_CLASS_RC=1 run_gate showoff "$sel_small" "$list_d" "$list_l" --skip-build
unset_out=$out; unset_rc=$rc
FAKE_RESULTS="$work/results-show.txt" FAKE_CLASS_RC=1 PRE_PUSH_SHOW_CLASSES='AlphaTests|BetaTests' run_gate showtwo "$sel_small" "$list_d" "$list_l" --skip-build
check show "two class names: Alpha prints with its counts" $(printf '%s\n' "$out" | grep -qxF '  [class-counts] Darling.Tests.AlphaTests passed=5 failed=1 skipped=2'; echo $?)
check show "two class names: Beta prints with its counts" $(printf '%s\n' "$out" | grep -qxF '  [class-counts] Lite.Tests.BetaTests passed=2 failed=0 skipped=0'; echo $?)
check show "a class that did not match is not printed" $(! printf '%s\n' "$out" | grep -q 'class-counts\] Darling.Tests.Outer'; echo $?)
check show "the class lines follow the summary line and come before FAILED" $([ "$(printf '%s\n' "$out" | grep -n -m1 '^class counts: ' | cut -d: -f1)" -lt "$(printf '%s\n' "$out" | grep -n -m1 'class-counts\] Darling.Tests.AlphaTests passed' | cut -d: -f1)" ] && [ "$(printf '%s\n' "$out" | grep -n -m1 'class-counts\] Lite.Tests.BetaTests passed' | cut -d: -f1)" -lt "$(printf '%s\n' "$out" | grep -n -m1 'class-counts\] FAILED' | cut -d: -f1)" ]; echo $?)
check show "a match prints no not-selected line" $(! printf '%s\n' "$out" | grep -q 'not selected'; echo $?)
check show "the output is the unset output plus the two class lines" $([ "$(norm "$out" | grep -v 'class-counts\] [A-Za-z.]*Tests passed=')" = "$(norm "$unset_out")" ] && [ $rc -eq $unset_rc ]; echo $?)

FAKE_CLASS_TOTAL=3 PRE_PUSH_SHOW_CLASSES='NoSuchTests' run_gate shownone "$sel_small" "$list_d" "$list_l" --skip-build
check shownone "a regex that matches no class prints the not-selected line" $(printf '%s\n' "$out" | grep -qxF '  [class-counts] not selected: NoSuchTests'; echo $?)
check shownone "it is information: exit 0 and GATE GREEN" $([ $rc -eq 0 ] && last | grep -q '^GATE GREEN: '; echo $?)
check shownone "no RED line and no class line" $(! printf '%s\n' "$out" | grep -qE 'GATE RED|class-counts\] [A-Za-z.]*Tests passed='; echo $?)

FAKE_CLASS_TOTAL=3 run_gate showunset "$sel_small" "$list_d" "$list_l" --skip-build
unset_green=$out
FAKE_CLASS_TOTAL=3 PRE_PUSH_SHOW_CLASSES= run_gate showempty "$sel_small" "$list_d" "$list_l" --skip-build
check showunset "unset: no class-counts line and no not-selected line" $(! printf '%s\n' "$unset_green" | grep -q 'class-counts\]'; echo $?)
check showunset "set but empty: the output equals the unset output" $([ "$(norm "$out")" = "$(norm "$unset_green")" ]; echo $?)

# 2h. #11409: PRE_PUSH_SKIP_CLASSES names simple class names (comments, blank lines and a CRLF line ending allowed) the machine cannot
# pass. A selected one is dropped before batching (the dry run's batch holds one class, not two) and the gate prints its full name and a
# count; a listed class that was not selected (UnselectedTests) prints nothing; with the variable unset the batch holds both classes.
printf '# WPF layout classes, no desktop here\r\n\r\nNestedTests\r\n  UnselectedTests  \r\n' > "$work/skip-classes.txt"
PRE_PUSH_SKIP_CLASSES="$work/skip-classes.txt" run_gate skipdry "$sel_small" "$list_d" "$list_l" --skip-build --dry-run
check skipdry "the darling batch holds the one class left" $(printf '%s\n' "$out" | grep -qF '[classes-darling] batch 1 of 1: 1 classes'; echo $?)
check skipdry "a line names the removed class by its full name" $(printf '%s\n' "$out" | grep -qxF 'not run here (PRE_PUSH_SKIP_CLASSES): Darling.Tests.Outer+NestedTests'; echo $?)
check skipdry "the unselected listed class prints nothing" $(! printf '%s\n' "$out" | grep -q 'UnselectedTests'; echo $?)
check skipdry "the count line says 1" $(printf '%s\n' "$out" | grep -qxF 'PRE_PUSH_SKIP_CLASSES: 1 listed class(es) not run here (run them on a desktop or in CI)'; echo $?)
run_gate skipunset "$sel_small" "$list_d" "$list_l" --skip-build --dry-run
check skipunset "the variable unset: both classes batch and no line is printed" $(printf '%s\n' "$out" | grep -qF '[classes-darling] batch 1 of 1: 2 classes' && ! printf '%s\n' "$out" | grep -q 'PRE_PUSH_SKIP_CLASSES'; echo $?)
PRE_PUSH_SKIP_CLASSES="$work/no-such-file.txt" run_gate skipbad "$sel_small" "$list_d" "$list_l" --skip-build --dry-run
check skipbad "a path that is no file is GATE RED" $([ $rc -eq 1 ] && last | grep -q '^GATE RED: PRE_PUSH_SKIP_CLASSES is not a file'; echo $?)
# a listed class of the Guard trait is left out of the Guard run with the runner's -class- and named; the real run drops the batch class too
printf '%s\n' '["Darling.Tests.Wpf.ViewerWpfTests", "Darling.Tests.OtherGuardTests"]' > "$work/skip-guard-list.json"
printf 'ViewerWpfTests\nNestedTests\n' > "$work/skip-classes2.txt"
PRE_PUSH_SKIP_CLASSES="$work/skip-classes2.txt" FAKE_GUARD_LIST_DARLING="$work/skip-guard-list.json" FAKE_CLASS_TOTAL=3 run_gate skipguard "$sel_small" "$list_d" "$list_l" --skip-build
check skipguard "GATE GREEN" $([ $rc -eq 0 ] && last | grep -q '^GATE GREEN: '; echo $?)
check skipguard "the Guard run excludes the listed Guard class by full name" $(grep -qxF 'darling -trait Stage=Guard -failSkips -class- Darling.Tests.Wpf.ViewerWpfTests' "$calls"; echo $?)
check skipguard "the Guard run of the suite with none listed is unchanged" $(grep -qxF 'lite -trait Stage=Guard -failSkips' "$calls"; echo $?)
check skipguard "the batch class runs, the listed one does not" $(grep -qxF 'darling -class Darling.Tests.AlphaTests' "$calls" && ! grep -qF 'NestedTests' "$calls"; echo $?)
check skipguard "both removed classes are named and counted" $(printf '%s\n' "$out" | grep -qxF 'not run here (PRE_PUSH_SKIP_CLASSES): Darling.Tests.Wpf.ViewerWpfTests' && printf '%s\n' "$out" | grep -qxF 'not run here (PRE_PUSH_SKIP_CLASSES): Darling.Tests.Outer+NestedTests' && printf '%s\n' "$out" | grep -qxF 'PRE_PUSH_SKIP_CLASSES: 2 listed class(es) not run here (run them on a desktop or in CI)'; echo $?)
# every count the gate prints is the classes that ran: the selection was AlphaTests and NestedTests (darling) plus BetaTests (lite), and
# NestedTests was removed, so the GREEN line counts 1+1, not 2+1
check skipguard "the GATE GREEN line counts only the classes that ran" $(last | grep -qF ' and 1+1 selected classes in '; echo $?)
# a Guard listing that fails (the fake lists no Guard class by default) keeps the stage failing open and says so, naming the suite
PRE_PUSH_SKIP_CLASSES="$work/skip-classes2.txt" FAKE_CLASS_TOTAL=3 run_gate skipnolist "$sel_small" "$list_d" "$list_l" --skip-build
check skipnolist "a failed Guard listing prints one line naming the suite" $([ "$(printf '%s\n' "$out" | grep -cF 'PRE_PUSH_SKIP_CLASSES: the Guard listing of darling failed, so listed Guard classes run in this stage')" -eq 1 ]; echo $?)
check skipnolist "the stage still runs, with no class left out" $(grep -qxF 'darling -trait Stage=Guard -failSkips' "$calls" && ! grep -qF -- '-class- ' "$calls"; echo $?)

# 3. a Guard stage that matches nothing is RED too
FAKE_GUARD_TOTAL=0 run_gate guard0 "$sel_small" "$list_d" "$list_l" --skip-build
check guard0 "exit 1 and GATE RED naming Stage=Guard" $([ $rc -eq 1 ] && last | grep -q '^GATE RED: guard-darling Stage=Guard ran 0 tests'; echo $?)

# 3b. #5894: a class the symbol set or the map names that carries Stage=Guard already ran in the Guard stage, so the
# batches leave it out and the gate says how many; a listing with no Guard class (the fake's default) drops nothing
printf '%s
' '["Darling.Tests.AlphaTests"]' > "$work/guard-list-darling.json"
FAKE_GUARD_LIST_DARLING="$work/guard-list-darling.json" FAKE_CLASS_TOTAL=3 run_gate guardout "$sel_small" "$list_d" "$list_l" --skip-build
check guardout "GATE GREEN" $([ $rc -eq 0 ] && last | grep -q '^GATE GREEN: '; echo $?)
check guardout "the Guard class is not run again" $(grep -qxF 'darling -class Darling.Tests.Outer+NestedTests' "$calls"; echo $?)
check guardout "the gate says how many it left out" $(printf '%s
' "$out" | grep -qF 'guard-stage classes left out of the selection (stage 2 ran them): darling 1'; echo $?)

# 3c. #10035: a diff of documentation files only. The gate decides the selection before it builds, as CI's docs fast path
# runs no test: no text reader, no build and no dotnet call at all; a text reader, one build of its project, no Guard
# stage and that class (even a Guard class, which the Guard stage would not have run); the map-less fallback asks decide()
main_br=$(g symbolic-ref --short HEAD)
g checkout -q -b docs-only origin/dev && echo docs > "$repo/README.md" && g add README.md && g commit -qm docs
sel_docs0='{"full": false, "docs_only": true, "reason": "documentation-only change", "selected": {"darling": [], "lite": []}}'
sel_docs1='{"full": false, "docs_only": true, "reason": "documentation-only change", "selected": {"darling": ["AlphaTests"], "lite": []}}'
run_gate docs0 "$sel_docs0" "$list_d" "$list_l"
check docs0 "exit 0 and the GATE GREEN line for a documentation-only diff" $([ $rc -eq 0 ] && last | grep -qxF "GATE GREEN: documentation-only diff, no class reads a changed file as text (CI's docs fast path runs no test)"; echo $?)
check docs0 "no dotnet call (no build, no Guard, no listing)" $([ ! -s "$calls" ]; echo $?)
run_gate docs0dry "$sel_docs0" "$list_d" "$list_l" --dry-run
check docs0dry "the dry run shows the same decision and calls no dotnet" $([ $rc -eq 0 ] && last | grep -qF 'documentation-only diff, no class reads a changed file as text' && [ ! -s "$calls" ]; echo $?)
printf '%s
' '["Darling.Tests.AlphaTests"]' > "$work/docs-guard-list.json"
FAKE_GUARD_LIST_DARLING="$work/docs-guard-list.json" run_gate docs1 "$sel_docs1" "$list_d" "$list_l"
check docs1 "exit 0 and GATE GREEN" $([ $rc -eq 0 ] && last | grep -q '^GATE GREEN: documentation-only diff'; echo $?)
check docs1 "one build, of the Darling project only" $([ "$(grep -c '^build ' "$calls")" -eq 1 ] && grep -qx 'build Darling/Darling.Tests/Darling.Tests.csproj' "$calls"; echo $?)
check docs1 "no Guard stage ran" $(! grep -q -- '-trait Stage=Guard' "$calls"; echo $?)
check docs1 "the text reader ran, though it carries Stage=Guard" $(grep -qxF 'darling -class Darling.Tests.AlphaTests' "$calls"; echo $?)
check docs1 "nothing of the Lite project ran" $(! grep -q '^lite \|Lite.Tests' "$calls"; echo $?)
run_gate docs1dry "$sel_docs1" "$list_d" "$list_l" --dry-run
check docs1dry "the dry run lists the class, builds nothing, runs no Guard" $([ $rc -eq 0 ] && printf '%s
' "$out" | grep -qF 'guard: skipped' && printf '%s
' "$out" | grep -qF '  darling: Darling.Tests.AlphaTests' && ! grep -q '^build \|-trait Stage=Guard' "$calls"; echo $?)
run_gate docsnomap "$sel_small" "$list_d" "$list_l" --no-map
check docsnomap "with no map, decide() calls the diff documentation-only: GATE GREEN, no dotnet call" $([ $rc -eq 0 ] && last | grep -q '^GATE GREEN: documentation-only diff' && [ ! -s "$calls" ]; echo $?)
g checkout -q "$main_br"
run_gate nomapcode "$sel_small" "$list_d" "$list_l" --no-map
check nomapcode "with no map, a diff that is not documentation-only still builds both projects and runs Guard" $([ $rc -eq 0 ] && [ "$(grep -c '^build ' "$calls")" -eq 2 ] && [ "$(grep -c -- '^[a-z]* -trait Stage=Guard' "$calls")" -eq 2 ]; echo $?)

# 3d. #10035: a .cs diff is not documentation-only: the build of both projects and the Guard stage run, as before
g checkout -q -b cs-change origin/dev && echo '// edited' >> "$repo/Darling/Darling.Tests/AlphaTests.cs" && g add -A && g commit -qm cs
FAKE_CLASS_TOTAL=3 run_gate cs "$sel_small" "$list_d" "$list_l"
check cs "exit 0 and the ordinary GATE GREEN line" $([ $rc -eq 0 ] && last | grep -q '^GATE GREEN: guard stage of both suites'; echo $?)
check cs "both projects built" $([ "$(grep -c '^build ' "$calls")" -eq 2 ]; echo $?)
check cs "the Guard stage ran in both suites" $(grep -c -- '^[a-z]* -trait Stage=Guard' "$calls" | grep -qx 2; echo $?)
g checkout -q "$main_br"

# 3d2. #14051: a changed declaration selects the classes that name it, not those that name a call or a word of a text in its body
dev_was=$(g rev-parse origin/dev)
g checkout -q -b body-names origin/dev && mkdir -p "$repo/Darling/Product"
for c in 'NamesMethodTests LabelOf(r)' 'NamesAttributedTests MarkedOf(r)' 'NamesConstantTests InsertText' 'NamesSecondTests HighLimit' 'NamesRecordTests UpperBound' 'NamesCallTests r.TextAt(1)' 'NamesValueTests MeasureOf(1)' 'NamesTableTests "sample_rows"'; do
  printf 'namespace Darling.Tests;\npublic class %s\n{ object o = %s; }\n' "${c%% *}" "${c#* }" > "$repo/Darling/Darling.Tests/${c%% *}.cs"
done
g add -A && g commit -qm tests && g update-ref refs/remotes/origin/dev HEAD
{ echo 'public static string LabelOf(Reader reader) => reader.TextAt(0);'
  echo '[Obsolete("x", DiagnosticId = "Y")] public static string MarkedOf(Reader reader) { return ""; }'
  echo 'private const string InsertText = "INSERT INTO sample_rows (sample_id) VALUES (1)";'
  echo 'public const int LowLimit = 1, HighLimit = 9;'
  echo 'public static readonly Size BoxSize = MeasureOf(1);'
  echo 'public sealed record Range(string Key, long LowerBound = 0, bool UpperBound = false);'; } > "$repo/Darling/Product/Sample.cs"
g add -A && g commit -qm product
run_gate bodynames '{"full": false, "selected": {"darling": ["AlphaTests"], "lite": ["BetaTests"]}}' \
  '["Darling.Tests.AlphaTests", "Darling.Tests.NamesSecondTests", "Darling.Tests.NamesRecordTests", "Darling.Tests.NamesMethodTests", "Darling.Tests.NamesAttributedTests", "Darling.Tests.NamesConstantTests", "Darling.Tests.NamesCallTests", "Darling.Tests.NamesValueTests", "Darling.Tests.NamesTableTests"]' "$list_l" --skip-build
ran=$(grep '^darling -class ' "$calls" | grep -oE 'Names[A-Za-z]+Tests' | sort | tr '\n' ' ')
check bodynames "the five declared names select their classes, the two calls and the table do not (ran: $ran)" $([ "$ran" = 'NamesAttributedTests NamesConstantTests NamesMethodTests NamesRecordTests NamesSecondTests ' ]; echo $?)
g update-ref refs/remotes/origin/dev "$dev_was"
g checkout -q "$main_br"

# 3e. #11366: the map was wanted (no --no-map) and none could be used (the fake gh has no login, the cache is empty): a diff of
# more than tests and documents ends in GATE STOP, not GATE GREEN on the symbol set alone. The Guard stage still ran and a red in it
# wins; a diff of documents only, or of test files only, stays GATE GREEN; --no-map is the caller's own choice (nomapcode above)
nomap_line="GATE STOP: no test map, so callers of the changed files and file-set sweeps were not selected; run the brief's classes, CI decides"
FAKE_CLASS_TOTAL=3 NO_SEL=1 run_gate nostop "$sel_small" "$list_d" "$list_l" --skip-build
check nostop "exit 3 and the exact GATE STOP line" $([ $rc -eq 3 ] && [ "$(last)" = "$nomap_line" ]; echo $?)
check nostop "the map: line says none could be fetched" $(printf '%s\n' "$out" | grep -qxF 'map: no nightly test-map artifact could be fetched; symbol set only'; echo $?)
check nostop "the Guard stage still ran in both suites" $(grep -c -- '^[a-z]* -trait Stage=Guard' "$calls" | grep -qx 2; echo $?)
FAKE_GUARD_TOTAL=0 NO_SEL=1 run_gate nostopred "$sel_small" "$list_d" "$list_l" --skip-build
check nostopred "a red Guard stage wins over the STOP: exit 1, GATE RED" $([ $rc -eq 1 ] && last | grep -q '^GATE RED: guard-darling'; echo $?)
NO_SEL=1 run_gate nostopdry "$sel_small" "$list_d" "$list_l" --skip-build --dry-run
check nostopdry "the dry run reports the STOP too, and runs nothing" $([ $rc -eq 3 ] && last | grep -qF "$nomap_line" && [ ! -s "$calls" ]; echo $?)
g checkout -q docs-only
NO_SEL=1 run_gate nostopdocs "$sel_small" "$list_d" "$list_l"
check nostopdocs "a documentation-only diff with no map stays GATE GREEN, no dotnet call" $([ $rc -eq 0 ] && last | grep -q '^GATE GREEN: documentation-only diff' && [ ! -s "$calls" ]; echo $?)
g checkout -q cs-change
FAKE_CLASS_TOTAL=3 NO_SEL=1 run_gate nostoptest "$sel_small" "$list_d" "$list_l"
check nostoptest "a test-file-only diff with no map stays GATE GREEN (the symbol set is what there is)" $([ $rc -eq 0 ] && last | grep -q '^GATE GREEN: guard stage of both suites'; echo $?)
g checkout -q "$main_br"

# 3f. #11366: the cached map. With the run list empty the newest cached map by numeric run id (100, not the lexically larger 9)
# is used and the map: line names it; PRE_PUSH_MAP names a file directly and is named in the line; neither calls gh
built=$(date -u +%Y-%m-%dT%H:%M:%SZ)
mkdir -p "$work/cache-fb/map-9" "$work/cache-fb/map-100" "$work/cache-fb/map-20"
python -c 'import gzip, json, sys
json.dump({"schema": 1, "sha": sys.argv[3], "built_at": sys.argv[2], "tool": "test", "files": [], "classes": {"darling": {}, "lite": {}}, "text_patterns": {}}, gzip.open(sys.argv[1], "wt"))' \
  "$work/cache-fb/map-100/test-map.json.gz" "$built" "$(g rev-parse origin/dev)"
cp "$work/cache-fb/map-100/test-map.json.gz" "$work/cache-fb/map-9/"; cp "$work/cache-fb/map-100/test-map.json.gz" "$work/cache-fb/map-20/"
CACHE_DIR="$work/cache-fb" NO_SEL=1 run_gate cached "$sel_small" "$list_d" "$list_l" --skip-build
check cached "the map: line names the newest cached run and says a newer map may exist" $(printf '%s\n' "$out" | grep -qxF "map: cached nightly run 100, built $built; the nightly list could not be read, so a newer map may exist"; echo $?)
check cached "a map was used, so there is no no-map line" $(! printf '%s\n' "$out" | grep -qF 'symbol set only'; echo $?)
PRE_PUSH_MAP="$work/cache-fb/map-20/test-map.json.gz" NO_SEL=1 run_gate pinned "$sel_small" "$list_d" "$list_l" --skip-build
check pinned "the map: line names PRE_PUSH_MAP and its file" $(printf '%s\n' "$out" | grep -qxF "map: PRE_PUSH_MAP $work/cache-fb/map-20/test-map.json.gz, built $built"; echo $?)
check pinned "it is no cached-run line" $(! printf '%s\n' "$out" | grep -qF 'cached nightly run'; echo $?)
PRE_PUSH_MAP="$work/no-such-map.json.gz" NO_SEL=1 run_gate pinnedmissing "$sel_small" "$list_d" "$list_l" --skip-build
check pinnedmissing "a PRE_PUSH_MAP that is no file is GATE RED" $([ $rc -eq 1 ] && last | grep -q '^GATE RED: cannot read PRE_PUSH_MAP '; echo $?)

# 4. a whole-suite selection (401 darling classes over the 400 default) is a STOP: exit 3, no selected class runs
names=$(seq -f 'C%03gTests' 1 401)
sel_big="{\"full\": false, \"selected\": {\"darling\": [$(printf '"%s",' $names | sed 's/,$//')], \"lite\": [\"BetaTests\"]}}"
list_big="[$(printf '"Darling.Tests.%s",' $names | sed 's/,$//')]"
run_gate stop "$sel_big" "$list_big" "$list_l" --skip-build
check stop "exit 3" $([ $rc -eq 3 ]; echo $?)
check stop "last line is the GATE STOP line" $(last | grep -qF "GATE STOP: selection is the whole suite (darling 401, lite 1): run the brief's classes; CI decides"; echo $?)
check stop "no -class run" $(! grep -q -- '-class' "$calls"; echo $?)
check stop "the Guard stage still ran" $(grep -c -- '^[a-z]* -trait Stage=Guard' "$calls" | grep -qx 2; echo $?)

# 4b. CI's FULL answer (a keep-full file changed) is the whole suite too, even when the symbol set is a few classes: a STOP,
# never a GREEN on that partial set (#6336; #6309 reported GREEN on 146 classes while CI ran everything)
run_gate full '{"full": true, "selected": {}, "why": {}, "seconds": {}, "total": {}}' "$list_d" "$list_l" --skip-build
check full "exit 3" $([ $rc -eq 3 ]; echo $?)
check full "last line is the GATE STOP line naming CI's FULL answer" $(last | grep -qF "GATE STOP: selection is the whole suite (CI's map answers FULL)"; echo $?)
check full "no -class run" $(! grep -q -- '-class' "$calls"; echo $?)
check full "the Guard stage still ran" $(grep -c -- '^[a-z]* -trait Stage=Guard' "$calls" | grep -qx 2; echo $?)

# 4c. #11389: a whole-suite STOP still runs its stop subset. The branch edits one test class that holds a test; the 401-class selection
# is a STOP, the subset is that class alone (the cap and the order are ci-select-stop-subset-test.py's), the stop line says so, and
# a failing class of the subset is GATE RED while a passing one still ends in GATE STOP
g checkout -q -b stop-subset origin/dev
printf 'namespace Darling.Tests;\npublic class SubsetTests\n{\n    [Fact]\n    public void Runs() { }\n}\n' > "$repo/Darling/Darling.Tests/SubsetTests.cs"
g add -A && g commit -qm subset
list_sub="[$(printf '"Darling.Tests.%s",' $names | sed 's/,$//'), \"Darling.Tests.SubsetTests\"]"
run_gate substop "$sel_big" "$list_sub" "$list_l" --skip-build
check substop "exit 3: a green subset still ends in GATE STOP" $([ $rc -eq 3 ] && last | grep -qF "GATE STOP: selection is the whole suite (darling 402, lite 1)"; echo $?)
check substop "only the subset's class ran, not the 401" $([ "$(grep -c '^darling -class ' "$calls")" -eq 1 ] && grep -qxF 'darling -class Darling.Tests.SubsetTests' "$calls"; echo $?)
check substop "the line before the stop names the subset size per suite and the cap" $(printf '%s\n' "$out" | grep -qxF 'stop subset: darling 1, lite 0 classes passed (cap 25 per suite, PRE_PUSH_STOP_SUBSET_CAP)'; echo $?)
# #11409: a listed class in the stop subset is removed, and the subset line counts the classes that ran (0, not 1)
printf 'SubsetTests\n' > "$work/skip-subset.txt"
PRE_PUSH_SKIP_CLASSES="$work/skip-subset.txt" run_gate subskip "$sel_big" "$list_sub" "$list_l" --skip-build
check subskip "the listed subset class does not run" $(! grep -q 'SubsetTests' "$calls"; echo $?)
check subskip "the subset line counts the classes that ran" $(printf '%s\n' "$out" | grep -qxF 'stop subset: darling 0, lite 0 classes passed (cap 25 per suite, PRE_PUSH_STOP_SUBSET_CAP)'; echo $?)
FAKE_CLASS_RC=1 run_gate subred "$sel_big" "$list_sub" "$list_l" --skip-build
check subred "a failed subset class is GATE RED" $([ $rc -eq 1 ] && last | grep -q '^GATE RED: '; echo $?)
PRE_PUSH_STOP_SUBSET_CAP=0 run_gate suboff "$sel_big" "$list_sub" "$list_l" --skip-build
check suboff "a cap of 0 is the old stop: no -class run" $([ $rc -eq 3 ] && ! grep -q -- '-class' "$calls"; echo $?)
g checkout -q "$main_br"

# 4d. #11395: the selection is a STOP and the suite the subset selects into (lite) had an empty selection of its own (a darling-only
# diff), so the gate never listed it. The subset must list that suite and resolve its keys to full names: a bare name matches no class
# of the runner's -class filter, ran no test and ended GATE RED. The subset's lite rows come from a map's covering classes, which no
# replay here has a map for, so a stand-in ci-select.py answers stop-subset with two lite classes (ci-select-stop-subset-test.py
# holds the real answer) and hands every other command to the real one. LiteGhostTests is no class of the lite listing (a name the
# build no longer has), so it is counted as unlisted and not run. A suite whose listing fails is RED, as for a selection.
g checkout -q -b stop-subset-lite origin/dev
printf 'namespace Darling.Tests;\npublic class SubsetTests\n{\n    [Fact]\n    public void Runs() { }\n}\n' > "$repo/Darling/Darling.Tests/SubsetTests.cs"
g add -A && g commit -qm subset-lite
mv "$repo/.github/scripts/ci-select.py" "$repo/.github/scripts/ci-select-real.py"
cat > "$repo/.github/scripts/ci-select.py" <<'SHIM'
import os, runpy, sys
here = os.path.dirname(os.path.abspath(__file__))
if len(sys.argv) > 1 and sys.argv[1] == "stop-subset":
    sys.stdout.write("lite\tLiteSubsetTests\tcovers a changed file\nlite\tLiteGhostTests\tcovers a changed file\n")
    sys.stderr.write("stop-subset: lite 2 classes (own file changed 0, text pattern 0, covers a changed file 2, names a changed symbol 0)\n")
    sys.exit(0)
sys.argv[0] = os.path.join(here, "ci-select-real.py")
runpy.run_path(sys.argv[0], run_name="__main__")
SHIM
sel_big_nolite="{\"full\": false, \"guard_stage_separate\": true, \"selected\": {\"darling\": [$(printf '"%s",' $names | sed 's/,$//')], \"lite\": []}}"
list_sub_l='["Lite.Tests.BetaTests", "Lite.Tests.LiteSubsetTests"]'
run_gate sublite "$sel_big_nolite" "$list_sub" "$list_sub_l" --skip-build
check sublite "exit 3: a green subset still ends in GATE STOP" $([ $rc -eq 3 ] && last | grep -qF "GATE STOP: selection is the whole suite (darling 402, lite 0)"; echo $?)
check sublite "the lite class ran by its full name" $(grep -qxF 'lite -class Lite.Tests.LiteSubsetTests' "$calls"; echo $?)
check sublite "no bare name reached the runner" $(! grep -qE -- '-class [A-Za-z0-9_]+( |$)' "$calls"; echo $?)
check sublite "the unlisted class is counted and not run" $(printf '%s\n' "$out" | grep -q '^stop subset unlisted: darling 0, lite 1 ' && ! grep -q LiteGhostTests "$calls"; echo $?)
check sublite "the subset line counts one lite class" $(printf '%s\n' "$out" | grep -qxF 'stop subset: darling 0, lite 1 classes passed (cap 25 per suite, PRE_PUSH_STOP_SUBSET_CAP)'; echo $?)
run_gate sublitefail "$sel_big_nolite" "$list_sub" '[]' --skip-build
check sublitefail "a lite listing that fails is GATE RED, nothing runs by a bare name" $([ $rc -eq 1 ] && last | grep -q '^GATE RED: .*classes-lite class listing failed' && ! grep -qE -- '-class [A-Za-z0-9_]+( |$)' "$calls"; echo $?)
rm -f "$repo/.github/scripts/ci-select.py"; mv "$repo/.github/scripts/ci-select-real.py" "$repo/.github/scripts/ci-select.py"
g checkout -q "$main_br"

# 4e. #14113: a diff that adds an MCP tool to Lite runs Lite's Covers=AllMcpTools classes, on a GATE STOP too, and no Darling group
g checkout -q -b adds-tool origin/dev
mkdir -p "$repo/Lite/Mcp"
printf 'public static class T\n{\n    [McpServerTool(Name = "get_dummy")]\n    public static string Run() => "";\n}\n' > "$repo/Lite/Mcp/T.cs"
g add -A && g commit -qm tool
printf '%s\n' '["Lite.Tests.BetaTests", "Lite.Tests.SweepTests"]' > "$work/tool-list.json"
export FAKE_TOOL_LIST_LITE="$work/tool-list.json"
group='lite -class Lite.Tests.BetaTests -class Lite.Tests.SweepTests'
run_gate tool "$sel_small" "$list_d" "$list_l" --skip-build
check tool "GATE GREEN and the lite group ran once, its selected class not twice" $([ $rc -eq 0 ] && last | grep -q '^GATE GREEN: ' && [ "$(grep '^lite -class ' "$calls")" = "$group" ]; echo $?)
check tool "one line names the suite, the class count and the result" $([ "$(printf '%s\n' "$out" | grep -cE '^all-tools classes: ')" -eq 1 ] && printf '%s\n' "$out" | grep -qE '^all-tools classes: lite 2 passed in '; echo $?)
PRE_PUSH_STOP_SUBSET_CAP=0 run_gate toolstop "$sel_big" "$list_big" "$list_l" --skip-build
check toolstop "the group runs on a GATE STOP with no subset" $([ $rc -eq 3 ] && last | grep -q '^GATE STOP: ' && grep -qxF -- "$group" "$calls"; echo $?)
PRE_PUSH_STOP_SUBSET_CAP=0 FAKE_CLASS_RC=1 run_gate toolred "$sel_big" "$list_big" "$list_l" --skip-build
check toolred "a failure in the group is GATE RED, not GATE STOP" $([ $rc -eq 1 ] && last | grep -q '^GATE RED: alltools-lite'; echo $?)
PRE_PUSH_STOP_SUBSET_CAP=0 FAKE_CLASS_TOTAL=0 run_gate toolzero "$sel_big" "$list_big" "$list_l" --skip-build
check toolzero "a group that runs 0 tests is GATE RED" $([ $rc -eq 1 ] && last | grep -q '^GATE RED: alltools-lite'; echo $?)
FAKE_GUARD_TOTAL=0 run_gate toolguard "$sel_small" "$list_d" "$list_l" --skip-build
check toolguard "the group runs after a red Guard stage, the selection does not" $([ $rc -eq 1 ] && [ "$(grep -- ' -class ' "$calls")" = "$group" ]; echo $?)
printf 'SweepTests\n' > "$work/skip-tool.txt"
PRE_PUSH_SKIP_CLASSES="$work/skip-tool.txt" run_gate toolskip "$sel_small" "$list_d" "$list_l" --skip-build
check toolskip "a listed class is left out of the group" $([ $rc -eq 0 ] && ! grep -q SweepTests "$calls" && printf '%s\n' "$out" | grep -q '^all-tools classes: lite 1 passed in '; echo $?)
run_gate tooldry "$sel_small" "$list_d" "$list_l" --skip-build --dry-run
check tooldry "the dry run says the group would run and runs nothing" $([ $rc -eq 0 ] && printf '%s\n' "$out" | grep -qxF 'all-tools classes: lite would run 2 Covers=AllMcpTools classes (the diff adds an MCP tool)' && ! grep -q '^lite -class' "$calls"; echo $?)
g checkout -q "$main_br"
run_gate notool "$sel_small" "$list_d" "$list_l" --skip-build
check notool "no added tool: no group listed, run or printed" $([ $rc -eq 0 ] && ! grep -q AllMcpTools "$calls" && ! printf '%s\n' "$out" | grep -q 'all-tools'; echo $?)
unset FAKE_TOOL_LIST_LITE

# 5. batches are cut by length: 401 classes under a 2000-character budget run in several batches, each under it
FAKE_CLASS_TOTAL=3 PRE_PUSH_MAX_CLASSES=1000 PRE_PUSH_ARG_BUDGET=2000 run_gate chunks "$sel_big" "$list_big" "$list_l" --skip-build
nb=$(grep -c '^darling -class ' "$calls")
longest=$(grep '^darling -class ' "$calls" | sed 's/^darling //' | awk '{ if (length($0) + 1 > m) m = length($0) + 1 } END { print m + 0 }')
ran=$(grep '^darling -class ' "$calls" | grep -o -- '-class ' | wc -l | tr -d ' ')
check chunks "GATE GREEN" $([ $rc -eq 0 ] && last | grep -q '^GATE GREEN: '; echo $?)
check chunks "several darling batches ($nb), longest $longest characters, at most 2000" $([ "$nb" -gt 1 ] && [ "$longest" -le 2000 ]; echo $?)
check chunks "every class ran once ($ran of 401)" $([ "$ran" -eq 401 ]; echo $?)

rm -rf "$work"
if [ $fails -gt 0 ]; then echo "pre-push-test: $fails FAILED"; exit 1; fi
echo "pre-push-test: all passed"
