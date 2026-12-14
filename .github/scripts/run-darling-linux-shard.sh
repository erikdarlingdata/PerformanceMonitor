#!/usr/bin/env bash
# Runs one shard of the Darling suite on Linux (#10052): lists the classes the Linux build runs, cuts them with the same
# duration-balanced pack the Windows legs use (darling-shard-pack.py), and runs this shard's classes in ONE test host.
#
#   run-darling-linux-shard.sh <shard> <shard-count> <results-dir> [class-names]
#
# class-names is the dispatch input of darling-linux-tests.yml: space-separated simple class names (letters, digits and
# underscores). Empty runs every class. With names, only those classes are cut, and a shard the cut gave none of them
# passes without running a test (the other shards run every named class). Without names a shard that selects zero
# classes is an error, because a test host with no -class argument runs the whole suite.
#
# Every class lands in exactly one shard: the pack assigns from the same sorted list on every leg and proves that before
# it prints. Run from the repository root, after Darling.Tests was built in Release with -p:DarlingTestsWithoutViewer=true.
set -uo pipefail

shard="${1:?shard index}"
shards="${2:?shard count}"
results="${3:?results directory}"
names="${4:-}"
runner="Darling/Darling.Tests/bin/Release/net10.0/Darling.Tests.dll"

mkdir -p "${results}"
# Which test files the build left out, and why (the LeaveOutViewerTestFiles target of the project file).
cp Darling/Darling.Tests/obj/Release/net10.0/left-out-test-files.txt "${results}/" || true

# The listing: one JSON array line among the host's other output. The Platform=Windows classes are left out of the run,
# so they are left out of the cut too.
listing="$(dotnet "${runner}" -noColor -trait- "Platform=Windows" -list classes/json 2>"${results}/list.err")" || {
  echo "::error::The class listing failed."
  tail -n 20 "${results}/list.err"
  exit 1
}
all="${results}/all-classes.txt"
printf '%s\n' "${listing}" | grep -E '^\s*\[' | python3 -c 'import json,sys
for c in json.loads(sys.stdin.read()): print(c)' > "${all}" || { echo "::error::The class listing held no JSON array."; exit 1; }
total="$(wc -l < "${all}")"
if [ "${total}" -eq 0 ]; then
  echo "::error::The class listing returned no classes, so the shard would silently run nothing."
  exit 1
fi

if [ -n "${names}" ]; then
  # No globbing: an input of * would otherwise expand to directory names.
  set -f
  wanted="${results}/wanted-names.txt"
  : > "${wanted}"
  for name in ${names}; do
    if [[ ! "${name}" =~ ^[A-Za-z0-9_]+$ ]]; then
      echo "::error::The classes input holds '${name}', which is not a test class name. Use space-separated names of letters, digits and underscores."
      exit 1
    fi
    echo "${name}" >> "${wanted}"
  done
  set +f
  # A listed class is Namespace.Name or Namespace.Outer+Nested: its simple name is the last part.
  grep -E -f <(sed -E 's/.*/(^|[.+])&$/' "${wanted}") "${all}" > "${results}/named-classes.txt" || true
  mv "${results}/named-classes.txt" "${all}"
  if [ ! -s "${all}" ]; then
    echo "::error::None of the named classes is in the Linux class listing."
    exit 1
  fi
fi

mine="${results}/shard-classes.txt"
python3 .github/scripts/darling-shard-pack.py pack --classes "${all}" --shards "${shards}" --shard "${shard}" > "${results}/packed.txt" || {
  echo "::error::darling-shard-pack.py failed."
  exit 1
}
grep -E '^#' "${results}/packed.txt" | sed "s/^/shard ${shard}: /" || true
grep -v -E '^(#|$)' "${results}/packed.txt" > "${mine}" || true
count="$(wc -l < "${mine}")"
echo "shard ${shard}: ${count} of $(wc -l < "${all}") classes"

heading="### Darling suite on Linux, shard ${shard} of ${shards} (report-only, #9686)"
if [ -n "${names}" ]; then
  heading="### Darling suite on Linux, shard ${shard} of ${shards}, only the classes: ${names} (report-only, #9686)"
fi
if [ "${count}" -eq 0 ]; then
  if [ -n "${names}" ]; then
    echo "shard ${shard}: none of the named classes is in this shard, so it runs no test. The other shards run them."
    exit 0
  fi
  echo "::error::Shard ${shard} selected zero of ${total} classes. Refusing to run: a test host with no -class argument runs the whole suite."
  exit 1
fi

filter=()
while IFS= read -r class; do filter+=(-class "${class}"); done < "${mine}"
# The step's shell runs with -e, so the test host's exit code is caught here and the report below still runs when it fails.
code=0
dotnet "${runner}" -noColor -trait- "Platform=Windows" "${filter[@]}" -xml "${results}/results.xml" > "${results}/output.log" 2>&1 || code=$?
# grep exits 1 when nothing matches, which is the green run.
# The assertion text follows each failure line (#11651: the nightly printed only the [FAIL] line, so a failure that passes on
# Windows could not be read from the job log). -A 7 keeps the message and the first stack frames of each failure.
grep -E -A 7 '\[FAIL\]' "${results}/output.log" | head -n 400 || true
grep -E 'Total: [0-9]+' "${results}/output.log" | tail -n 1 || true
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  {
    echo "${heading}"
    echo ''
    echo '```'
    grep -E 'Total: [0-9]+' "${results}/output.log" | tail -n 1 || echo "No summary line: the test host exited with ${code} before it finished."
    grep -E '\[FAIL\]' "${results}/output.log" | head -n 100 || true
    echo '```'
  } >> "${GITHUB_STEP_SUMMARY}"
fi
if [ "${code}" != 0 ]; then
  echo "::error::Shard ${shard} of the Darling suite on Linux exited with ${code}. The job is report-only (#9686)."
fi
exit "${code}"
