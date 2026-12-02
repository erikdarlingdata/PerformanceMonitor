#!/usr/bin/env bash
# Runs the Darling.Tests classes of the nightly live SQL leg (#10276): every class labelled [Trait("LiveSql", "leg")], one test
# host per class, against the SQL Server and the store the workflow started.
#
#   run-darling-live-sql.sh <results-dir>
#
# The server, the login and the store come from the environment the workflow sets: DARLING_TEST_SQL, DARLING_TEST_SQL_USER,
# DARLING_TEST_SQL_PASSWORD and DARLING_TEST_PG. Run from the repository root, after Darling.Tests was built in Release with
# -p:DarlingTestsWithoutViewer=true.
#
# A class runs alone, in its own test host, one after the other: the classes create and drop server-level objects (Extended
# Events sessions, a memory-optimized filegroup, configuration values) on the one server they share, and a second class running
# beside them would see that. A class fails the leg when its host exits non-zero, when it reports no test (a wrong class name
# or a trait filter that left everything out runs nothing and exits 0), or when it reports a skipped test that is not named in
# allowed_skips below. LiveSqlLegCensusTests keeps every class that reads DARLING_TEST_SQL labelled, so a new class reaches
# this list by carrying the trait.
set -uo pipefail

results="${1:?results directory}"
runner="Darling/Darling.Tests/bin/Release/net10.0/Darling.Tests.dll"

# A class that reports skipped tests it cannot avoid on one SQL Server, with the count it reports and why. Every other class
# must report none, so a test that starts to skip (a missing variable, a server without a feature) turns the leg red.
declare -A allowed_skips=(
  [AttentionCollectorLiveSqlTests]="1:the read-only-mode test, which reads the per-install attention session of a server that holds real monitoring data"
  [ColumnStatsEndToEndLiveTests]="1:the memory-optimized tempdb metadata test, which needs a server restarted with that option on"
  [DarlingCollectorRunnerTests]="1:the Query Store plan capture test, which needs a database with Query Store activity the container does not have"
  [XeShredGateLiveSqlTests]="1:the threshold-zero test, which runs only where 'blocked process threshold (s)' is 0 while the leg sets it above 0 for XeTargetByAddressLiveSqlTests"
)

mkdir -p "${results}"

# The listing: one JSON array line among the host's other output.
listing="$(dotnet "${runner}" -noColor -trait "LiveSql=leg" -trait- "Platform=Windows" -list classes/json 2>"${results}/list.err")" || {
  echo "::error::The class listing failed."
  tail -n 20 "${results}/list.err"
  exit 1
}
printf '%s\n' "${listing}" | grep -E '^\s*\[' | python3 -c 'import json,sys
for c in sorted(json.loads(sys.stdin.read())): print(c)' > "${results}/classes.txt" || {
  echo "::error::The class listing held no JSON array."
  exit 1
}
count="$(wc -l < "${results}/classes.txt")"
if [ "${count}" -eq 0 ]; then
  echo "::error::No class carries [Trait(\"LiveSql\", \"leg\")], so the leg would run nothing."
  exit 1
fi
echo "${count} classes in the live SQL leg"

: > "${results}/table.tsv"
bad=0
while IFS= read -r class; do
  name="${class##*.}"
  code=0
  SECONDS=0
  dotnet "${runner}" -noColor -longRunning 120 -trait- "Platform=Windows" -class "${class}" -xml "${results}/${name}.xml" > "${results}/${name}.log" 2>&1 || code=$?
  seconds="${SECONDS}"
  summary="$(grep -E 'Total: [0-9]+' "${results}/${name}.log" | tail -n 1 || true)"
  total="$(sed -n 's/.*Total: \([0-9]*\),.*/\1/p' <<< "${summary}")"
  errors="$(sed -n 's/.*Errors: \([0-9]*\),.*/\1/p' <<< "${summary}")"
  failed="$(sed -n 's/.*Failed: \([0-9]*\),.*/\1/p' <<< "${summary}")"
  skipped="$(sed -n 's/.*Skipped: \([0-9]*\),.*/\1/p' <<< "${summary}")"
  total="${total:-0}"; errors="${errors:-0}"; failed="${failed:-0}"; skipped="${skipped:-0}"

  verdict="ok"
  if [ "${code}" -ne 0 ] || [ "${failed}" -ne 0 ] || [ "${errors}" -ne 0 ]; then
    verdict="FAILED (exit ${code})"
  elif [ "${total}" -eq 0 ]; then
    verdict="FAILED (no test ran)"
  elif [ "${skipped}" -ne 0 ]; then
    allowed="${allowed_skips[${name}]:-0:}"
    if [ "${skipped}" -le "${allowed%%:*}" ]; then
      verdict="ok (${skipped} skipped, allowed: ${allowed#*:})"
    else
      verdict="FAILED (${skipped} skipped, ${allowed%%:*} allowed)"
    fi
  fi
  printf '%s\t%s\t%s\t%s\t%s\t%ss\t%s\n' "${name}" "${total}" "${failed}" "${errors}" "${skipped}" "${seconds}" "${verdict}" >> "${results}/table.tsv"
  echo "${name}: total ${total}, failed ${failed}, errors ${errors}, skipped ${skipped}, ${seconds}s: ${verdict}"
  if [[ "${verdict}" == FAILED* ]]; then
    bad=$((bad + 1))
    # The failing tests and their first lines; the whole output is in the artifact.
    grep -E -A 6 '\[FAIL\]' "${results}/${name}.log" | head -n 60 || true
    grep -E -A 2 '\[SKIP\]' "${results}/${name}.log" | head -n 12 || true
  fi
done < "${results}/classes.txt"

if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  {
    echo "### Darling live SQL leg: ${count} classes, ${bad} failed (#10276)"
    echo ''
    echo '| class | total | failed | errors | skipped | time | result |'
    echo '| --- | ---: | ---: | ---: | ---: | ---: | --- |'
    while IFS=$'\t' read -r c t f e s sec v; do echo "| ${c} | ${t} | ${f} | ${e} | ${s} | ${sec} | ${v} |"; done < "${results}/table.tsv"
  } >> "${GITHUB_STEP_SUMMARY}"
fi

if [ "${bad}" -ne 0 ]; then
  echo "::error::${bad} of ${count} live SQL classes failed."
  exit 1
fi
