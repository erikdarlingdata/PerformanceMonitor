#!/usr/bin/env bash
# Runs the Darling.Tests classes of the nightly live SQL leg (#10276): every class labelled [Trait("LiveSql", "leg")], one test
# host per class, against the SQL Server and the store the workflow started.
#
#   run-darling-live-sql.sh <results-dir>
#
# The server, the logins and the store come from the environment the workflow sets: DARLING_TEST_SQL, the product's monitoring login
# (DARLING_TEST_SQL_USER and DARLING_TEST_SQL_PASSWORD), sa for scaffolding (DARLING_TEST_SQL_ADMIN_USER and
# DARLING_TEST_SQL_ADMIN_PASSWORD) and DARLING_TEST_PG. Run from the repository root, after Darling.Tests was built in Release with
# -p:DarlingTestsWithoutViewer=true.
#
# A class runs alone, in its own test host, one after the other: the classes create and drop server-level objects (Extended
# Events sessions, a memory-optimized filegroup, configuration values) on the one server they share, and a second class running
# beside them would see that. A class fails the leg when its host exits non-zero, when it exceeds its time limit, when it reports no
# test (a wrong class name or a trait filter that left everything out runs nothing and exits 0), or when it skips a test that
# allowed_skips below does not name. LiveSqlLegCensusTests keeps every class that reads DARLING_TEST_SQL labelled, so a new class
# reaches this list by carrying the trait. The Linux build leaves out every test file that names the Viewer or WPF, and a labelled
# class in such a file would never run, so the leg fails when a left-out file carries the trait.
#
# LIVE_SQL_CLASS_TIMEOUT (seconds, default 900) is the limit of one class. LIVE_SQL_CLASS_FILTER (an extended regular expression
# over the class names, default every class) runs part of the leg by hand. LIVE_SQL_PREFLIGHT_ONLY=1 stops after the checks that come
# before the first class.
set -uo pipefail

results="${1:?results directory}"
runner="Darling/Darling.Tests/bin/Release/net10.0/Darling.Tests.dll"
left_out="Darling/Darling.Tests/obj/Release/net10.0/left-out-test-files.txt"
# The trait that puts a class in the leg is one line, Name=Value, in a file that LiveSqlLegCensusTests reads as well.
leg_trait_file=".github/scripts/live-sql-leg-trait.txt"
leg_trait="$(tr -d '\r\n' < "${leg_trait_file}" 2>/dev/null || true)"
if [[ "${leg_trait}" != ?*=?* ]]; then
  echo "::error file=${leg_trait_file}::${leg_trait_file} must hold the leg's trait as one line, Name=Value (for example LiveSql=leg)."
  exit 1
fi
class_timeout="${LIVE_SQL_CLASS_TIMEOUT:-900}"
class_filter="${LIVE_SQL_CLASS_FILTER:-.}"

# The tests that skip on one SQL Server in a plain container, by class and test name, and why. Every other test must run, so a test
# that starts to skip (a missing variable, a server without a feature), in these classes too, turns the leg red.
declare -A allowed_skips=(
  [AttentionCollectorLiveSqlTests.ExistingInstallSession_ReadOnlyBatchRunsGreen]="reads the per-install attention session of a server that holds real monitoring data, and runs only in read-only mode"
  [ColumnStatsEndToEndLiveTests.MemoryOptimizedTempdbMetadata_NoError41317]="needs a server restarted with MEMORY_OPTIMIZED TEMPDB_METADATA on"
  [XeShredGateLiveSqlTests.BlockedProcessBatch_ThresholdZero_ReadsNothingOfTheSession]="runs only where 'blocked process threshold (s)' is 0, while the leg sets it above 0 for XeTargetByAddressLiveSqlTests"
)

# The classes that still run entirely as sa, and why. Every other class runs as the monitoring login, which the product's own grant script
# made (create-darling-live-sql-login.sh): DARLING_TEST_SQL_USER and DARLING_TEST_SQL_PASSWORD. These classes build their scaffolding (databases,
# logins, tables and procedures in tempdb, Extended Events sessions) and the connections the product code under test uses from that one pair,
# so as the login they fail on the scaffolding before the product's permissions are tried. A class leaves this list when it reads the admin
# pair (DARLING_TEST_SQL_ADMIN_USER and DARLING_TEST_SQL_ADMIN_PASSWORD) for the scaffolding and the main pair for the product connections.
declare -A runs_as_sa=(
  [AttentionCollectorLiveSqlTests]="creates procedures in tempdb"
  [AzureDatabaseGrantLiveSqlTests]="creates logins and users"
  [BlockingHeadEvidenceLiveSqlTests]="creates a scratch database"
  [CollectorSchemaLockLiveSqlTests]="creates a scratch database"
  [ColumnStatsEndToEndLiveTests]="creates scratch databases and logins"
  [DarlingCollectorRunnerTests]="creates a scratch database"
  [DatabaseProtectionLiveSqlTests]="creates scratch databases and logins, and cycles the error log"
  [DmvBlockingSnapshotSelfBlockerLiveSqlTests]="creates a table in tempdb"
  [ForcedPlanCollectorNoXmlLiveTests]="creates a scratch database"
  [ForcedPlanVariantLiveTests]="creates a scratch database"
  [MonitoringGrantScriptLiveSqlTests]="creates logins and databases, since it tests the grant script itself"
  [PlanForceToolLiveTests]="creates scratch databases"
  [ProcedureStatsDeferredPlanFetchLiveTests]="creates a scratch database"
  [QueryStatsDeferredPlanFetchLiveTests]="creates scratch databases"
  [QueryStatsReadWatermarkLiveSqlTests]="creates a scratch database"
  [QueryStoreReplicaReadsLiveSqlTests]="creates a scratch database"
  [QueryStoreSplitJoinsLiveTests]="creates a scratch database"
  [QueryStoreTopNFetchLiveTests]="creates scratch databases"
  [QueryStoreUnicodeDatabaseNameLiveSqlTests]="creates a scratch database"
  [ReadableSecondaryQueryStoreGateLiveTests]="creates scratch databases"
  [RemediationLiveSqlTests]="creates scratch databases"
  [RingBufferAmpersandLiveSqlTests]="creates a scratch database"
  [SchemaCaptureEndToEndLiveTests]="creates scratch databases"
  [SchemaCatalogLiveSqlTests]="creates scratch databases"
  [SchemaChangesXeSessionLiveSqlTests]="creates a scratch database"
  [SchemaEventLiveSqlTests]="creates a scratch database"
  [StallWaitProbeLiveTests]="creates a table in tempdb"
)

summary() {
  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
    printf '%s\n' "$@" >> "${GITHUB_STEP_SUMMARY}"
  fi
}

mkdir -p "${results}"

# A labelled class in a file the Linux build left out never runs, and nothing else would say so.
if [ ! -f "${left_out}" ]; then
  echo "::error::${left_out} is missing, so the build did not run with -p:DarlingTestsWithoutViewer=true and the leg cannot tell which test files it left out."
  exit 1
fi
trait_name="${leg_trait%%=*}"
trait_value="${leg_trait#*=}"
dropped=0
while IFS= read -r line; do
  file="${line%%: *}"
  file="${file%$'\r'}"
  [ -n "${file}" ] || continue
  path="Darling/Darling.Tests/${file}"
  if [ -f "${path}" ] && grep -Eq "Trait\(\"${trait_name}\", *\"${trait_value}\"\)" "${path}"; then
    echo "::error file=${path}::${file} carries [Trait(\"${trait_name}\", \"${trait_value}\")] and the Linux build leaves it out (${line#*: }), so its tests never run in the leg."
    dropped=$((dropped + 1))
  fi
done < "${left_out}"
if [ "${dropped}" -ne 0 ]; then
  exit 1
fi

# The listing: one JSON array line among the host's other output.
listing="$(dotnet "${runner}" -noColor -trait "${leg_trait}" -trait- "Platform=Windows" -list classes/json 2>"${results}/list.err")" || {
  echo "::error::The class listing failed."
  tail -n 20 "${results}/list.err"
  exit 1
}
printf '%s\n' "${listing}" | grep -E '^\s*\[' | python3 -c 'import json,sys
for c in sorted(json.loads(sys.stdin.read())): print(c)' > "${results}/all-classes.txt" || {
  echo "::error::The class listing held no JSON array."
  exit 1
}
if [ ! -s "${results}/all-classes.txt" ]; then
  echo "::error::No class carries [Trait(\"${trait_name}\", \"${trait_value}\")], so the leg would run nothing."
  exit 1
fi
grep -E "${class_filter}" "${results}/all-classes.txt" > "${results}/classes.txt" || true
count="$(wc -l < "${results}/classes.txt")"
if [ "${count}" -eq 0 ]; then
  echo "::error::No class matches LIVE_SQL_CLASS_FILTER, so the leg would run nothing."
  exit 1
fi
echo "${count} classes in the live SQL leg"
if [ "${LIVE_SQL_PREFLIGHT_ONLY:-0}" = 1 ]; then
  exit 0
fi

# The step summary grows as each class ends, so a class that hangs or a step that times out leaves the classes before it on the page.
summary "### Darling live SQL leg: ${count} classes (#10276)" '' '| class | runs as | total | failed | errors | skipped | time | result |' '| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |'

: > "${results}/table.tsv"
bad=0
while IFS= read -r class; do
  name="${class##*.}"
  code=0
  as_who="the monitoring login"
  as_sa=0
  if [ -n "${runs_as_sa[${name}]:-}" ]; then
    as_who="sa (${runs_as_sa[${name}]})"
    as_sa=1
    : "${DARLING_TEST_SQL_ADMIN_USER:?DARLING_TEST_SQL_ADMIN_USER}" "${DARLING_TEST_SQL_ADMIN_PASSWORD:?DARLING_TEST_SQL_ADMIN_PASSWORD}"
  fi
  SECONDS=0
  # The pair is swapped inside a subshell, so the password is never on a command line.
  (
    if [ "${as_sa}" = 1 ]; then
      export DARLING_TEST_SQL_USER="${DARLING_TEST_SQL_ADMIN_USER}" DARLING_TEST_SQL_PASSWORD="${DARLING_TEST_SQL_ADMIN_PASSWORD}"
    fi
    exec timeout --kill-after=30 "${class_timeout}" dotnet "${runner}" -noColor -longRunning 120 -trait- "Platform=Windows" -class "${class}" -xml "${results}/${name}.xml"
  ) > "${results}/${name}.log" 2>&1 || code=$?
  seconds="${SECONDS}"
  summary_line="$(grep -E 'Total: [0-9]+' "${results}/${name}.log" | tail -n 1 || true)"
  total="$(sed -n 's/.*Total: \([0-9]*\),.*/\1/p' <<< "${summary_line}")"
  errors="$(sed -n 's/.*Errors: \([0-9]*\),.*/\1/p' <<< "${summary_line}")"
  failed="$(sed -n 's/.*Failed: \([0-9]*\),.*/\1/p' <<< "${summary_line}")"
  skipped="$(sed -n 's/.*Skipped: \([0-9]*\),.*/\1/p' <<< "${summary_line}")"
  total="${total:-0}"; errors="${errors:-0}"; failed="${failed:-0}"; skipped="${skipped:-0}"

  verdict="ok"
  if [ "${code}" -eq 124 ] || [ "${code}" -eq 137 ]; then
    verdict="FAILED (no result after ${class_timeout}s, the class was stopped)"
  elif [ "${code}" -ne 0 ] || [ "${failed}" -ne 0 ] || [ "${errors}" -ne 0 ]; then
    verdict="FAILED (exit ${code})"
  elif [ "${total}" -eq 0 ]; then
    verdict="FAILED (no test ran)"
  elif [ "${skipped}" -ne 0 ]; then
    # The skipped tests, by name, out of the host's xml; each must be one allowed_skips names.
    skipped_names="$(python3 -c 'import sys
import xml.etree.ElementTree as ET
try:
    tests = list(ET.parse(sys.argv[1]).iter("test"))
except (OSError, ET.ParseError):
    tests = []
for name in sorted({t.get("method") or "" for t in tests if t.get("result") == "Skip"}):
    print(name)' "${results}/${name}.xml")"
    unlisted=""
    reasons=""
    while IFS= read -r method; do
      [ -n "${method}" ] || continue
      if [ -n "${allowed_skips[${name}.${method}]:-}" ]; then
        reasons="${reasons}${reasons:+; }${method}: ${allowed_skips[${name}.${method}]}"
      else
        unlisted="${unlisted}${unlisted:+, }${method}"
      fi
    done <<< "${skipped_names}"
    if [ -z "${skipped_names}" ]; then
      verdict="FAILED (${skipped} skipped, and the xml names none of them)"
    elif [ -n "${unlisted}" ]; then
      verdict="FAILED (skipped, and not allowed: ${unlisted})"
    else
      verdict="ok (${skipped} skipped, allowed: ${reasons})"
    fi
  fi
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%ss\t%s\n' "${name}" "${as_who}" "${total}" "${failed}" "${errors}" "${skipped}" "${seconds}" "${verdict}" >> "${results}/table.tsv"
  summary "| ${name} | ${as_who} | ${total} | ${failed} | ${errors} | ${skipped} | ${seconds}s | ${verdict} |"
  echo "${name} (as ${as_who}): total ${total}, failed ${failed}, errors ${errors}, skipped ${skipped}, ${seconds}s: ${verdict}"
  if [[ "${verdict}" == FAILED* ]]; then
    bad=$((bad + 1))
    # The failing tests and their first lines; the whole output is in the artifact.
    grep -E -A 6 '\[FAIL\]' "${results}/${name}.log" | head -n 60 || true
    grep -E -A 2 '\[SKIP\]' "${results}/${name}.log" | head -n 12 || true
    if [ "${code}" -eq 124 ] || [ "${code}" -eq 137 ]; then
      tail -n 12 "${results}/${name}.log"
    fi
  fi
done < "${results}/classes.txt"

summary '' "${bad} of ${count} classes failed."

if [ "${bad}" -ne 0 ]; then
  echo "::error::${bad} of ${count} live SQL classes failed."
  exit 1
fi
