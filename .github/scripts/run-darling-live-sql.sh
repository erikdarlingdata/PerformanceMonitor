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
# before the first class. LIVE_SQL_CONTAINER (default darling-live-sql) is the SQL Server container the server baseline is set in, through
# docker exec, before each class.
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

# The tests that skip on one SQL Server in a plain container, by class and test name, each with the start of the skip reason it gives
# there. Every other test must run, and an allowed test must skip with that reason: a test that starts to skip for another cause (a missing
# variable, a missing grant, a server without a feature), in these classes too, turns the leg red. The reason is checked on every skipped
# row of a test, so a theory's rows each give it.
declare -A allowed_skips=(
  # It reads the per-install attention session of a server that holds real monitoring data, and runs only in read-only mode.
  [AttentionCollectorLiveSqlTests.ExistingInstallSession_ReadOnlyBatchRunsGreen]="Runs with DARLING_TEST_SQL_READONLY=1 only:"
  # It needs a server restarted with MEMORY_OPTIMIZED TEMPDB_METADATA on.
  [ColumnStatsEndToEndLiveTests.MemoryOptimizedTempdbMetadata_NoError41317]="Set DARLING_TEST_SQL_MEMOPT_TEMPDB to a server with MEMORY_OPTIMIZED TEMPDB_METADATA = ON"
)

# The server state every class starts from. The classes run one after another on one server, and a class that changes a server setting
# restores it in a finally block, which a class stopped at its time limit never reaches. So the run sets these again, as sa, before each
# class: 'blocked process threshold (s)' at 5 (XeTargetByAddressLiveSqlTests reads the gate verdict the blocked-process batch gives only
# above 0, and XeShredGateLiveSqlTests sets it to 0 for its threshold-off test) and 'show advanced options' on, which that setting needs.
container="${LIVE_SQL_CONTAINER:-darling-live-sql}"
baseline_sql="SET NOCOUNT ON; EXEC sp_configure 'show advanced options', 1; RECONFIGURE; EXEC sp_configure 'blocked process threshold (s)', 5; RECONFIGURE;"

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

# The listing: a JSON array of class names among the host's other output. The parser reads the output from each "[" until one parses as
# an array of strings, so an array the host spreads over several lines reads the same as one on a single line.
listing="$(dotnet "${runner}" -noColor -trait "${leg_trait}" -trait- "Platform=Windows" -list classes/json 2>"${results}/list.err")" || {
  echo "::error::The class listing failed."
  tail -n 20 "${results}/list.err"
  exit 1
}
printf '%s\n' "${listing}" | python3 -c 'import json,sys
text = sys.stdin.read()
decoder = json.JSONDecoder()
at = text.find("[")
while at >= 0:
    try:
        value, _ = decoder.raw_decode(text, at)
    except ValueError:
        value = None
    if isinstance(value, list) and all(isinstance(c, str) for c in value):
        for c in sorted(value): print(c)
        sys.exit(0)
    at = text.find("[", at + 1)
sys.exit(1)' > "${results}/all-classes.txt" || {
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
# sa sets the baseline before every class and scaffolds the classes in runs_as_sa.
: "${DARLING_TEST_SQL_ADMIN_USER:?DARLING_TEST_SQL_ADMIN_USER}" "${DARLING_TEST_SQL_ADMIN_PASSWORD:?DARLING_TEST_SQL_ADMIN_PASSWORD}"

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
  fi
  SECONDS=0
  # The baseline, as sa; the password reaches sqlcmd through the environment, never a command line.
  baseline_code=0
  SQLCMDPASSWORD="${DARLING_TEST_SQL_ADMIN_PASSWORD}" docker exec -e SQLCMDPASSWORD "${container}" /opt/mssql-tools18/bin/sqlcmd -C -No -S localhost \
    -U "${DARLING_TEST_SQL_ADMIN_USER}" -b -Q "${baseline_sql}" > "${results}/${name}.baseline.log" 2>&1 || baseline_code=$?
  if [ "${baseline_code}" -ne 0 ]; then
    code="${baseline_code}"
    : > "${results}/${name}.log"
  else
    # The pair is swapped inside a subshell, so the password is never on a command line.
    (
      if [ "${as_sa}" = 1 ]; then
        export DARLING_TEST_SQL_USER="${DARLING_TEST_SQL_ADMIN_USER}" DARLING_TEST_SQL_PASSWORD="${DARLING_TEST_SQL_ADMIN_PASSWORD}"
      fi
      exec timeout --kill-after=30 "${class_timeout}" dotnet "${runner}" -noColor -longRunning 120 -trait- "Platform=Windows" -class "${class}" -xml "${results}/${name}.xml"
    ) > "${results}/${name}.log" 2>&1 || code=$?
  fi
  seconds="${SECONDS}"
  summary_line="$(grep -E 'Total: [0-9]+' "${results}/${name}.log" | tail -n 1 || true)"
  total="$(sed -n 's/.*Total: \([0-9]*\),.*/\1/p' <<< "${summary_line}")"
  errors="$(sed -n 's/.*Errors: \([0-9]*\),.*/\1/p' <<< "${summary_line}")"
  failed="$(sed -n 's/.*Failed: \([0-9]*\),.*/\1/p' <<< "${summary_line}")"
  skipped="$(sed -n 's/.*Skipped: \([0-9]*\),.*/\1/p' <<< "${summary_line}")"
  total="${total:-0}"; errors="${errors:-0}"; failed="${failed:-0}"; skipped="${skipped:-0}"

  verdict="ok"
  if [ "${baseline_code}" -ne 0 ]; then
    verdict="FAILED (the server baseline could not be set, exit ${baseline_code}, so the class did not run: $(tr '\r\n' '  ' < "${results}/${name}.baseline.log" | cut -c1-200))"
  elif [ "${code}" -eq 124 ] || [ "${code}" -eq 137 ]; then
    verdict="FAILED (no result after ${class_timeout}s, the class was stopped)"
  elif [ "${code}" -ne 0 ] || [ "${failed}" -ne 0 ] || [ "${errors}" -ne 0 ]; then
    verdict="FAILED (exit ${code})"
  elif [ "${total}" -eq 0 ]; then
    verdict="FAILED (no test ran)"
  elif [ "${skipped}" -ne 0 ]; then
    # Every skipped row out of the host's xml, its method and its reason on one line (tab between them); each must be a test allowed_skips
    # names, skipped with the reason allowed_skips gives for it.
    skipped_rows="$(python3 -c 'import sys
import xml.etree.ElementTree as ET
try:
    tests = list(ET.parse(sys.argv[1]).iter("test"))
except (OSError, ET.ParseError):
    tests = []
for t in tests:
    if t.get("result") == "Skip":
        reason = " ".join((t.findtext("reason") or "").split())
        print((t.get("method") or "") + "\t" + reason)' "${results}/${name}.xml")"
    unlisted=""
    wrong_reason=""
    reasons=""
    rows=0
    while IFS=$'\t' read -r method reason; do
      [ -n "${method}" ] || continue
      rows=$((rows + 1))
      expected="${allowed_skips[${name}.${method}]:-}"
      if [ -z "${expected}" ]; then
        unlisted="${unlisted}${unlisted:+, }${method}"
      elif [[ "${reason}" != "${expected}"* ]]; then
        wrong_reason="${wrong_reason}${wrong_reason:+; }${method} skipped with \"${reason}\", not \"${expected}...\""
      else
        reasons="${reasons}${reasons:+; }${method}: ${expected}"
      fi
    done <<< "${skipped_rows}"
    if [ "${rows}" -eq 0 ]; then
      verdict="FAILED (${skipped} skipped, and the xml names none of them)"
    elif [ "${rows}" -ne "${skipped}" ]; then
      verdict="FAILED (${skipped} skipped, and the xml names ${rows})"
    elif [ -n "${unlisted}" ]; then
      verdict="FAILED (skipped, and not allowed: ${unlisted})"
    elif [ -n "${wrong_reason}" ]; then
      verdict="FAILED (skipped for another reason: ${wrong_reason})"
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
