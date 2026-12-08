#!/usr/bin/env bash
# #10970: decides whether the failed legs of pr.yml's test matrix failed only in their cleanup steps.
#
# A leg whose test step passed can still go red when its runner is in a bad state afterwards: `Stop PostgreSQL` cannot start
# pwsh (exit -1073741502), the crash-dump upload fails, and `Post Run actions/checkout` fails. None of those says anything
# about the tests, and a rerun only repeats the dice roll. The verdict job runs this script when the matrix result is
# `failure`, and counts the matrix as passed only when it exits 0.
#
# Reads the jobs of this run attempt from the API (GITHUB_REPOSITORY, GITHUB_RUN_ID, GITHUB_RUN_ATTEMPT, GH_TOKEN).
# `--jobs-file <path>` reads a saved jobs answer (the JSON of that API call) with jq instead, for the committed test
# (.github/scripts/tests/ci-forgive-cleanup-legs-test.py), and needs none of those variables. The filter is the same.
# Exit 0: at least one test leg is not a success, and every such leg concluded `failure` (#11000: a cancelled or timed-out leg
# stands, whatever its steps say), has its test step succeeded and only cleanup steps failed. Each forgiven leg is named in a
# ::notice::. Exit 1 on anything else: a leg that did not conclude `failure`, another failed step, a test step that failed,
# was cancelled or skipped, a leg with no steps listed, or no non-success leg found. Exit 2 (#11015): the check could not run (the
# jobs API read failed, the jobs file could not be read, is empty or has no path after --jobs-file, or a variable is missing), so nothing is known about the legs. A caller that
# only asks "forgiven or not" treats 2 like 1, as pr.yml's verdict does. fork-ci-result.py tells 2 apart and writes no status.
#
# #11015: the nightly's publish gate judges the darling-pg shards with the same rule. Its legs have other names, so the job name
# and test step name prefixes are read from FORGIVE_JOB_PREFIX (default `Test leg `) and FORGIVE_TEST_STEP_PREFIX (default
# `Run test leg `). The cleanup step names are the same.
set -uo pipefail

jobs_file=""
if [ "${1:-}" = "--jobs-file" ]; then
  # #11023: exit 2, not 1 (what `${2:?}` gave): a missing path and an empty file check nothing. An empty file reads as no rows, which
  # the filter below would call "no failed leg found" (exit 1). tr also fails on a file that is missing or unreadable.
  jobs_file="${2:-}"
  if [ -z "${jobs_file}" ]; then
    echo "--jobs-file needs a path, so the legs were not checked."
    exit 2
  fi
  if [ -z "$(tr -d '[:space:]' < "${jobs_file}" 2>/dev/null)" ]; then
    echo "The jobs file is missing, unreadable or empty, so the legs were not checked."
    exit 2
  fi
elif [ -z "${GITHUB_REPOSITORY:-}" ] || [ -z "${GITHUB_RUN_ID:-}" ] || [ -z "${GITHUB_RUN_ATTEMPT:-}" ]; then
  # #11015: not exit 1, which says "checked, not forgiven".
  echo "::warning title=Test legs not checked::GITHUB_REPOSITORY, GITHUB_RUN_ID or GITHUB_RUN_ATTEMPT is not set, so the legs were not checked."
  exit 2
fi
job_prefix="${FORGIVE_JOB_PREFIX:-Test leg }"
step_prefix="${FORGIVE_TEST_STEP_PREFIX:-Run test leg }"

# One line per test leg that is not a success: VERDICT<TAB>job name<TAB>detail. The test step is `Run test leg <n>` and the leg
# job is `Test leg <n>/<count>` (pr.yml `test` job). The cleanup steps are the exact names below, plus any `Post ` step.
read -r -d '' filter <<'JQ'
.jobs[]
| select(.name | startswith($job_prefix))
| select(.conclusion != "success")
| (.steps // []) as $steps
| [$steps[] | select(.name | startswith($step_prefix)) | .conclusion] as $test
| [$steps[]
   | select(.conclusion != "success" and .conclusion != "skipped")
   | select((.name == "Stop PostgreSQL" and .conclusion == "failure")
            or (.name == "Upload the leg's crash dumps" and .conclusion == "failure")
            or ((.name | startswith("Post ")) and .conclusion == "failure") | not)
   | "\(.name) (\(.conclusion))"] as $other
| [$steps[] | select(.conclusion == "failure") | .name] as $failed
| if .conclusion != "failure" then "BAD\t\(.name)\tjob is \(.conclusion), and only a failed leg is forgiven"
  elif ($test | length) != 1 then "BAD\t\(.name)\tno single test step found in the job's steps"
  elif $test[0] != "success" then "BAD\t\(.name)\ttest step \($test[0])"
  elif ($other | length) > 0 then "BAD\t\(.name)\tother steps did not pass: \($other | join(", "))"
  elif ($failed | length) == 0 then "BAD\t\(.name)\tjob is \(.conclusion) with no failed step"
  else "OK\t\(.name)\tcleanup steps failed after the tests passed: \($failed | join(", "))"
  end
JQ

# One jq runs the filter in both modes (gh's own --jq cannot take the prefixes). With pipefail, a failed gh read or a jq error
# is a failed read, and that is exit 2: it says nothing about the legs.
if [ -n "${jobs_file}" ]; then
  out=$(jq -r --arg job_prefix "${job_prefix}" --arg step_prefix "${step_prefix}" "${filter}" "${jobs_file}")     || { echo "The jobs file could not be read, so the legs were not checked."; exit 2; }
elif ! out=$(gh api "repos/${GITHUB_REPOSITORY}/actions/runs/${GITHUB_RUN_ID}/attempts/${GITHUB_RUN_ATTEMPT}/jobs?per_page=100" --paginate     | jq -r --arg job_prefix "${job_prefix}" --arg step_prefix "${step_prefix}" "${filter}"); then
  echo "::warning title=Test legs not checked::The jobs API read failed, so the legs were not checked and every failed test leg stands."
  exit 2
fi

forgiven=0
bad=0
while IFS=$'\t' read -r verdict name detail; do
  [ -n "${verdict}" ] || continue
  if [ "${verdict}" = "OK" ]; then
    forgiven=$((forgiven + 1))
    echo "::notice title=#10970 ${name} forgiven::${name}: ${detail}. Its test step succeeded, so the leg counts as passed."
  else
    bad=$((bad + 1))
    echo "${name} stands as a failure: ${detail}"
  fi
done <<< "${out}"

if [ "${bad}" -gt 0 ] || [ "${forgiven}" -eq 0 ]; then
  [ "${forgiven}" -gt 0 ] || [ "${bad}" -gt 0 ] || echo "No failed test leg found in the jobs of this run attempt, so the matrix failure stands."
  exit 1
fi
exit 0
