#!/usr/bin/env bash
set -euo pipefail

# A pull request lists its files through the API. A dev push (#7819) lists the pushed commit's files, HEAD^1..HEAD, when it is
# one commit on top of the ref's previous tip (`before`) and not forced; any other push gets one path no area knows, so
# the plan runs every area. A workflow_dispatch run has no list and runs every area.
: > changed.txt
# #10838: the path rules read the whole API list, even when the plan reads the cut-off marker below. rules_file stays changed.txt
# unless a cut-off list was swapped out.
rules_file=changed.txt
if [ "${EVENT_NAME}" = "push" ]; then
  parent=$(git rev-parse -q --verify HEAD^1 2>/dev/null || true)
  if [ "${PUSH_FORCED}" = "true" ]; then
    echo "::warning title=Forced push::The push was forced, so its change cannot be read as one commit. Running every area."
    echo "unknown/push-was-forced" > changed.txt
  elif [ -z "${parent}" ] || [ "${parent}" != "${PUSH_BEFORE}" ]; then
    echo "::warning title=Push of more than one commit::The pushed commit's parent is not the ref's previous tip (${PUSH_BEFORE:0:9}), so the change cannot be read as one commit. Running every area."
    echo "unknown/push-of-more-than-one-commit" > changed.txt
  # #10828: --no-renames lists a renamed file as a delete of its old path and an add of its new one. By default git lists only
  # the new path, so a file moved out of a build input (a .cs file moved under docs/) planned as a docs-only change.
  elif ! git diff --name-only --no-renames HEAD^1 HEAD > changed.part; then
    echo "::warning title=Changed-file list unavailable::git diff failed, so the pushed commit's files are unknown. Running every area."
    echo "unknown/push-diff-unavailable" > changed.txt
  else
    mv changed.part changed.txt
  fi
fi
if [ "${EVENT_NAME}" = "pull_request" ]; then
  # The files API can fail (a 5xx, a rate limit) and caps its list at 3000 files. Either way the list cannot be
  # trusted, so give the plan one path no area knows: it then runs every area, and the PR is slower, not red.
  # #10828: for a renamed file the API's `filename` is the new path and `previous_filename` the old one. The plan reads both, so
  # a file moved out of a build input (a .cs file moved under docs/) still counts as a change to that input.
  if gh api --paginate "repos/${GITHUB_REPOSITORY}/pulls/${PR_NUMBER}/files?per_page=100" --jq '.[] | .filename, (.previous_filename // empty)' > changed.part; then
    mv changed.part changed.txt
    # The 3000 cap is the API's count of files, and this check counts lines, where each rename now adds one. A list cut at the cap
    # always holds 3000 lines or more, so the check still fires. A PR under the cap whose renames reach 3000 lines fires early and
    # runs every area: slower, never wrong.
    if [ "$(wc -l < changed.txt)" -ge 3000 ]; then
      echo "::warning title=Changed-file list may be cut::The files API returned 3000 or more lines (each renamed file adds two, its new path and its old one), and 3000 files is its limit, so the list may be cut short. Running every area."
      # #10838: keep the full list for the path rules. The marker below matches no rule, so a deprecated/ edit in a long list passed.
      mv changed.txt changed-all.txt
      rules_file=changed-all.txt
      echo "unknown/changed-files-cut-off" > changed.txt
    fi
  else
    echo "::warning title=Changed-file list unavailable::The pull request files API call failed, so the changed files are unknown. Running every area."
    echo "unknown/changed-files-unavailable" > changed.txt
  fi
fi
echo "$(wc -l < changed.txt) changed file(s)"

# #10053: the build jobs set DECIDE_ONLY=true. They ask only whether this run builds, from the same event, base, labels
# and changed files, so they take no map and read no test source.
if [ "${DECIDE_ONLY:-false}" = "true" ]; then
  python -I .github/scripts/ci-plan.py --decide-only --event "${EVENT_NAME}" --base "${BASE_REF}" --head-ref "${HEAD_REF}" \
    --labels "${LABELS}" --files-file changed.txt --github-output "${GITHUB_OUTPUT}"
  exit 0
fi

# The path rules (ci-path-rules.py): a pull request that changes a file under deprecated/ fails here with the reason,
# before the plan. It runs in the plan job only: the build jobs return above. It reads the full list, not the cut-off marker (#10838).
python -I .github/scripts/ci-path-rules.py --event "${EVENT_NAME}" --base "${BASE_REF}" --head-ref "${HEAD_REF}" \
  --files-file "${rules_file}"

# #10400: the CI quarantine list is read by ci-plan.py (quarantine_list_text): a pull request reads its BASE's copy (HEAD^1 of the
# merge commit), so a line it adds takes no effect on its own run. The ref is dev only for a push or a dispatch on dev.
dev_run=false
if [ "${GITHUB_REF:-}" = "refs/heads/dev" ]; then dev_run=true; fi

# #13072: a pull request's repeat run leaves out what its earlier run passed. ci-repeat.py records what this run tests and reads the
# earlier run. It exits 0 whatever it finds, and with no repeat.json the plan leaves nothing out.
repeat_args=()
if [ "${EVENT_NAME}" = "pull_request" ]; then
  rm -f repeat.json
  python -I .github/scripts/ci-repeat.py --repo "${GITHUB_REPOSITORY}" --pr "${PR_NUMBER}" --run-id "${GITHUB_RUN_ID:-0}" \
    --base "${BASE_REF}" --head-ref "${HEAD_REF}" --head-repo "${HEAD_REPO:-}" --head-sha "${HEAD_SHA:-}" --labels "${LABELS}" \
    --map "${MAP_FILE}" --class-lists-dir ci-class-lists --out repeat.json --github-output "${GITHUB_OUTPUT}" \
    || echo "::warning title=Earlier run (#13072)::ci-repeat.py failed, so no class is left out."
  repeat_args=(--repeat repeat.json)
fi

# --map turns the map rule on for a pull request that is ready for review (#7728). Any failure of the map, its download,
# its parse or its age, makes the plan run every class its areas select, and `why` says so.
python -I .github/scripts/ci-plan.py --event "${EVENT_NAME}" --base "${BASE_REF}" --head-ref "${HEAD_REF}" \
  --labels "${LABELS}" --files-file changed.txt --github-output "${GITHUB_OUTPUT}" \
  --map "${MAP_FILE}" --map-error "${MAP_ERROR}" --class-lists-dir ci-class-lists \
  --quarantine-file .github/ci-quarantine.txt --dev-run "${dev_run}" --summary-file "${GITHUB_STEP_SUMMARY:-}" \
  "${repeat_args[@]}"
