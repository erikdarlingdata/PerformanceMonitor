#!/usr/bin/env bash
set -euo pipefail

# The payload's draft flag is as old as the event. A push to a draft and `gh pr ready` seconds apart start the push run
# last: it cancels the ready run and its payload still says draft, so it would run the narrow draft scope and the ready
# head would get a `CI result` without the full suite. Read the live state instead; if the call fails, keep the payload's value.
if [ "${EVENT_NAME}" = "pull_request" ]; then
  if live_draft=$(gh api "repos/${GITHUB_REPOSITORY}/pulls/${PR_NUMBER}" --jq '.draft' 2>/dev/null) && [[ "${live_draft}" =~ ^(true|false)$ ]]; then
    if [ "${live_draft}" != "${IS_DRAFT}" ]; then
      echo "::notice title=Draft state read live::The pull request is draft=${live_draft} now, but the event payload said draft=${IS_DRAFT}. Using the live state."
    fi
    IS_DRAFT="${live_draft}"
  else
    echo "::notice title=Draft state read from the payload::The pull request API call failed, so the event payload's draft=${IS_DRAFT} is used."
  fi
fi

# A pull request lists its files through the API. A dev push (#7819) lists the pushed commit's files, HEAD^1..HEAD, when it is
# one commit on top of the ref's previous tip (`before`) and not forced; any other push gets one path no area knows, so
# the plan runs every area. A workflow_dispatch run has no list and runs every area.
: > changed.txt
if [ "${EVENT_NAME}" = "push" ]; then
  parent=$(git rev-parse -q --verify HEAD^1 2>/dev/null || true)
  if [ "${PUSH_FORCED}" = "true" ]; then
    echo "::warning title=Forced push::The push was forced, so its change cannot be read as one commit. Running every area."
    echo "unknown/push-was-forced" > changed.txt
  elif [ -z "${parent}" ] || [ "${parent}" != "${PUSH_BEFORE}" ]; then
    echo "::warning title=Push of more than one commit::The pushed commit's parent is not the ref's previous tip (${PUSH_BEFORE:0:9}), so the change cannot be read as one commit. Running every area."
    echo "unknown/push-of-more-than-one-commit" > changed.txt
  elif ! git diff --name-only HEAD^1 HEAD > changed.part; then
    echo "::warning title=Changed-file list unavailable::git diff failed, so the pushed commit's files are unknown. Running every area."
    echo "unknown/push-diff-unavailable" > changed.txt
  else
    mv changed.part changed.txt
  fi
fi
if [ "${EVENT_NAME}" = "pull_request" ]; then
  # The files API can fail (a 5xx, a rate limit) and caps its list at 3000 files. Either way the list cannot be
  # trusted, so give the plan one path no area knows: it then runs every area, and the PR is slower, not red.
  if gh api --paginate "repos/${GITHUB_REPOSITORY}/pulls/${PR_NUMBER}/files?per_page=100" --jq '.[].filename' > changed.part; then
    mv changed.part changed.txt
    if [ "$(wc -l < changed.txt)" -ge 3000 ]; then
      echo "::warning title=Changed-file list may be cut::The files API returned 3000 or more files, its limit, so the list may be cut short. Running every area."
      echo "unknown/changed-files-cut-off" > changed.txt
    fi
  else
    echo "::warning title=Changed-file list unavailable::The pull request files API call failed, so the changed files are unknown. Running every area."
    echo "unknown/changed-files-unavailable" > changed.txt
  fi
fi
echo "$(wc -l < changed.txt) changed file(s)"

# #10053: the build jobs set DECIDE_ONLY=true. They ask only whether this run builds, from the same event, base, draft state, labels
# and changed files, so they take no map and read no test source.
if [ "${DECIDE_ONLY:-false}" = "true" ]; then
  python -I .github/scripts/ci-plan.py --decide-only --event "${EVENT_NAME}" --base "${BASE_REF}" --head-ref "${HEAD_REF}" \
    --draft "${IS_DRAFT}" --labels "${LABELS}" --files-file changed.txt --github-output "${GITHUB_OUTPUT}"
  exit 0
fi

# --map turns the map rule on for a pull request that is ready for review (#7728). Any failure of the map, its download,
# its parse or its age, makes the plan run every class its areas select, and `why` says so.
python -I .github/scripts/ci-plan.py --event "${EVENT_NAME}" --base "${BASE_REF}" --head-ref "${HEAD_REF}" \
  --draft "${IS_DRAFT}" --labels "${LABELS}" --files-file changed.txt --github-output "${GITHUB_OUTPUT}" \
  --map "${MAP_FILE}" --map-error "${MAP_ERROR}" --class-lists-dir ci-class-lists
