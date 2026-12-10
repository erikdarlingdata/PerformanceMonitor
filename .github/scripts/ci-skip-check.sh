#!/usr/bin/env bash
set -uo pipefail
done_count=$(gh api "repos/${GITHUB_REPOSITORY}/commits/${GITHUB_SHA}/statuses?per_page=100" \
  --jq '[.[] | select(.context == "CI full suite" and (.state == "success" or .state == "failure"))] | length' 2>/dev/null) || done_count=""
if [[ "${done_count}" =~ ^[1-9][0-9]*$ ]]; then
  echo "::notice title=Full suite already ran::${GITHUB_SHA} already carries a finished CI full suite status, and dev has not moved since. Nothing to run."
  echo "skip=true" >> "${GITHUB_OUTPUT}"
else
  echo "skip=false" >> "${GITHUB_OUTPUT}"
fi
