#!/usr/bin/env bash
# #11794: writes one commit status with three tries. Run 49530188536 of pr.yml lost its final `CI result` write to a reply gh could not
# parse (`unexpected end of JSON input`): the write was made once, so every leg green still left the status pending for 80 minutes,
# until the failed job was rerun by hand. A single bad reply from the API is not worth a stuck pull request, so a failed write is
# repeated after 5 s and then after 15 s. Each failed try prints a ::warning:: with what gh said. Exit 0 as soon as one write
# succeeds, and exit 1 after the third failure, so a caller under `set -e` fails its step only when the status really was not set.
#
# Usage: post-commit-status.sh <repo> <sha> <state> <context> <description> <target_url>
# Needs GH_TOKEN in the environment (the callers have it). The fields and the discarded reply are what each caller wrote before:
#   gh api repos/<repo>/statuses/<sha> -f state=<state> -f context=<context> -f description=<description> -f target_url=<target_url>
# POST_STATUS_SLEEPS (default "5 15") is the pause before the second and the third try, in seconds, one number per pause. The
# committed test (.github/scripts/tests/post-commit-status-test.py) sets it to "0 0" so it runs fast.
set -uo pipefail

if [ "$#" -ne 6 ]; then
  echo "::error title=Commit status not set::post-commit-status.sh takes repo, sha, state, context, description and target_url (got $# arguments)."
  exit 2
fi
repo="$1" sha="$2" state="$3" context="$4" description="$5" target_url="$6"

read -r -a pauses <<< "${POST_STATUS_SLEEPS:-5 15}"
tries=$(( ${#pauses[@]} + 1 ))
attempt=1
while :; do
  # stderr into the capture, the reply (stdout) to /dev/null
  if err=$(gh api "repos/${repo}/statuses/${sha}" -f state="${state}" -f context="${context}" \
      -f description="${description}" -f target_url="${target_url}" 2>&1 > /dev/null); then
    exit 0
  fi
  echo "::warning title=Commit status write failed::Setting '${context}' to ${state} on ${sha:0:12} failed on try ${attempt} of ${tries}: ${err//$'\n'/ }"
  [ "${attempt}" -ge "${tries}" ] && exit 1
  sleep "${pauses[$((attempt - 1))]}"
  attempt=$((attempt + 1))
done
