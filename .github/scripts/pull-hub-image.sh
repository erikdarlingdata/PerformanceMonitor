#!/usr/bin/env bash
# Pulls a Docker Hub image and prints the reference it pulled, so the caller runs that reference (#11895).
# Docker Hub sometimes refuses an anonymous pull with "failed to fetch oauth token" or "authentication required". Each of
# three rounds tries docker.io and then mirror.gcr.io, Google's public Hub mirror with the same repository paths and digests.
# Usage: pull-hub-image.sh <repository[:tag][@sha256:digest]>   stdout: the pulled reference, docker's own output: stderr.
set -u

image="${1:?usage: pull-hub-image.sh <repository[:tag][@sha256:digest]>}"
wait_seconds="${PULL_HUB_IMAGE_WAIT:-5}"

for round in 1 2 3; do
  for registry in docker.io mirror.gcr.io; do
    if docker pull --quiet "${registry}/${image}" >&2; then
      echo "${registry}/${image}"
      exit 0
    fi
  done
  if [ "${round}" -lt 3 ]; then
    sleep "${wait_seconds}"
  fi
done

echo "::error::Docker Hub and mirror.gcr.io both refused ${image} three times. This is a registry error, not a product failure: re-run the job." >&2
exit 1
