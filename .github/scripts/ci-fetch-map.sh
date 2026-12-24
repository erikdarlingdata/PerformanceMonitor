#!/usr/bin/env bash
set +e
mkdir -p test-map-download
error="no successful nightly run on dev has a test-map artifact"
ids=$(gh run list --repo "${GITHUB_REPOSITORY}" --workflow nightly.yml --branch dev --status success --limit 30 --json databaseId --jq '.[].databaseId' 2>test-map-download/list.err)
if [ -z "${ids}" ]; then
  error="the nightly run list could not be read: $(head -c 200 test-map-download/list.err | tr '\n' ' ')"
fi
for id in ${ids}; do
  if gh run download "${id}" --repo "${GITHUB_REPOSITORY}" --name test-map --dir test-map-download 2>test-map-download/get.err && [ -s test-map-download/test-map.json.gz ]; then
    echo "map_file=test-map-download/test-map.json.gz" >> "${GITHUB_OUTPUT}"
    echo "Fetched the test map of nightly run ${id}."
    exit 0
  fi
  error="the test-map artifact of nightly run ${id} could not be downloaded: $(head -c 200 test-map-download/get.err | tr '\n' ' ')"
done
echo "::warning title=No nightly test map::${error}. The run uses every class its areas select."
echo "map_error=${error}" >> "${GITHUB_OUTPUT}"
exit 0
