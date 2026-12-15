#!/usr/bin/env bash
# The cold step of the Darling first-call pass (#11715). The harness runs this before each tool call, as PM_FIRSTCALL_PG_RESTART:
# restart the store's container so PostgreSQL's shared buffers are empty, flush and drop the operating system's page cache so the
# data files are read from disk, then wait for the server to accept connections. The harness waits for its own connection after this
# returns, so this script only has to leave a server that answers.
# Usage: darling-firstcall-cold.sh <container name>
set -euo pipefail

container="${1:?usage: darling-firstcall-cold.sh <container name>}"

# -t 120: the image stops PostgreSQL with a fast shutdown, but the default 10 seconds is short for a store holding a few GB of
# dirty buffers, and a kill after 10 seconds would make the next start run crash recovery inside the timed call.
docker restart -t 120 "${container}" >/dev/null

sync
echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null

for _ in $(seq 1 120); do
  if docker exec "${container}" pg_isready -h 127.0.0.1 -U darling >/dev/null 2>&1; then
    exit 0
  fi
  sleep 1
done
echo "darling-firstcall-cold: ${container} did not accept connections within 120 seconds." >&2
docker logs "${container}" 2>&1 | tail -n 20 >&2 || true
exit 1
