#!/usr/bin/env bash
# Saves or restores the first-call pass's seeded database (#11715). The harness (DarlingSeedSnapshot) runs this as
# PM_FIRSTCALL_SEED_DUMP / PM_FIRSTCALL_SEED_RESTORE. A logical dump is the one form the Linux job (a TimescaleDB container) and the Windows
# job (the bundled runtime) both read, because their data directories cannot be shared.
# Usage: darling-firstcall-seed-io.sh dump|restore <database> <dump folder> [container]
#   With a container, pg_dump and pg_restore run inside it (the server's own major version) and the folder is the host side of the
#   container's /seed bind mount. Without one, PM_FIRSTCALL_PG_BIN names the runtime's bin folder and the server is on 127.0.0.1 at PM_FIRSTCALL_PG_PORT (5541), as PM_FIRSTCALL_PG_USER (darling).
set -euo pipefail

mode="${1:?usage: darling-firstcall-seed-io.sh dump|restore <database> <dump folder> [container]}"
db="${2:?database}"
dir="${3:?dump folder}"
container="${4:-}"
jobs="${PM_FIRSTCALL_SEED_JOBS:-4}"

if [ -n "${container}" ]; then
  run() { docker exec "${container}" "$@"; }
  target="/seed/dump"
  conn=(-U "${PM_FIRSTCALL_PG_USER:-darling}" -h 127.0.0.1)
else
  bin="${PM_FIRSTCALL_PG_BIN:?PM_FIRSTCALL_PG_BIN names the runtime bin folder}"
  run() { local tool="$1"; shift; "${bin}/${tool}" "$@"; }
  target="${dir}/dump"
  conn=(-U "${PM_FIRSTCALL_PG_USER:-darling}" -h 127.0.0.1 -p "${PM_FIRSTCALL_PG_PORT:-5541}")
fi

case "${mode}" in
  dump)
    # A directory-format dump, so the compressed chunks go out as the compressed batches they are (no decompression, no rewrite).
    rm -rf "${dir}/dump"
    run pg_dump "${conn[@]}" -Fd -j "${jobs}" -Z 1 --no-owner --no-privileges -f "${target}" "${db}"
    ;;
  restore)
    # The harness has made the empty database. The seeded store keeps the extension in the collect schema (the first schema of its search path), so it goes there first. The extension and the pre/post restore calls are TimescaleDB's documented logical restore.
    run psql "${conn[@]}" -d "${db}" -v ON_ERROR_STOP=1 -c "CREATE SCHEMA IF NOT EXISTS collect" -c "CREATE EXTENSION IF NOT EXISTS timescaledb SCHEMA collect" -c "SELECT timescaledb_pre_restore()"
    log="$(mktemp)"
    # Serial on purpose: a parallel pg_restore loads TimescaleDB's catalog tables out of foreign key order (chunk before hypertable) and fails (measured on the test rig).
    # pg_restore reports the extension that already exists as an error and goes on: any other error line fails the restore.
    run pg_restore "${conn[@]}" --no-owner --no-privileges -d "${db}" "${target}" >"${log}" 2>&1 || true
    if grep -i 'error' "${log}" | grep -v -i 'already exists' | grep -v -i 'errors ignored on restore' >/dev/null; then
      grep -i -B1 'error' "${log}" | head -n 40 >&2
      exit 1
    fi
    run psql "${conn[@]}" -d "${db}" -v ON_ERROR_STOP=1 -c "SELECT timescaledb_post_restore()"
    ;;
  *)
    echo "unknown mode ${mode}" >&2
    exit 2
    ;;
esac
