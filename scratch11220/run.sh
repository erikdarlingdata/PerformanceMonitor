#!/bin/bash
# parse the Npgsql-style connection string into libpq variables
cs="$DARLING_TEST_PG"
get() { echo "$cs" | tr ';' '\n' | grep -i "^$1=" | head -1 | cut -d= -f2-; }
export PGHOST="$(get Host)" PGPORT="$(get Port)" PGUSER="$(get Username)" PGPASSWORD="$(get Password)" PGDATABASE="$(get Database)"
[ -z "$PGDATABASE" ] && export PGDATABASE=postgres
psql=$(ls C:/GitHub/worktrees/rigs/*/pgsql/bin/psql.exe 2>/dev/null | head -1)
echo "KEEP: psql found: $([ -n "$psql" ] && echo yes || echo no)"
for i in 1; do
  "$psql" -q -X -f scratch11220/time.sql 2>&1 | grep -E "DEVSLICE|^===|Execution Time|Planning Time|day_rows|Time: [0-9.]+ ms|ERROR|Hash Join|Nested Loop|Merge Join|Seq Scan|Index" | grep -v "^Time:.*" | sed 's/^/KEEP: /' | head -60
done
