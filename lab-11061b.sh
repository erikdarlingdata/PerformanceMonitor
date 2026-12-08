#!/usr/bin/env bash
# LAB ONLY (#11061), never merged. Usage: bash lab-11061b.sh <label>
# Seeds the field's shape, measures the daily build and the index (cost phase), then reads the grid without the index and with it.
LABEL=${1:-run}
ROOT=$(pwd)
rm -f C:/runner/lab11061-out.txt
dotnet build Darling/Darling.Tests/Darling.Tests.csproj -c Debug --nologo -v q 2>&1 | grep -E "error CS|Build succeeded|warning CS" | head -3
cd Darling/Darling.Tests/bin/Debug/net10.0-windows || exit 1
export LAB_OUT=C:/runner/lab11061-out.txt
export LAB_END=$(date -u +%Y-%m-%dT%H:%M:%S)
PGBIN="/c/GitHub/worktrees/rigs/$ID/pgsql/bin"
PGCTL="$PGBIN/pg_ctl.exe"
PGPORT=$(echo "$DARLING_TEST_PG" | sed -n 's/.*Port=\([0-9]*\).*/\1/p')
PGDATA="C:/GitHub/worktrees/rigs/$ID/data"
LAB_PHASE=seed timeout 3000 ./Darling.Tests.exe -method "*Lab11061*" 2>&1 | grep -E "Total:|FAIL" | head -3
LAB_PHASE=cost timeout 3000 ./Darling.Tests.exe -method "*Lab11061*" 2>&1 | grep -E "Total:|FAIL" | head -3
for arm in before after; do
  if [ $arm = before ]; then LAB_PHASE=dropindex ./Darling.Tests.exe -method "*Lab11061*" 2>&1 | grep -E "FAIL" | head -3; else LAB_PHASE=buildindex timeout 3000 ./Darling.Tests.exe -method "*Lab11061*" 2>&1 | grep -E "FAIL" | head -3; fi
  for i in 1 2 3; do
    "$PGCTL" restart -D "$PGDATA" -w -s >/dev/null 2>&1 </dev/null
    LAB_PHASE=read LAB_LABEL="$arm-$i" timeout 900 ./Darling.Tests.exe -method "*Lab11061*" 2>&1 | grep -E "FAIL" | head -3
  done
  "$PGCTL" restart -D "$PGDATA" -w -s >/dev/null 2>&1 </dev/null
  for i in 1 2; do
    "$PGBIN/psql.exe" -h 127.0.0.1 -p "$PGPORT" -U darling -d lab11061 -v server_id=-9111283 -v days=9 -f "$ROOT/lab-11061-field.sql" > "C:/runner/lab11061-psql-$arm-$i.txt" 2>&1 </dev/null
  done
done
cp C:/runner/lab11061-out.txt "C:/runner/lab11061-$LABEL.txt"
grep -E "seed done|rows:|tick built|COST|COLD|WARM|digest|index " C:/runner/lab11061-out.txt | grep -v "EXPLAIN keys" | sed 's/^/classes: LAB /' | cut -c1-260
grep -E "EXPLAIN keys" C:/runner/lab11061-out.txt | grep -E "Index Only|Heap Fetches|Bitmap Heap|Seq Scan|Execution|Index Scan" | sed 's/^/classes: LAB /' | cut -c1-200
for arm in before after; do
  for i in 1 2; do
    grep -E "Execution Time|Planning Time|Index Only Scan|Heap Fetches|Bitmap Heap Scan on collect.query_store_grid_daily|Heap Blocks" "C:/runner/lab11061-psql-$arm-$i.txt" | sed "s/^/classes: P-$arm-$i /" | cut -c1-200 | head -14
  done
done
