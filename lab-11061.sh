#!/usr/bin/env bash
# LAB ONLY (#11061), never merged. Usage: bash lab-11061.sh <label>
# The field's shape: 42 servers interleaved, the 10-day retention (WideHorizonDays), work_mem 64MB on the database.
LABEL=${1:-run}
ROOT=$(pwd)
rm -f C:/runner/lab11061-out.txt
dotnet build Darling/Darling.Tests/Darling.Tests.csproj -c Debug --nologo -v q 2>&1 | grep -E "error CS|Build succeeded|warning CS" | head -3
cd Darling/Darling.Tests/bin/Debug/net10.0-windows || exit 1
export LAB_OUT=C:/runner/lab11061-out.txt
export LAB_END=$(date -u +%Y-%m-%dT%H:%M:%S)
LAB_PHASE=seed timeout 3000 ./Darling.Tests.exe -method "*Lab11061*" 2>&1 | grep -E "Total:|FAIL" | head -3
PGBIN="/c/GitHub/worktrees/rigs/$ID/pgsql/bin"
PGCTL="$PGBIN/pg_ctl.exe"
PGPORT=$(echo "$DARLING_TEST_PG" | sed -n 's/.*Port=\([0-9]*\).*/\1/p')
for i in 1 2; do
  "$PGCTL" restart -D "C:/GitHub/worktrees/rigs/$ID/data" -w -s >/dev/null 2>&1 </dev/null
  LAB_PHASE=read LAB_LABEL="$LABEL-$i" timeout 900 ./Darling.Tests.exe -method "*Lab11061*" 2>&1 | grep -E "FAIL" | head -3
done
"$PGCTL" restart -D "C:/GitHub/worktrees/rigs/$ID/data" -w -s >/dev/null 2>&1 </dev/null
for i in 1 2; do
  "$PGBIN/psql.exe" -h 127.0.0.1 -p "$PGPORT" -U darling -d lab11061 -v server_id=-9111283 -v days=9 -f "$ROOT/lab-11061-field.sql" > "C:/runner/lab11061-psql-$LABEL-$i.txt" 2>&1 </dev/null
done
cp C:/runner/lab11061-out.txt "C:/runner/lab11061-$LABEL.txt"
grep -E "seed done|rows:|tick built|day 0 |day 10 |COLD|WARM|digest" C:/runner/lab11061-out.txt | sed 's/^/classes: LAB /' | cut -c1-230
grep -E "== |Execution Time|Planning Time|daily_rows|^ *[0-9]+ \|" "C:/runner/lab11061-psql-$LABEL-1.txt" | sed 's/^/classes: P1 /' | cut -c1-200 | head -14
grep -E "== |Execution Time" "C:/runner/lab11061-psql-$LABEL-2.txt" | sed 's/^/classes: P2 /' | cut -c1-200 | head -8
