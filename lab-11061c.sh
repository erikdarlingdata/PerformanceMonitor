#!/usr/bin/env bash
# LAB ONLY (#11061), never merged. Usage: bash lab-11061c.sh <label>
# Seeds the field's shape (42 servers, 10 built days), then reads the grid cold and warm without the ranking index and with it on the same heap,
# then the newest-day check and the cost of the daily insert. Cold = PostgreSQL stopped, the Windows standby list purged, PostgreSQL started.
LABEL=${1:-run}
ROOT=$(pwd)
OUTF=C:/runner/lab11061-out.txt
rm -f $OUTF
dotnet build Darling/Darling.Tests/Darling.Tests.csproj -c Debug --nologo -v q 2>&1 | grep -E "error CS|Build succeeded|warning CS" | head -5 | sed 's/^/classes: BUILD /' | cut -c1-230
cd Darling/Darling.Tests/bin/Debug/net10.0-windows || exit 1
export LAB_OUT=$OUTF
export LAB_END=$(date -u +%Y-%m-%dT%H:%M:%S)
export LAB_DAYS=30
PGBIN="/c/GitHub/worktrees/rigs/$ID/pgsql/bin"
PGCTL="$PGBIN/pg_ctl.exe"
PGPORT=$(echo "$DARLING_TEST_PG" | sed -n 's/.*Port=\([0-9]*\).*/\1/p')
PGDATA="C:/GitHub/worktrees/rigs/$ID/data"
PWSH=/c/runner/pwsh/pwsh.exe
PURGE=$(cygpath -w "$ROOT/lab-11061-purge.ps1")
echo "classes: DISK $(df -h /c | tail -1 | awk '{print "size " $2 " used " $3 " avail " $4}')"
phase() { # phase <name> [label]
  LAB_PHASE=$1 LAB_LABEL=${2:-} timeout 3000 ./Darling.Tests.exe -method "*Lab11061*" 2>&1 | grep -E "FAIL|Error Message|error|Total:|Exception" | head -4 | sed 's/^/classes: PHASE-'"$1"' /' | cut -c1-230
}
cold() { # cold [probe]: stop, purge the standby list, start
  "$PGCTL" stop -D "$PGDATA" -m fast -w -s >/dev/null 2>&1 </dev/null
  if [ -n "${1:-}" ]; then P=$("$PWSH" -NoProfile -File "$PURGE" -Probe "$PGDATA/pg_wal" 2>&1 </dev/null | tail -2 | tr '\n' ' '); else P=$("$PWSH" -NoProfile -File "$PURGE" 2>&1 </dev/null | tail -2 | tr '\n' ' '); fi
  echo "$P" >> $OUTF
  "$PGCTL" start -D "$PGDATA" -o "-p $PGPORT" -w -t 90 -s -l "$PGDATA/../lab-pg.log" >/dev/null 2>&1 </dev/null
}
phase seed
grep -q "seed done" $OUTF || { echo "classes: SEED DID NOT FINISH"; tail -3 $OUTF | sed 's/^/classes: /' | cut -c1-200; exit 1; }
for arm in before after; do
  if [ $arm = after ]; then phase buildindex; fi
  for i in 1 2 3; do
    if [ $arm = before ] && [ $i = 1 ]; then cold probe; else cold; fi
    phase readkeys "$arm-k$i"
  done
  for i in 1 2 3; do cold; phase read "$arm-g$i"; done
done
phase newday
phase cost
cp $OUTF "C:/runner/lab11061-$LABEL.txt"
echo "classes: P-lines $(grep -c '^P ' $OUTF) purge ok $(grep -c 'purge 0x0' $OUTF)"
grep -E "^P " $OUTF | head -1 | sed 's/^/classes: /' | cut -c1-230
grep -E "^(tick|fillers|rows:|seed done|timescale)" $OUTF | sed 's/^/classes: /' | cut -c1-230
grep -E "^R " $OUTF | sed 's/^R /classes: /' | cut -c1-232
