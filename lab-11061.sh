#!/usr/bin/env bash
# LAB ONLY (#11061), never merged. Usage: bash lab-11061.sh <label> [seed]
LABEL=${1:-run}
rm -f C:/runner/lab11061-out.txt
dotnet build Darling/Darling.Tests/Darling.Tests.csproj -c Debug --nologo -v q 2>&1 | tail -3
cd Darling/Darling.Tests/bin/Debug/net10.0-windows || exit 1
export LAB_OUT=C:/runner/lab11061-out.txt
LAB_PHASE=seed timeout 3000 ./Darling.Tests.exe -method "*Lab11061*" 2>&1 | tail -5
PGCTL="/c/GitHub/worktrees/rigs/$ID/pgsql/bin/pg_ctl.exe"
for i in 1 2 3; do
  "$PGCTL" restart -D "C:/GitHub/worktrees/rigs/$ID/data" -w -s >/dev/null 2>&1 </dev/null
  LAB_PHASE=read LAB_LABEL="$LABEL-$i" timeout 900 ./Darling.Tests.exe -method "*Lab11061*" 2>&1 | tail -3
done
LAB_PHASE=explain LAB_LABEL=ex timeout 600 ./Darling.Tests.exe -method "*Lab11061*" 2>&1 | tail -3
cp C:/runner/lab11061-out.txt "C:/runner/lab11061-$LABEL.txt"
sed 's/^/classes: LAB /' C:/runner/lab11061-out.txt | cut -c1-230
