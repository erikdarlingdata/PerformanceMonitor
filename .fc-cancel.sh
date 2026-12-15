dotnet build Lite.Tests/Lite.Tests.csproj -c Release > b.log 2>&1
echo "Build succeeded check: $(grep -E "(Warning|Error)[(]s[)]" b.log | paste -sd " ")"
cd Lite.Tests/bin/Release/net10.0-windows
OUT="$(pwd -W)/../../../../../fc-cancel"
mkdir -p "$OUT"
export PM_TIMING_HARNESS=1 PM_TIMING_OUT="$OUT"
timeout -s INT 215 ./Lite.Tests.exe -class PerformanceMonitorLite.Tests.LiteFirstCallBudgetHarness > run.log 2>&1
echo "KEEP: exit $?"
grep -c '^\[[0-9]*/' run.log | sed 's/^/KEEP: progress lines /'
ls "$OUT" | sed 's/^/KEEP: out file /'
head -3 "$OUT/first-call-budget.md" | cut -c1-200 | sed 's/^/KEEP: /'
grep -E 'Total:|\[FAIL\]|ancel' run.log | head -5 | cut -c1-200 | sed 's/^/KEEP: /'
