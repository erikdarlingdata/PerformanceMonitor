set -u
dotnet build Lite.Tests/Lite.Tests.csproj -c Release > b.log 2>&1
echo "Build succeeded check: $(grep -E "(Warning|Error)[(]s[)]" b.log | paste -sd " ") $(grep -oE "(error|warning) [A-Z]+[0-9]+" b.log | sort -u | head -5 | paste -sd " ")"
cd Lite.Tests/bin/Release/net10.0-windows
OUT="$(pwd -W)/../../../../../fc-out"
mkdir -p "$OUT"
export PM_TIMING_HARNESS=1 PM_TIMING_OUT="$OUT" PM_FIRSTCALL_ONLY=
start=$(date +%s)
./Lite.Tests.exe -class PerformanceMonitorLite.Tests.LiteFirstCallBudgetHarness > run.log 2>&1
echo "KEEP: pass exit $? in $(( $(date +%s) - start )) s"
grep -E '^Seeded' run.log | sed 's/^/KEEP: /'
grep -E '^\[[0-9]+/' run.log > prog.log
head -2 prog.log | cut -c1-200 | sed 's/^/KEEP: /'
tail -2 prog.log | cut -c1-200 | sed 's/^/KEEP: /'
awk '{for(i=1;i<=NF;i++){if($i=="call")c+=$(i+1);if($i=="wall")w+=$(i+1);if($i=="copy")p+=$(i+1);if($i=="boot")b+=$(i+1);if($i=="setup")u+=$(i+1)}n++} END{printf "KEEP: n=%d call_s=%.0f wall_s=%.0f copy_s=%.0f boot_s=%.0f setup_s=%.0f\n",n,c/1000,w/1000,p/1000,b/1000,u/1000}' prog.log
grep -E '^Tools called' "$OUT/first-call-budget.md" | cut -c1-300 | sed 's/^/KEEP: /'
grep -E 'MISS' "$OUT/first-call-budget.md" | cut -c1-120 | head -8 | sed 's/^/KEEP: /'
grep -E 'Total:|\[FAIL\]' run.log | head -3
./Lite.Tests.exe -class PerformanceMonitorLite.Tests.LiteFirstCallBudgetReportTests 2>&1 | grep -E 'Total:|\[FAIL\]' | head -3
