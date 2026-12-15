set -u
dotnet build Lite.Tests/Lite.Tests.csproj -c Release > b.log 2>&1
echo "Build succeeded check: $(grep -E "(Warning|Error)[(]s[)]" b.log | paste -sd " ") $(grep -oE "(error|warning) [A-Z]+[0-9]+" b.log | sort -u | head -5 | paste -sd " ")"
cd Lite.Tests/bin/Release/net10.0-windows
OUT="$(pwd -W)/../../../../../fc-out"
mkdir -p "$OUT"
export PM_TIMING_HARNESS=1 PM_TIMING_OUT="$OUT" PM_FIRSTCALL_ONLY=get_wait_stats,get_cpu_utilization,get_deadlocks,get_memory_stats,get_file_io_stats,get_top_queries_by_cpu,get_query_store_top,get_perfmon_stats,get_server_summary,get_alert_history
start=$(date +%s)
./Lite.Tests.exe -class PerformanceMonitorLite.Tests.LiteFirstCallBudgetHarness > run.log 2>&1
echo "KEEP: pass exit $? in $(( $(date +%s) - start )) s"
grep -E '^(Seeded|\[[0-9]+/)' run.log | cut -c1-200 | sed 's/^/KEEP: /'
grep -E 'Total:|\[FAIL\]' run.log | head -3
./Lite.Tests.exe -class PerformanceMonitorLite.Tests.LiteFirstCallBudgetReportTests 2>&1 | grep -E 'Total:|\[FAIL\]' | head -3
