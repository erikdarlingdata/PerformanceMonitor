#!/bin/bash
# new variant (HEAD), then old variant (origin/dev sources of the touched Lite files)
run() {
  label=$1
  dotnet build Lite.Tests/Lite.Tests.csproj -c Debug --nologo -v q > b-$label.log 2>&1
  grep -E "error" b-$label.log | sort -u | head -3 | cut -c1-250 | sed "s/^/KEEP: build $label /"
  cd Lite.Tests/bin/Debug/net10.0-windows
  for i in 1 2 3; do
    PM_TIMING_HARNESS=1 PM_FIRSTCALL_ONLY=analyze_server PM_TIMING_OUT=/tmp/pm-timing-$label-$i.md ./Lite.Tests.exe -class "*LiteFirstCallBudgetReportTests*" -method "*FirstCallInAFreshProcess*" 2>&1 | grep -E "Total:|\[FAIL\]|Seeded" | cut -c1-200 | sed "s/^/KEEP: $label $i /"
    grep -i "analyze_server" /tmp/pm-timing-$label-$i.md 2>/dev/null | head -2 | cut -c1-300 | sed "s/^/KEEP: $label $i /"
  done
  cd ../../../..
}
run new
git checkout 571bbc4af -- Lite/Analysis/AnalysisService.cs Lite/Analysis/DuckDbFactCollector.PlanRegressionCost.cs Lite/Analysis/DuckDbFactCollector.PlanRegressionDays.cs Lite.Tests/ConfigChangeAttributionPipelineTests.cs
git rm -qf Lite/Analysis/DuckDbFactCollector.PlanRegressionShared.cs Lite.Tests/PlanRegressionSharedReadTests.cs
run old
