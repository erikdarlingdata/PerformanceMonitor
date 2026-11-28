run() {
  name="$1"; file="$2"; expr="$3"
  sed -i "$expr" "$file"
  if git diff --quiet -- "$file"; then echo "[FAIL] REVERT $name did not change anything"; return; fi
  dotnet build Lite.Tests/Lite.Tests.csproj -c Debug --nologo > b.log 2>&1
  grep -E "error [A-Z]+[0-9]+" b.log | sort -u | head -3 | sed "s/^/[FAIL] build /" | cut -c1-300
  if grep -qE "error [A-Z]+[0-9]+" b.log; then git checkout -- "$file"; return; fi
  (cd Lite.Tests/bin/Debug/net10.0-windows && ./Lite.Tests.exe -class "*QueryStoreIntervalNewestTests*" > t.log 2>&1; echo "[FAIL] REVERT $name: $(grep Total: t.log | cut -c1-90)"; grep "\[FAIL\]" t.log | head -6)
  git checkout -- "$file"
}
run plainmark Lite/Services/RemoteCollectorService.DefinitionRunner.cs 's/PerformanceMonitorLite.Database.QueryStoreIntervalNewest.MarkNotReadyIfReady(duckConnection);/_ = 0;/'
run heldcatch Lite/Database/DuckDbInitializer.cs 's/when (existingVersion > 0 \&\& existingVersion < 89)/when (existingVersion > 1000000)/'
run ghost Lite/Services/RemoteCollectorService.QueryStoreBackfill.cs 's/if (removedRegular > removedPending)/if (removedRegular > removedPending + 1000)/'
